/// Segment file format — writer and reader.
///
/// A segment is an immutable columnar file covering one UTC date partition.
/// It may contain many symbols, each stored as one or more blocks of up to
/// 65,536 rows.  The format is documented byte-for-byte in docs/FORMAT.md.
///
/// # High-level layout
///
/// ```text
/// [File Header  : 16 bytes ]
/// [Block 0      : variable ]
/// [Block 1      : variable ]
/// ...
/// [Footer       : variable ]
/// [footer_len   :  4 bytes ] ─┐ trailing 12 bytes
/// [footer_crc32:  4 bytes ]  │ used to locate the footer
/// [magic "TKDB" :  4 bytes ] ─┘
/// ```
///
/// Blocks within a segment are grouped by symbol (ascending symbol_id) and
/// within each symbol group are ordered by min_ts.  This layout makes
/// (symbol, time-range) queries a binary search over the in-memory block index
/// with no seeks through unrelated symbol data.
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::ops::Range;

use crc32fast::Hasher as Crc32Hasher;

use crate::{
    compress, delta, dod, dz,
    parallel::map_in_order,
    rle, size_col,
    types::{SymbolId, Trade},
    Error,
};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Magic bytes at the start and end of every segment file.
pub const MAGIC: &[u8; 4] = b"TKDB";

/// Format version encoded in the file header. The writer always writes this
/// one.
pub const VERSION: u16 = 2;

/// The version before December 22, 2026, which can still be read. It has
/// other column encodings (`dod`, `dz` and `size_col` instead of `delta`) and
/// compresses the five columns of a block as one.
const VERSION_1: u16 = 1;

/// Target number of rows per block.  The last block for a symbol may be short.
pub const BLOCK_ROWS: usize = 65_536;

// ── Encoding flags (u16 stored in block index entry) ─────────────────────────
//
// Bits [1:0]  — outer compression method (see compress.rs)
// Bits [15:2] — reserved, must be zero

// ── File header (16 bytes, fixed) ─────────────────────────────────────────────

/// Serialized size of the file header.
const HEADER_LEN: usize = 16;

fn write_header(out: &mut impl Write, flags: u16, created_unix_s: i64) -> io::Result<()> {
    out.write_all(MAGIC)?;
    out.write_all(&VERSION.to_le_bytes())?;
    out.write_all(&flags.to_le_bytes())?;
    out.write_all(&created_unix_s.to_le_bytes())?;
    Ok(())
}

// ── Block index entry (in-memory and serialized in footer) ────────────────────

/// One entry in the segment's block index, stored in the footer.
/// Enables binary-search-based zone-map pruning without decoding block data.
#[derive(Debug, Clone)]
pub struct BlockMeta {
    pub symbol_id: SymbolId,
    pub row_count: u32,
    pub min_ts: i64,
    pub max_ts: i64,
    pub min_price: i64, // mantissa at common exponent
    pub max_price: i64,
    pub exponent: i8,
    pub file_offset: u64,
    pub byte_len: u32,
    pub crc32: u32,
    pub encoding_flags: u16,
}

impl BlockMeta {
    const SERIALIZED_LEN: usize = 4 + 4 + 8 + 8 + 8 + 8 + 1 + 8 + 4 + 4 + 2; // = 59 bytes

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.symbol_id.to_le_bytes());
        out.extend_from_slice(&self.row_count.to_le_bytes());
        out.extend_from_slice(&self.min_ts.to_le_bytes());
        out.extend_from_slice(&self.max_ts.to_le_bytes());
        out.extend_from_slice(&self.min_price.to_le_bytes());
        out.extend_from_slice(&self.max_price.to_le_bytes());
        out.push(self.exponent as u8);
        out.extend_from_slice(&self.file_offset.to_le_bytes());
        out.extend_from_slice(&self.byte_len.to_le_bytes());
        out.extend_from_slice(&self.crc32.to_le_bytes());
        out.extend_from_slice(&self.encoding_flags.to_le_bytes());
    }

    #[allow(unused_assignments)]
    fn read(src: &[u8]) -> Result<Self, Error> {
        if src.len() < Self::SERIALIZED_LEN {
            return Err(Error::Truncated {
                expected: Self::SERIALIZED_LEN - src.len(),
            });
        }
        let mut off = 0;
        macro_rules! read_le {
            ($t:ty) => {{
                let n = std::mem::size_of::<$t>();
                // Bounds already verified by the caller (SERIALIZED_LEN check).
                // Use a local copy to avoid try_into().unwrap() outside tests.
                let mut arr = [0u8; 8];
                arr[..n].copy_from_slice(&src[off..off + n]);
                let v = <$t>::from_le_bytes(
                    arr[..n]
                        .try_into()
                        .unwrap_or_else(|_| unreachable!("slice len == size_of::<$t>()")),
                );
                off += n;
                v
            }};
        }
        Ok(BlockMeta {
            symbol_id: read_le!(u32),
            row_count: read_le!(u32),
            min_ts: read_le!(i64),
            max_ts: read_le!(i64),
            min_price: read_le!(i64),
            max_price: read_le!(i64),
            exponent: {
                let b = src[off];
                off += 1;
                b as i8
            },
            file_offset: read_le!(u64),
            byte_len: read_le!(u32),
            crc32: read_le!(u32),
            encoding_flags: read_le!(u16),
        })
    }
}

// ── Column batch (decoded output of one block) ────────────────────────────────

/// Decoded columnar representation of one block's rows.
/// All vecs have identical length.
#[derive(Debug, Clone)]
pub struct ColumnBatch {
    pub symbol_id: SymbolId,
    pub ts: Vec<i64>,
    pub price_mantissa: Vec<i64>,
    pub exponent: i8,
    pub size: Vec<u64>,
    pub side: Vec<u8>,
    // trade_id is encoded alongside size in the block body
    pub trade_id: Vec<u64>,
}

// ── Segment writer ─────────────────────────────────────────────────────────────

/// Longest symbol name that fits the footer, in bytes.
pub const MAX_SYMBOL_NAME_LEN: usize = u16::MAX as usize;

/// Builds a segment file in memory.
///
/// Usage:
/// ```ignore
/// let mut w = SegmentWriter::new(created_unix_s, COMPRESS_ZSTD3);
/// w.add_trades(symbol_id, &sorted_deduped_trades)?;
/// let bytes = w.finish(symbol_dict)?;
/// ```
pub struct SegmentWriter {
    /// Accumulated file bytes (header + all encoded blocks).
    buf: Vec<u8>,
    /// Block metadata collected as blocks are written; goes into the footer.
    block_index: Vec<BlockMeta>,
    /// Outer compression method applied after domain encoding.
    compression: u8,
    /// How many threads `add_trades` may use to encode and compress blocks.
    /// 1 means everything runs on the calling thread.
    threads: usize,
}

impl SegmentWriter {
    /// Creates a new writer that encodes blocks on as many threads as the
    /// machine can run at once (`std::thread::available_parallelism`, or 1
    /// if that is unknown). The file written is the same for any thread count.
    ///
    /// `created_unix_s` is the wall-clock creation time, stored in the header
    /// for informational purposes only (not used for query correctness).
    pub fn new(created_unix_s: i64, compression: u8) -> Self {
        let mut buf = Vec::with_capacity(1 << 20); // 1 MiB initial
        write_header(&mut buf, 0, created_unix_s).expect("Vec write never fails");
        SegmentWriter {
            buf,
            block_index: Vec::new(),
            compression,
            threads: std::thread::available_parallelism().map_or(1, |n| n.get()),
        }
    }

    /// Uses at most `threads` threads per `add_trades` call; 0 is treated
    /// as 1, and 1 means everything runs on the calling thread.
    pub fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads.max(1);
        self
    }

    /// Encodes all trades for one symbol into one or more blocks and appends
    /// them to the segment buffer.
    ///
    /// **Precondition:** `trades` must be sorted by `(ts, trade_id)` and have
    /// had duplicates removed.  The writer does not re-sort or re-dedup.
    ///
    /// Each block is encoded and compressed without looking at any other
    /// block, so that work runs on several threads. Placing a block in the
    /// file cannot: its offset is the total size of the blocks before it. So
    /// the blocks are appended afterwards, one at a time, in chunk order,
    /// exactly as if they had been encoded one after another.
    ///
    /// Memory: all compressed blocks of this call are held until they are
    /// appended. The trades are already all in memory and the whole file is
    /// built in one `Vec` anyway, so this adds at most one more copy of this
    /// call's compressed bytes, for a moment.
    pub fn add_trades(&mut self, symbol_id: SymbolId, trades: &[Trade]) -> Result<(), Error> {
        // Split into BLOCK_ROWS-sized chunks; the last chunk may be short.
        let mut chunks: Vec<&[Trade]> = Vec::with_capacity(trades.len() / BLOCK_ROWS + 1);
        for chunk in trades.chunks(BLOCK_ROWS) {
            split_by_exponent(chunk, &mut chunks);
        }
        let compression = self.compression;
        let encoded = map_in_order(&chunks, self.threads, |chunk| {
            encode_block(symbol_id, chunk, compression)
        });
        for block in encoded {
            self.append_block(block?);
        }
        Ok(())
    }

    /// Puts one encoded block at the end of the file and records its index
    /// entry, now that its offset is known.
    fn append_block(&mut self, block: EncodedBlock) {
        let mut meta = block.meta;
        meta.file_offset = self.buf.len() as u64;
        self.block_index.push(meta);
        self.buf.extend_from_slice(&block.body);
    }

    /// Finalises the segment, writes the footer, and returns the complete file bytes.
    ///
    /// `symbol_dict` maps each `SymbolId` that appears in this segment to its
    /// UTF-8 name string.  Only symbols actually written need to be present.
    pub fn finish(mut self, symbol_dict: &BTreeMap<SymbolId, String>) -> Result<Vec<u8>, Error> {
        // ── Build footer bytes ───────────────────────────────────────────────

        let mut footer = Vec::new();

        // Symbol dictionary: count (u32), then (id u32, len u16, utf8 bytes)*.
        footer.extend_from_slice(&(symbol_dict.len() as u32).to_le_bytes());
        for (id, name) in symbol_dict {
            footer.extend_from_slice(&id.to_le_bytes());
            let name_bytes = name.as_bytes();
            let len = u16::try_from(name_bytes.len())
                .map_err(|_| Error::SymbolNameTooLong(name_bytes.len()))?;
            footer.extend_from_slice(&len.to_le_bytes());
            footer.extend_from_slice(name_bytes);
        }

        // Block index: count (u32), then BlockMeta entries.
        footer.extend_from_slice(&(self.block_index.len() as u32).to_le_bytes());
        for meta in &self.block_index {
            meta.write(&mut footer);
        }

        // ── Append footer + trailer ──────────────────────────────────────────
        //
        // Trailer layout (12 bytes, at the very end of the file):
        //   footer_len u32 | footer_crc32 u32 | magic "TKDB"
        //
        // A reader locates the footer by reading the trailing 12 bytes, then
        // seeking back footer_len bytes from the start of the trailer.
        let footer_len = footer.len() as u32;

        let mut h = Crc32Hasher::new();
        h.update(&footer);
        let footer_crc = h.finalize();

        self.buf.extend_from_slice(&footer);
        self.buf.extend_from_slice(&footer_len.to_le_bytes());
        self.buf.extend_from_slice(&footer_crc.to_le_bytes());
        self.buf.extend_from_slice(MAGIC);

        Ok(self.buf)
    }
}

/// Adds `trades` to `chunks` in pieces whose prices can each be stored
/// exactly. A block has one price exponent, so prices like 4.6e18 and 0.12345
/// cannot be in the same one. Real prices of one symbol always can, and then
/// this is one pass over them and one piece.
fn split_by_exponent<'t>(trades: &'t [Trade], chunks: &mut Vec<&'t [Trade]>) {
    if trades.len() <= 1 || dz::fits_one_exponent(trades.iter().map(|t| t.price)) {
        chunks.push(trades);
    } else {
        let (first, second) = trades.split_at(trades.len() / 2);
        split_by_exponent(first, chunks);
        split_by_exponent(second, chunks);
    }
}

/// One block, encoded and compressed, before it has a place in the file.
struct EncodedBlock {
    /// The compressed block body, exactly as it will be written to the file.
    body: Vec<u8>,
    /// The block's index entry, with `file_offset` still 0: the offset is
    /// known only once the blocks before it are in the file.
    meta: BlockMeta,
}

/// Turns one chunk of trades (1 to `BLOCK_ROWS` rows of one symbol) into
/// its compressed block body and index entry. It reads nothing but its
/// arguments and writes nothing but its result, so chunks can be encoded on
/// different threads.
fn encode_block(
    symbol_id: SymbolId,
    trades: &[Trade],
    compression: u8,
) -> Result<EncodedBlock, Error> {
    let n = trades.len();
    assert!(n > 0, "encode_block called with an empty slice");

    let ts: Vec<i64> = trades.iter().map(|t| t.ts).collect();
    let exponent = trades
        .iter()
        .map(|t| t.price.exponent)
        .fold(i8::MAX, i8::min);
    // `split_by_exponent` made sure these fit.
    let mantissas = trades
        .iter()
        .map(|t| dz::rescale(t.price, exponent).ok_or(Error::PriceOverflow))
        .collect::<Result<Vec<i64>, _>>()?;
    let sizes: Vec<u64> = trades.iter().map(|t| t.size).collect();
    let sides: Vec<u8> = trades.iter().map(|t| t.side.as_u8()).collect();
    // As i64 the ids still come back exactly; see `delta::encode_deltas`.
    let trade_ids: Vec<i64> = trades.iter().map(|t| t.trade_id as i64).collect();

    // ── Encode and compress each column ──────────────────────────────────
    //
    // For each column: [len: u32 LE][compressed column bytes], in the order
    // ts, price, size, side, trade_id. Compressing them one by one lets a
    // query decompress only the columns it reads.
    let mut columns: [Vec<u8>; 5] = Default::default();
    delta::encode_deltas(&ts, &mut columns[0]);
    delta::encode_deltas(&mantissas, &mut columns[1]);
    delta::encode_plain(&sizes, &mut columns[2]);
    rle::encode(&sides, &mut columns[3]);
    delta::encode_deltas(&trade_ids, &mut columns[4]);

    let mut compressed_body = Vec::new();
    let mut actual_compression = compression;
    for column in &columns {
        let len_at = compressed_body.len();
        compressed_body.extend_from_slice(&[0; 4]);
        actual_compression = compress::compress(column, compression, &mut compressed_body)?;
        let len = (compressed_body.len() - len_at - 4) as u32;
        compressed_body[len_at..len_at + 4].copy_from_slice(&len.to_le_bytes());
    }

    // ── CRC-32 of the compressed block body ──────────────────────────────
    let mut h = Crc32Hasher::new();
    h.update(&compressed_body);
    let crc = h.finalize();

    // ── Zone-map stats (the block is non-empty, assert above) ─────────────
    let min_max = |values: &[i64]| {
        values.iter().fold((i64::MAX, i64::MIN), |(min, max), &v| {
            (min.min(v), max.max(v))
        })
    };
    let (min_ts, max_ts) = min_max(&ts);
    let (min_price, max_price) = min_max(&mantissas);

    // ── Block metadata, except where the block will sit in the file ──────
    let byte_len = compressed_body.len() as u32;
    let meta = BlockMeta {
        symbol_id,
        row_count: n as u32,
        min_ts,
        max_ts,
        min_price,
        max_price,
        exponent,
        file_offset: 0, // set by `SegmentWriter::append_block`
        byte_len,
        crc32: crc,
        encoding_flags: actual_compression as u16,
    };

    Ok(EncodedBlock {
        body: compressed_body,
        meta,
    })
}

// ── Segment reader ─────────────────────────────────────────────────────────────

/// Reads a parsed, in-memory view of a segment file.
///
/// The block index is decoded once on open; subsequent calls to `scan` do only
/// targeted decompression + column decoding for the blocks that pass zone-map
/// pruning.
pub struct SegmentReader {
    /// Complete raw file bytes (typically memory-mapped; here owned for testing).
    data: Vec<u8>,
    /// Format version from the file header.
    version: u16,
    /// Decoded block index, sorted by (symbol_id, min_ts) as written.
    pub block_index: Vec<BlockMeta>,
    /// Symbol dictionary decoded from the footer.
    pub symbol_dict: BTreeMap<SymbolId, String>,
}

impl SegmentReader {
    /// Opens a segment from its raw bytes.
    ///
    /// Verifies the magic bytes and footer CRC before returning.  Any CRC
    /// mismatch returns `Error::Crc32Mismatch` rather than propagating
    /// corrupt data.
    pub fn open(data: Vec<u8>) -> Result<Self, Error> {
        // ── Verify file magic at offset 0 ────────────────────────────────────
        if data.len() < HEADER_LEN + 12 {
            return Err(Error::Truncated {
                expected: HEADER_LEN + 12,
            });
        }
        if &data[..4] != MAGIC {
            return Err(Error::Truncated { expected: 0 }); // reuse truncated as "bad magic"
        }
        let version = u16::from_le_bytes([data[4], data[5]]);
        if !(VERSION_1..=VERSION).contains(&version) {
            return Err(Error::UnsupportedVersion(version));
        }

        // ── Read trailing 12 bytes to locate the footer ──────────────────────
        let trailer_start = data.len() - 12;
        let footer_len = {
            let b = &data[trailer_start..trailer_start + 4];
            u32::from_le_bytes([b[0], b[1], b[2], b[3]])
        };
        let stored_footer_crc = {
            let b = &data[trailer_start + 4..trailer_start + 8];
            u32::from_le_bytes([b[0], b[1], b[2], b[3]])
        };
        let trailing_magic = &data[trailer_start + 8..trailer_start + 12];

        if trailing_magic != MAGIC {
            return Err(Error::Truncated { expected: 0 });
        }

        // ── Verify footer CRC ────────────────────────────────────────────────
        let footer_start = trailer_start
            .checked_sub(footer_len as usize)
            .ok_or(Error::Truncated { expected: 1 })?;
        let footer_bytes = &data[footer_start..trailer_start];

        let mut h = Crc32Hasher::new();
        h.update(footer_bytes);
        let computed_crc = h.finalize();
        if computed_crc != stored_footer_crc {
            return Err(Error::Crc32Mismatch {
                stored: stored_footer_crc,
                computed: computed_crc,
            });
        }

        // ── Decode footer ────────────────────────────────────────────────────
        let (symbol_dict, block_index) = decode_footer(footer_bytes)?;

        Ok(SegmentReader {
            data,
            version,
            block_index,
            symbol_dict,
        })
    }

    /// Returns an iterator over decoded `ColumnBatch`es for `symbol_id` whose
    /// time range overlaps `[ts_start, ts_end]` (inclusive).
    ///
    /// Zone-map pruning skips blocks whose `[min_ts, max_ts]` range does not
    /// intersect the query range, avoiding any I/O for those blocks.
    pub fn scan(
        &self,
        symbol_id: SymbolId,
        ts_start: i64,
        ts_end: i64,
    ) -> impl Iterator<Item = Result<ColumnBatch, Error>> + '_ {
        self.blocks_for(symbol_id, ts_start, ts_end)
            .map(move |meta| self.decode_block(meta))
    }

    /// Lists the blocks a `scan` with the same arguments would visit, in the
    /// same order, without reading them: the blocks of `symbol_id` whose
    /// zone map `[min_ts, max_ts]` overlaps `[ts_start, ts_end]` (inclusive).
    pub fn blocks_for(
        &self,
        symbol_id: SymbolId,
        ts_start: i64,
        ts_end: i64,
    ) -> impl Iterator<Item = &BlockMeta> + '_ {
        // Binary search to the first block for this symbol with max_ts ≥ ts_start.
        // Blocks are sorted (symbol_id ASC, min_ts ASC) as written by add_trades.
        let first = self.block_index.partition_point(|m| {
            m.symbol_id < symbol_id || (m.symbol_id == symbol_id && m.max_ts < ts_start)
        });

        self.block_index[first..]
            .iter()
            .take_while(move |m| m.symbol_id == symbol_id && m.min_ts <= ts_end)
    }

    /// Reads one block and decodes all five columns.
    fn decode_block(&self, meta: &BlockMeta) -> Result<ColumnBatch, Error> {
        self.read_block(meta)?.decode_all()
    }

    /// Reads one block up to, but not including, its columns: checks its
    /// bounds and CRC and finds the five column sections. Each column is then
    /// decompressed and decoded only if a `RawBlock::decode_*` method asks for
    /// it. (In version 1 the columns are compressed as one, so there all of
    /// them are decompressed here.)
    pub fn read_block(&self, meta: &BlockMeta) -> Result<RawBlock, Error> {
        let end = meta.file_offset.saturating_add(u64::from(meta.byte_len));
        if end > self.data.len() as u64 {
            return Err(Error::Truncated {
                expected: (end - self.data.len() as u64) as usize,
            });
        }

        let compressed = &self.data[meta.file_offset as usize..end as usize];

        // ── Verify block CRC before decode ───────────────────────────────────
        // Checksum failure = corrupt block; never silently return wrong data.
        let mut h = Crc32Hasher::new();
        h.update(compressed);
        let computed = h.finalize();
        if computed != meta.crc32 {
            return Err(Error::Crc32Mismatch {
                stored: meta.crc32,
                computed,
            });
        }

        let flag = (meta.encoding_flags & 0x03) as u8;
        let (body, column_compression) = if self.version == VERSION_1 {
            let body = compress::decompress(compressed, flag, max_body_len(meta.row_count))?;
            (body, compress::COMPRESS_NONE)
        } else {
            (compressed.to_vec(), flag)
        };

        // ── Find the length-prefixed column sections ─────────────────────────
        let mut pos = 0usize;
        let ts = read_column_range(&body, &mut pos)?;
        let price = read_column_range(&body, &mut pos)?;
        let size = read_column_range(&body, &mut pos)?;
        let side = read_column_range(&body, &mut pos)?;
        let trade_id = read_column_range(&body, &mut pos)?;

        // Version 1 files can have a wrong exponent in the index.
        let exponent = if self.version == VERSION_1 {
            dz::column_exponent(&body[price.clone()])
        } else {
            meta.exponent
        };

        Ok(RawBlock {
            version: self.version,
            column_compression,
            symbol_id: meta.symbol_id,
            row_count: meta.row_count,
            min_ts: meta.min_ts,
            max_ts: meta.max_ts,
            exponent,
            body,
            ts,
            price,
            size,
            side,
            trade_id,
        })
    }
}

// ── Raw block (checked, columns not yet decoded) ──────────────────────────────

/// One block after its CRC check, with its five column sections located but
/// not decoded.
///
/// Most queries read only some of the columns, so each column is
/// decoded only when its `decode_*` method is called. A query cannot read a column
/// it did not decode: the columns exist only as the `Vec`s those methods
/// return.
#[derive(Debug, Clone)]
pub struct RawBlock {
    pub symbol_id: SymbolId,
    pub row_count: u32,
    /// From the block's zone map: the smallest and largest ts of any row.
    pub min_ts: i64,
    pub max_ts: i64,
    /// Common price exponent, as `ColumnBatch::exponent`.
    pub exponent: i8,
    version: u16,
    /// How each column section in `body` is compressed.
    column_compression: u8,
    body: Vec<u8>,
    /// Where each column's encoded bytes sit in `body`.
    ts: Range<usize>,
    price: Range<usize>,
    size: Range<usize>,
    side: Range<usize>,
    trade_id: Range<usize>,
}

impl RawBlock {
    /// True when the zone map shows every row's ts is in `[ts_start, ts_end]`
    /// (both ends included), so no row needs a ts check for that range.
    pub fn all_rows_within(&self, ts_start: i64, ts_end: i64) -> bool {
        ts_start <= self.min_ts && self.max_ts <= ts_end
    }

    fn rows(&self) -> usize {
        self.row_count as usize
    }

    /// A column section, decompressed.
    fn column(&self, section: &Range<usize>) -> Result<Cow<'_, [u8]>, Error> {
        let stored = &self.body[section.clone()];
        match self.column_compression {
            compress::COMPRESS_NONE => Ok(Cow::Borrowed(stored)),
            flag => {
                compress::decompress(stored, flag, max_column_len(self.row_count)).map(Cow::Owned)
            }
        }
    }

    pub fn decode_ts(&self) -> Result<Vec<i64>, Error> {
        let column = self.column(&self.ts)?;
        match self.version {
            VERSION_1 => dod::decode(&column, self.rows()),
            _ => delta::decode_deltas(&column, self.rows(), |v| v),
        }
    }

    /// Price mantissas; the price of row `i` is `mantissa[i] * 10^exponent`.
    pub fn decode_price_mantissa(&self) -> Result<Vec<i64>, Error> {
        let column = self.column(&self.price)?;
        match self.version {
            VERSION_1 => dz::decode_mantissas(&column, self.rows()),
            _ => delta::decode_deltas(&column, self.rows(), |v| v),
        }
    }

    pub fn decode_size(&self) -> Result<Vec<u64>, Error> {
        let column = self.column(&self.size)?;
        match self.version {
            VERSION_1 => size_col::decode(&column, self.rows()),
            _ => delta::decode_plain(&column, self.rows()),
        }
    }

    pub fn decode_side(&self) -> Result<Vec<u8>, Error> {
        rle::decode(&self.column(&self.side)?, self.rows())
    }

    pub fn decode_trade_id(&self) -> Result<Vec<u64>, Error> {
        let column = self.column(&self.trade_id)?;
        match self.version {
            VERSION_1 => size_col::decode(&column, self.rows()),
            _ => delta::decode_deltas(&column, self.rows(), |v| v as u64),
        }
    }

    /// Decodes all five columns, in the order the reader always has (ts,
    /// price, size, side, trade_id), so a bad block reports the same error.
    pub fn decode_all(&self) -> Result<ColumnBatch, Error> {
        Ok(ColumnBatch {
            symbol_id: self.symbol_id,
            ts: self.decode_ts()?,
            price_mantissa: self.decode_price_mantissa()?,
            exponent: self.exponent,
            size: self.decode_size()?,
            side: self.decode_side()?,
            trade_id: self.decode_trade_id()?,
        })
    }
}

// ── Largest possible decompressed sizes ───────────────────────────────────────

/// The most bytes one decompressed column with `row_count` rows can hold in
/// version 2: a varint of at most 10 bytes for the unit and for each row.
/// (`side` needs at most 2 per row.) Used like `max_body_len`.
fn max_column_len(row_count: u32) -> usize {
    10 * ((row_count as usize).min(BLOCK_ROWS) + 1)
}

/// The most bytes a decompressed version 1 block body with `row_count` rows
/// can hold. The reader reserves exactly this much
/// before decompressing, and refuses (`Error::Zstd`) a frame that would
/// produce more, so a corrupt or hostile block cannot make it allocate more.
///
/// A varint is at most 10 bytes (a u64 needs ⌈64/7⌉ = 10 groups of 7 bits),
/// so per row at most:
///
/// ```text
/// ts        10  (8 raw bytes for the first row, then one varint per row)
/// price     10  (2 header bytes + 8 raw bytes for the first row, then one varint per row)
/// size      10  (one varint per row)
/// side       2  (worst case every run has length 1: 1 value byte + 1 varint byte)
/// trade_id  10  (one varint per row)
///           --
///           42 bytes per row, plus 5 × 4 = 20 bytes of section lengths.
/// ```
///
/// (A run of r ≥ 1 rows costs 1 + varint_len(r) ≤ 2r bytes, so runs longer
/// than 1 only make the side column smaller.)
///
/// The writer never puts more than `BLOCK_ROWS` rows in a block, so a larger
/// `row_count` can only come from a corrupt file; it is capped at
/// `BLOCK_ROWS` here, which caps the allocation at 42 × 65,536 + 20 bytes
/// (about 2.75 MB) whatever the footer says.
fn max_body_len(row_count: u32) -> usize {
    const MAX_BYTES_PER_ROW: usize = 10 + 10 + 10 + 2 + 10;
    const SECTION_LENGTHS: usize = 5 * 4;
    let rows = (row_count as usize).min(BLOCK_ROWS);
    MAX_BYTES_PER_ROW * rows + SECTION_LENGTHS
}

// ── Footer decode helper ──────────────────────────────────────────────────────

fn decode_footer(bytes: &[u8]) -> Result<(BTreeMap<SymbolId, String>, Vec<BlockMeta>), Error> {
    let mut pos = 0usize;

    // Symbol dictionary.
    let dict_count = read_u32(bytes, &mut pos)? as usize;

    // Allocation guard: each dict entry is at least 4+2+0 = 6 bytes.
    if dict_count > bytes.len() / 6 + 1 {
        return Err(Error::AllocationGuard {
            declared: dict_count,
            remaining: bytes.len(),
        });
    }

    let mut symbol_dict = BTreeMap::new();
    for _ in 0..dict_count {
        let id = read_u32(bytes, &mut pos)?;
        let name_len = read_u16(bytes, &mut pos)? as usize;
        if pos + name_len > bytes.len() {
            return Err(Error::Truncated {
                expected: pos + name_len - bytes.len(),
            });
        }
        let name = std::str::from_utf8(&bytes[pos..pos + name_len])
            .map_err(|_| Error::Truncated { expected: 0 })?
            .to_owned();
        pos += name_len;
        symbol_dict.insert(id, name);
    }

    // Block index.
    let block_count = read_u32(bytes, &mut pos)? as usize;

    // Allocation guard: each BlockMeta is fixed 59 bytes.
    let remaining = bytes.len().saturating_sub(pos);
    if block_count > remaining / BlockMeta::SERIALIZED_LEN + 1 {
        return Err(Error::AllocationGuard {
            declared: block_count,
            remaining,
        });
    }

    let mut block_index = Vec::with_capacity(block_count);
    for _ in 0..block_count {
        if pos + BlockMeta::SERIALIZED_LEN > bytes.len() {
            return Err(Error::Truncated {
                expected: pos + BlockMeta::SERIALIZED_LEN - bytes.len(),
            });
        }
        let meta = BlockMeta::read(&bytes[pos..])?;
        pos += BlockMeta::SERIALIZED_LEN;
        block_index.push(meta);
    }

    Ok((symbol_dict, block_index))
}

// ── Low-level read helpers ────────────────────────────────────────────────────

fn read_u32(src: &[u8], pos: &mut usize) -> Result<u32, Error> {
    if *pos + 4 > src.len() {
        return Err(Error::Truncated {
            expected: *pos + 4 - src.len(),
        });
    }
    let b = &src[*pos..*pos + 4];
    let v = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    *pos += 4;
    Ok(v)
}

fn read_u16(src: &[u8], pos: &mut usize) -> Result<u16, Error> {
    if *pos + 2 > src.len() {
        return Err(Error::Truncated {
            expected: *pos + 2 - src.len(),
        });
    }
    let b = &src[*pos..*pos + 2];
    let v = u16::from_le_bytes([b[0], b[1]]);
    *pos += 2;
    Ok(v)
}

/// Reads a length-prefixed column blob (u32 length + bytes) and returns
/// where its bytes are in `src`.
fn read_column_range(src: &[u8], pos: &mut usize) -> Result<Range<usize>, Error> {
    let len = read_u32(src, pos)? as usize;
    if *pos + len > src.len() {
        return Err(Error::Truncated {
            expected: *pos + len - src.len(),
        });
    }
    let range = *pos..*pos + len;
    *pos += len;
    Ok(range)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compress::{COMPRESS_NONE, COMPRESS_ZSTD3};
    use crate::dz::Decimal64;
    use crate::Side;

    fn make_trade(symbol: SymbolId, ts: i64, mantissa: i64, size: u64, trade_id: u64) -> Trade {
        Trade {
            symbol,
            ts,
            price: Decimal64 {
                mantissa,
                exponent: -2,
            },
            size,
            side: Side::Buy,
            trade_id,
        }
    }

    fn make_dict(ids: &[(SymbolId, &str)]) -> BTreeMap<SymbolId, String> {
        ids.iter()
            .map(|&(id, name)| (id, name.to_owned()))
            .collect()
    }

    #[test]
    fn roundtrip_single_symbol() {
        let mut trades: Vec<Trade> = (0..100)
            .map(|i| {
                make_trade(
                    1,
                    1_700_000_000_000_000_000 + i * 100_000,
                    5_000_000 + i % 5,
                    100,
                    i as u64,
                )
            })
            .collect();
        trades.sort_by_key(|t| (t.ts, t.trade_id));

        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &trades).unwrap();
        let dict = make_dict(&[(1, "BTCUSDT")]);
        let bytes = writer.finish(&dict).unwrap();

        let reader = SegmentReader::open(bytes).unwrap();
        assert_eq!(reader.symbol_dict.get(&1).unwrap(), "BTCUSDT");

        let batches: Vec<ColumnBatch> = reader
            .scan(1, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.ts.len(), 100);
        assert_eq!(batch.ts, trades.iter().map(|t| t.ts).collect::<Vec<_>>());
        assert_eq!(
            batch.size,
            trades.iter().map(|t| t.size).collect::<Vec<_>>()
        );
        assert_eq!(
            batch.trade_id,
            trades.iter().map(|t| t.trade_id).collect::<Vec<_>>()
        );
    }

    #[test]
    fn roundtrip_with_zstd() {
        let trades: Vec<Trade> = (0..200)
            .map(|i| {
                make_trade(
                    2,
                    1_000_000 + i * 50_000,
                    100_000 + i % 10,
                    i as u64 + 1,
                    i as u64,
                )
            })
            .collect();

        let mut writer = SegmentWriter::new(12345, COMPRESS_ZSTD3);
        writer.add_trades(2, &trades).unwrap();
        let bytes = writer.finish(&make_dict(&[(2, "ETHUSDT")])).unwrap();

        let reader = SegmentReader::open(bytes).unwrap();
        let batches: Vec<ColumnBatch> = reader
            .scan(2, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(batches[0].ts.len(), 200);
    }

    #[test]
    fn multi_symbol_scan_isolation() {
        // Two symbols; scan for symbol 2 must not return symbol 1 rows.
        let t1: Vec<Trade> = (0..50)
            .map(|i| make_trade(1, i * 1000, 100, 1, i as u64))
            .collect();
        let t2: Vec<Trade> = (0..80)
            .map(|i| make_trade(2, i * 1000, 200, 2, i as u64 + 1000))
            .collect();

        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &t1).unwrap();
        writer.add_trades(2, &t2).unwrap();
        let bytes = writer.finish(&make_dict(&[(1, "A"), (2, "B")])).unwrap();

        let reader = SegmentReader::open(bytes).unwrap();

        let s1: Vec<_> = reader
            .scan(1, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        let s2: Vec<_> = reader
            .scan(2, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();

        let s1_rows: usize = s1.iter().map(|b| b.ts.len()).sum();
        let s2_rows: usize = s2.iter().map(|b| b.ts.len()).sum();

        assert_eq!(s1_rows, 50);
        assert_eq!(s2_rows, 80);
    }

    #[test]
    fn zone_map_pruning() {
        // Trades in two distinct time ranges; query for only the second range.
        let early: Vec<Trade> = (0..10)
            .map(|i| make_trade(1, i * 1000, 100, 1, i as u64))
            .collect();
        let late: Vec<Trade> = (0..10)
            .map(|i| make_trade(1, 1_000_000 + i * 1000, 100, 1, 100 + i as u64))
            .collect();

        // Write as separate calls so they land in separate blocks (< BLOCK_ROWS each).
        let mut all = early.clone();
        all.extend(late.clone());

        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &all).unwrap();
        let bytes = writer.finish(&make_dict(&[(1, "SYM")])).unwrap();

        let reader = SegmentReader::open(bytes).unwrap();

        // Query only the late range — should return only those rows (same block here,
        // but zone-map logic is verified for > 1 block in the multi-block test).
        let batches: Vec<_> = reader
            .scan(1, 1_000_000, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        // All 20 rows fit in one block; zone map passes since min_ts=0 ≤ i64::MAX.
        // This test mainly asserts no panic/error on a range-filtered scan.
        assert!(!batches.is_empty());
    }

    #[test]
    fn block_spanning_block_rows() {
        // Write exactly BLOCK_ROWS + 1 trades to force two blocks.
        let n = BLOCK_ROWS + 1;
        let trades: Vec<Trade> = (0..n)
            .map(|i| make_trade(1, i as i64 * 100_000, 50_000, 1, i as u64))
            .collect();

        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &trades).unwrap();
        let bytes = writer.finish(&make_dict(&[(1, "X")])).unwrap();

        let reader = SegmentReader::open(bytes).unwrap();
        assert_eq!(reader.block_index.len(), 2);
        assert_eq!(reader.block_index[0].row_count as usize, BLOCK_ROWS);
        assert_eq!(reader.block_index[1].row_count as usize, 1);

        let total: usize = reader
            .scan(1, i64::MIN, i64::MAX)
            .map(|r| r.unwrap().ts.len())
            .sum();
        assert_eq!(total, n);
    }

    #[test]
    fn corrupt_footer_crc_detected() {
        let trades: Vec<Trade> = vec![make_trade(1, 0, 100, 1, 1)];
        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &trades).unwrap();
        let mut bytes = writer.finish(&make_dict(&[(1, "SYM")])).unwrap();

        // Flip a byte in the footer (before the 12-byte trailer).
        let corrupt_pos = bytes.len() - 15;
        bytes[corrupt_pos] ^= 0xFF;

        assert!(matches!(
            SegmentReader::open(bytes),
            Err(Error::Crc32Mismatch { .. })
        ));
    }

    /// A checksum doesn't help against a file that was made this way on
    /// purpose, so the offsets inside have to be checked as well.
    #[test]
    fn a_block_offset_past_the_end_of_the_file_is_an_error() {
        for offset in [1 << 40, u64::MAX - 1, u64::MAX] {
            let mut w = SegmentWriter::new(0, COMPRESS_NONE);
            w.add_trades(1, &[make_trade(1, 1, 1, 1, 1)]).unwrap();
            w.block_index[0].file_offset = offset;
            let reader = SegmentReader::open(w.finish(&make_dict(&[(1, "A")])).unwrap()).unwrap();
            assert!(matches!(
                reader.read_block(&reader.block_index[0]),
                Err(Error::Truncated { .. })
            ));
        }
    }

    #[test]
    fn a_symbol_name_too_long_for_the_footer_is_an_error() {
        let finish = |len: usize| {
            let mut w = SegmentWriter::new(0, COMPRESS_NONE);
            w.add_trades(1, &[make_trade(1, 1, 1, 1, 1)]).unwrap();
            w.finish(&make_dict(&[(1, &"A".repeat(len))]))
        };
        assert!(SegmentReader::open(finish(65_535).unwrap()).is_ok());
        assert!(matches!(
            finish(65_536),
            Err(Error::SymbolNameTooLong(65_536))
        ));
    }

    #[test]
    fn corrupt_block_crc_detected() {
        let trades: Vec<Trade> = (0..10)
            .map(|i| make_trade(1, i * 1000, 100, 1, i as u64))
            .collect();
        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &trades).unwrap();
        let mut bytes = writer.finish(&make_dict(&[(1, "SYM")])).unwrap();

        // Flip a byte in the block data (right after the 16-byte header).
        bytes[HEADER_LEN] ^= 0x01;

        let reader = SegmentReader::open(bytes).unwrap(); // footer is intact
        let result: Result<Vec<_>, _> = reader.scan(1, i64::MIN, i64::MAX).collect();
        assert!(matches!(result, Err(Error::Crc32Mismatch { .. })));
    }

    #[test]
    fn empty_segment_roundtrip() {
        // A segment with no blocks is valid (e.g., placeholder for a date partition).
        let writer = SegmentWriter::new(0, COMPRESS_NONE);
        let bytes = writer.finish(&BTreeMap::new()).unwrap();
        let reader = SegmentReader::open(bytes).unwrap();
        assert!(reader.block_index.is_empty());
        assert!(reader.symbol_dict.is_empty());
    }

    // ── Parallel block encoding ──────────────────────────────────────────────

    /// Symbol 1 spans three full blocks and a short one, symbol 2 is one
    /// short block, and symbol 3 has no trades, written on `threads` threads.
    fn segment_on_threads(compression: u8, threads: usize) -> Vec<u8> {
        let mut writer = SegmentWriter::new(1_700_000_000, compression).with_threads(threads);
        writer
            .add_trades(1, &varied_trades(1, 3 * BLOCK_ROWS + 1_234))
            .unwrap();
        writer.add_trades(2, &varied_trades(2, 300)).unwrap();
        writer.add_trades(3, &[]).unwrap();
        writer
            .finish(&make_dict(&[(1, "A"), (2, "B"), (3, "C")]))
            .unwrap()
    }

    #[test]
    fn file_is_byte_identical_for_any_thread_count() {
        for compression in [COMPRESS_NONE, COMPRESS_ZSTD3] {
            let one_thread = segment_on_threads(compression, 1);
            let reader = SegmentReader::open(one_thread.clone()).unwrap();
            assert_eq!(reader.block_index.len(), 5);
            for threads in [2, 3, 8] {
                assert!(
                    segment_on_threads(compression, threads) == one_thread,
                    "{threads} threads, compression {compression}: file differs from 1 thread"
                );
            }
        }
    }

    // ── read_block / RawBlock ────────────────────────────────────────────────

    /// What decoding a block that holds exactly `trades` must give.
    fn batch_of(trades: &[Trade], exponent: i8) -> ColumnBatch {
        ColumnBatch {
            symbol_id: trades[0].symbol,
            ts: trades.iter().map(|t| t.ts).collect(),
            price_mantissa: trades
                .iter()
                .map(|t| dz::rescale(t.price, exponent).unwrap())
                .collect(),
            exponent,
            size: trades.iter().map(|t| t.size).collect(),
            side: trades.iter().map(|t| t.side.as_u8()).collect(),
            trade_id: trades.iter().map(|t| t.trade_id).collect(),
        }
    }

    fn assert_same_batch(a: &ColumnBatch, b: &ColumnBatch) {
        assert_eq!(a.symbol_id, b.symbol_id);
        assert_eq!(a.ts, b.ts);
        assert_eq!(a.price_mantissa, b.price_mantissa);
        assert_eq!(a.exponent, b.exponent);
        assert_eq!(a.size, b.size);
        assert_eq!(a.side, b.side);
        assert_eq!(a.trade_id, b.trade_id);
    }

    /// Trades with every column varying, ts strictly increasing.
    fn varied_trades(symbol: SymbolId, n: usize) -> Vec<Trade> {
        (0..n)
            .map(|i| Trade {
                symbol,
                ts: 1_000_000 + i as i64 * 1_000 + i as i64 % 7,
                price: Decimal64 {
                    mantissa: 5_000_000 + (i as i64 * 31 % 97) - 48,
                    exponent: -2,
                },
                size: (i as u64 * 7_919) % 5_000 + 1,
                side: if i % 3 == 0 { Side::Sell } else { Side::Buy },
                trade_id: 10_000 + i as u64 * 3,
            })
            .collect()
    }

    /// Two symbols, the first spanning two blocks.
    fn varied_segment(compression: u8) -> SegmentReader {
        let mut writer = SegmentWriter::new(0, compression);
        writer
            .add_trades(1, &varied_trades(1, BLOCK_ROWS + 500))
            .unwrap();
        writer.add_trades(2, &varied_trades(2, 300)).unwrap();
        let bytes = writer.finish(&make_dict(&[(1, "A"), (2, "B")])).unwrap();
        SegmentReader::open(bytes).unwrap()
    }

    #[test]
    fn blocks_decode_to_the_trades_written() {
        let one = varied_trades(1, BLOCK_ROWS + 500);
        let two = varied_trades(2, 300);
        for compression in [COMPRESS_NONE, COMPRESS_ZSTD3] {
            let reader = varied_segment(compression);
            assert_eq!(reader.block_index.len(), 3);
            for (meta, trades) in
                reader
                    .block_index
                    .iter()
                    .zip([&one[..BLOCK_ROWS], &one[BLOCK_ROWS..], &two[..]])
            {
                let want = batch_of(trades, -2);
                let raw = reader.read_block(meta).unwrap();
                assert_same_batch(&raw.decode_all().unwrap(), &want);
                assert_eq!(raw.row_count as usize, trades.len());
                assert_eq!(raw.min_ts, want.ts[0]);
                assert_eq!(raw.max_ts, *want.ts.last().unwrap());
                assert_eq!(meta.min_price, *want.price_mantissa.iter().min().unwrap());
                assert_eq!(meta.max_price, *want.price_mantissa.iter().max().unwrap());
            }
        }
    }

    /// `tests/fixtures/v1.tkdb` was written by the code from before version 2.
    /// Its first block holds `v1_trades(1, 500)` and its second one the two
    /// `far_apart_prices`, on the f64 path that `dz` had for them.
    fn v1_segment() -> SegmentReader {
        let file = include_bytes!("../tests/fixtures/v1.tkdb");
        let reader = SegmentReader::open(file.to_vec()).unwrap();
        assert_eq!(reader.version, VERSION_1);
        reader
    }

    #[test]
    fn version_1_files_still_read() {
        let trades: Vec<Trade> = (0..500)
            .map(|i| Trade {
                symbol: 1,
                ts: 1_700_000_000_000_000_000 + i * 1_000_003 + i % 7,
                price: Decimal64 {
                    mantissa: 5_000_000 + i * 31 % 97 - 48,
                    exponent: -2,
                },
                size: i as u64 * 7_919 % 5_000 + 1,
                side: if i % 3 == 0 { Side::Sell } else { Side::Buy },
                trade_id: 10_000 + i as u64 * 3,
            })
            .collect();
        let reader = v1_segment();
        let batches: Vec<ColumnBatch> = reader
            .scan(1, i64::MIN, i64::MAX)
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_same_batch(&batches[0], &batch_of(&trades, -2));
    }

    #[test]
    fn unknown_versions_are_refused() {
        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &varied_trades(1, 3)).unwrap();
        let mut file = writer.finish(&make_dict(&[(1, "A")])).unwrap();
        for version in [0, VERSION + 1] {
            file[4..6].copy_from_slice(&version.to_le_bytes());
            assert!(matches!(
                SegmentReader::open(file.clone()),
                Err(Error::UnsupportedVersion(v)) if v == version
            ));
        }
    }

    /// Two prices that cannot share an exponent: rescaling i64::MAX / 2 from
    /// exponent 0 to -5 overflows.
    fn far_apart_prices() -> Vec<Trade> {
        [(i64::MAX / 2, 0), (12_345, -5)]
            .iter()
            .zip(1u64..)
            .map(|(&(mantissa, exponent), i)| Trade {
                symbol: 1,
                ts: i as i64,
                price: Decimal64 { mantissa, exponent },
                size: i,
                side: Side::Buy,
                trade_id: i,
            })
            .collect()
    }

    #[test]
    fn prices_far_apart_go_into_separate_exact_blocks() {
        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &far_apart_prices()).unwrap();
        let reader = SegmentReader::open(writer.finish(&make_dict(&[(1, "F")])).unwrap()).unwrap();

        let prices: Vec<(i64, i8)> = reader
            .block_index
            .iter()
            .map(|meta| reader.read_block(meta).unwrap().decode_all().unwrap())
            .map(|batch| (batch.price_mantissa[0], batch.exponent))
            .collect();
        assert_eq!(prices, [(i64::MAX / 2, 0), (12_345, -5)]);
    }

    #[test]
    fn fallback_blocks_in_old_files_read_with_their_real_exponent() {
        // The writer used to put such prices into one block, on dz's f64-XOR
        // path, and the reader reported exponent 0 for mantissas that are at
        // exponent -8: 0.12345 came back as 12345000.
        let reader = v1_segment();
        let batch = reader.scan(2, i64::MIN, i64::MAX).next().unwrap().unwrap();
        assert_eq!((batch.price_mantissa[1], batch.exponent), (12_345_000, -8));
    }

    #[test]
    fn blocks_for_prunes_by_zone_map() {
        let reader = varied_segment(COMPRESS_NONE);
        let second = &reader.block_index[1];
        assert_eq!(second.symbol_id, 1);

        // A range inside symbol 1's second block visits only that block.
        let hits: Vec<&BlockMeta> = reader
            .blocks_for(1, second.min_ts + 1, second.max_ts - 1)
            .collect();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].file_offset, second.file_offset);

        // The full range visits both of symbol 1's blocks, never symbol 2's.
        assert_eq!(reader.blocks_for(1, i64::MIN, i64::MAX).count(), 2);
        assert_eq!(reader.blocks_for(2, i64::MIN, i64::MAX).count(), 1);
        // Past the end of the data, or an unknown symbol: nothing.
        assert_eq!(reader.blocks_for(1, second.max_ts + 1, i64::MAX).count(), 0);
        assert_eq!(reader.blocks_for(3, i64::MIN, i64::MAX).count(), 0);
    }

    #[test]
    fn read_block_detects_corrupt_crc() {
        let trades: Vec<Trade> = (0..10)
            .map(|i| make_trade(1, i * 1000, 100, 1, i as u64))
            .collect();
        let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
        writer.add_trades(1, &trades).unwrap();
        let mut bytes = writer.finish(&make_dict(&[(1, "SYM")])).unwrap();
        bytes[HEADER_LEN] ^= 0x01;

        let reader = SegmentReader::open(bytes).unwrap();
        let meta = &reader.block_index[0];
        assert!(matches!(
            reader.read_block(meta),
            Err(Error::Crc32Mismatch { .. })
        ));
    }

    // ── Limits on decompressed sizes ─────────────────────────────────────────

    #[test]
    fn worst_case_block_fits_the_limit_on_column_size() {
        // Every varint is 9 or 10 bytes and every side run has length 1.
        for n in [1, 2, 3, 1000, BLOCK_ROWS] {
            let trades: Vec<Trade> = (0..n)
                .map(|i| {
                    let far = if i % 2 == 0 { i64::MIN + 1 } else { i64::MAX };
                    Trade {
                        symbol: 1,
                        ts: far,
                        price: Decimal64 {
                            mantissa: far,
                            exponent: -2,
                        },
                        size: u64::MAX - i as u64 % 2,
                        side: if i % 2 == 0 { Side::Buy } else { Side::Sell },
                        trade_id: far as u64,
                    }
                })
                .collect();
            let mut writer = SegmentWriter::new(0, COMPRESS_ZSTD3);
            writer.add_trades(1, &trades).unwrap();
            let reader =
                SegmentReader::open(writer.finish(&make_dict(&[(1, "W")])).unwrap()).unwrap();
            let raw = reader.read_block(&reader.block_index[0]).unwrap();
            assert_same_batch(&raw.decode_all().unwrap(), &batch_of(&trades, -2));
        }
    }

    #[test]
    fn max_body_len_caps_at_block_rows() {
        assert_eq!(max_body_len(0), 20);
        assert_eq!(max_body_len(1), 62);
        assert_eq!(max_body_len(BLOCK_ROWS as u32), 42 * BLOCK_ROWS + 20);
        assert_eq!(max_body_len(u32::MAX), max_body_len(BLOCK_ROWS as u32));
        assert_eq!(max_column_len(1), 20);
        assert_eq!(max_column_len(u32::MAX), 10 * (BLOCK_ROWS + 1));
    }

    /// A one-block segment whose block is `compressed` as stored, with a
    /// correct CRC, claiming `row_count` rows.
    fn segment_with_raw_block(version: u16, compressed: &[u8], row_count: u32) -> SegmentReader {
        let mut file = Vec::new();
        write_header(&mut file, 0, 0).unwrap();
        file[4..6].copy_from_slice(&version.to_le_bytes());
        let mut h = Crc32Hasher::new();
        h.update(compressed);
        let meta = BlockMeta {
            symbol_id: 1,
            row_count,
            min_ts: 0,
            max_ts: 0,
            min_price: 0,
            max_price: 0,
            exponent: 0,
            file_offset: file.len() as u64,
            byte_len: compressed.len() as u32,
            crc32: h.finalize(),
            encoding_flags: COMPRESS_ZSTD3 as u16,
        };
        file.extend_from_slice(compressed);

        let mut footer = Vec::new();
        footer.extend_from_slice(&0u32.to_le_bytes()); // no symbol names
        footer.extend_from_slice(&1u32.to_le_bytes());
        meta.write(&mut footer);
        let mut h = Crc32Hasher::new();
        h.update(&footer);
        let footer_crc = h.finalize();
        file.extend_from_slice(&footer);
        file.extend_from_slice(&(footer.len() as u32).to_le_bytes());
        file.extend_from_slice(&footer_crc.to_le_bytes());
        file.extend_from_slice(MAGIC);
        SegmentReader::open(file).unwrap()
    }

    /// The body of a block whose five columns are stored as `columns`.
    fn body(columns: &[Vec<u8>; 5]) -> Vec<u8> {
        let mut body = Vec::new();
        for column in columns {
            body.extend_from_slice(&(column.len() as u32).to_le_bytes());
            body.extend_from_slice(column);
        }
        body
    }

    fn zstd3(data: &[u8]) -> Vec<u8> {
        zstd::encode_all(data, 3).unwrap()
    }

    #[test]
    fn oversized_zstd_frames_are_refused() {
        // 1 MB of zeros compresses to a few hundred bytes. With a valid CRC
        // and a footer claiming 10 rows, the reader may reserve only what 10
        // rows can need, so it must refuse the frame.
        let bomb = zstd3(&[0u8; 1 << 20]);
        let reader = segment_with_raw_block(VERSION_1, &bomb, 10);
        assert!(matches!(
            reader.read_block(&reader.block_index[0]),
            Err(Error::Zstd(_))
        ));
        let bombs = [(); 5].map(|()| bomb.clone());
        let reader = segment_with_raw_block(VERSION, &body(&bombs), 10);
        let raw = reader.read_block(&reader.block_index[0]).unwrap();
        assert!(matches!(raw.decode_ts(), Err(Error::Zstd(_))));
        assert!(matches!(raw.decode_price_mantissa(), Err(Error::Zstd(_))));
        assert!(matches!(raw.decode_size(), Err(Error::Zstd(_))));
        assert!(matches!(raw.decode_side(), Err(Error::Zstd(_))));
        assert!(matches!(raw.decode_trade_id(), Err(Error::Zstd(_))));
    }

    #[test]
    fn corrupt_zstd_with_a_valid_crc_is_an_error() {
        let n = 5_000;
        let mut rows = vec![1]; // unit 1
        rows.extend((0..n).map(|i| (i % 100) as u8));
        let good = zstd3(&rows);
        let bad_frames = [
            good[..good.len() / 2].to_vec(),
            good[..good.len() - 1].to_vec(),
            b"definitely not zstd".to_vec(),
            Vec::new(),
        ];
        for bad in bad_frames {
            // Version 1 compresses the block as one, version 2 each column.
            let reader = segment_with_raw_block(VERSION_1, &bad, n);
            assert!(matches!(
                reader.read_block(&reader.block_index[0]),
                Err(Error::Zstd(_))
            ));
            let mut columns = [(); 5].map(|()| good.clone());
            columns[2] = bad;
            let reader = segment_with_raw_block(VERSION, &body(&columns), n);
            let raw = reader.read_block(&reader.block_index[0]).unwrap();
            assert!(matches!(raw.decode_size(), Err(Error::Zstd(_))));
            // The other columns are still fine.
            assert_eq!(raw.decode_ts().unwrap().len(), n as usize);
        }
    }

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn prop_roundtrip(
            n_trades in 1usize..512,
            base_ts in 0i64..1_000_000_000_000i64,
            mantissa_base in 1_000_000i64..9_999_999,
        ) {
            let trades: Vec<Trade> = (0..n_trades as i64)
                .map(|i| make_trade(
                    42,
                    base_ts + i * 100_000,
                    mantissa_base + (i % 20),
                    (i as u64 % 1000) + 1,
                    i as u64,
                ))
                .collect();

            let mut writer = SegmentWriter::new(0, COMPRESS_NONE);
            writer.add_trades(42, &trades).unwrap();
            let bytes = writer.finish(&make_dict(&[(42, "TEST")])).unwrap();

            let reader = SegmentReader::open(bytes).unwrap();
            let batch = reader.scan(42, i64::MIN, i64::MAX).next().unwrap().unwrap();
            assert_same_batch(&batch, &batch_of(&trades, -2));
        }

        #[test]
        fn prop_open_no_panic(data: Vec<u8>) {
            // Opening arbitrary bytes must never panic — only return Err.
            let _ = SegmentReader::open(data);
        }
    }
}
