# tickdb — Byte-Level File Format Reference

All multi-byte integers are **little-endian**. All checksums are **CRC-32** (IEEE polynomial, the one zlib and gzip use), computed with `crc32fast`: the checksum of the ASCII string `123456789` is `cbf43926`. Strings are UTF-8 with no null terminator.

---

## 1. Segment file (`.tkdb`)

A segment is an **immutable** columnar file covering one UTC date partition and zero or more symbols.

### 1.1 Overall layout

```
Offset 0          : File Header (16 bytes, fixed)
Offset 16         : Block 0 (variable)
                    Block 1
                    ...
                    Block N-1
Offset F          : Footer (variable)
Offset F+footer_len : footer_len  u32  (4 bytes)
                      footer_crc32 u32 (4 bytes)
                      magic "TKDB"   4 bytes
                   = trailing 12 bytes used to locate the footer
```

A reader locates the footer by:
1. Seeking to `EOF - 12`.
2. Reading `footer_len` (u32 LE) and `footer_crc32` (u32 LE).
3. Verifying the trailing 4 bytes equal `"TKDB"`.
4. Seeking back `footer_len` bytes from the start of the trailer.
5. Reading `footer_len` bytes and verifying `crc32(footer_bytes) == footer_crc32`.
6. Decoding the footer.

### 1.2 File header (16 bytes)

```
Bytes  0– 3  magic        u8[4]   "TKDB"
Bytes  4– 5  version      u16     2 (1 before December 22, 2026; see §1.5)
Bytes  6– 7  flags        u16     reserved, must be 0
Bytes  8–15  created_unix_s i64   wall-clock creation time (informational only)
```

### 1.3 Block body

Each block holds up to 65,536 rows of **a single symbol**. Its compressed bytes are stored contiguously in the data region; the block index in the footer records the file offset.

**Body:** the five columns, each compressed on its own.

```
[ts_len:       u32 LE] [ts:       ts_len  bytes, compressed]
[price_len:    u32 LE] [price:    price_len bytes, compressed]
[size_len:     u32 LE] [size:     size_len  bytes, compressed]
[side_len:     u32 LE] [side:     side_len  bytes, compressed]
[trade_id_len: u32 LE] [trade_id: trade_id_len bytes, compressed]
```

A query decompresses only the columns it reads. VWAP, for example, never
touches `ts`, `side` or `trade_id`.

Column encodings, before compression:

| Column     | Encoding                                                   |
|------------|------------------------------------------------------------|
| `ts`       | unit, then deltas: zigzag + LEB128 varint (§5.3)           |
| `price`    | the same, on mantissas at the block's exponent             |
| `size`     | unit, then plain LEB128 varint (§5.3)                      |
| `side`     | run-length: `(value u8, run LEB128)*` (§5.4)               |
| `trade_id` | unit, then deltas, with the id's 64 bits read as an i64    |

`symbol` is not stored in the block body — it is the block's identity (recorded once in the block index entry). Neither is the price exponent, which is in the block index entry too.

**Compression** of every column in the block:

| `encoding_flags` bits [1:0] | Method           |
|-----------------------------|------------------|
| `0b00`                      | None (raw)       |
| `0b01`                      | LZ4 (reserved)   |
| `0b10`                      | zstd level 3     |

The CRC-32 in the block index entry covers the whole body, exactly as stored on disk.

### 1.4 Footer

```
[dict_count: u32]
  for each symbol in the dictionary:
    [id:       u32]
    [name_len: u16]
    [name:     name_len utf-8 bytes]

[block_count: u32]
  for each block (59 bytes each):
    [symbol_id:      u32]
    [row_count:      u32]
    [min_ts:         i64]   zone map lower bound (inclusive)
    [max_ts:         i64]   zone map upper bound (inclusive)
    [min_price:      i64]   mantissa at block exponent
    [max_price:      i64]   mantissa at block exponent
    [exponent:       i8]    shared price exponent for this block
    [file_offset:    u64]   byte offset of the block body
    [byte_len:       u32]   byte length of the block body
    [crc32:          u32]   crc32 of the block body
    [encoding_flags: u16]   bits [1:0] = compression method; bits [15:2] reserved
```

**Block ordering within the footer index:** sorted by `(symbol_id ASC, min_ts ASC)`. This allows `(symbol_id, ts_range)` queries to binary-search directly into the block index.

### 1.5 Version 1

Files written before December 22, 2026 have version 1 in the header. They are still readable (`crates/format/tests/fixtures/v1.tkdb` is one, written by the old code, and a test reads it), and compaction rewrites them as version 2. Only the block body differs:

- The five length-prefixed columns are compressed **together**, as one zstd frame. The lengths are inside the frame and count uncompressed bytes.
- `ts` is delta-of-delta (§5.5), `price` has its own header (§5.6), and `size` and `trade_id` are plain varints with no unit.

---

## 2. WAL record format

The WAL (`WAL` file in the data directory) is a sequence of length-prefixed, CRC-framed records:

```
[len:    u32 LE]   byte length of payload
[crc32:  u32 LE]   crc32 of payload (not of the header itself)
[payload: bytes]   hand-rolled serialization of Vec<Trade> (see below)
```

### 2.1 Trade wire format (38 bytes, fixed-width, all LE)

```
Offset  0– 3  symbol    u32    dictionary id
Offset  4–11  ts        i64    nanoseconds since Unix epoch, UTC
Offset 12–19  mantissa  i64    price mantissa
Offset 20     exponent  i8     price exponent
Offset 21–28  size      u64    quantity in minor units
Offset 29     side      u8     0=buy 1=sell 2=unknown
Offset 30–37  trade_id  u64    source-assigned; (ts, trade_id) is the dedup key
              --------
              38 bytes total
```

### 2.2 Recovery contract

Recovery reads records from offset 0. A record is good if its header is whole, `len` is a multiple of 38, `len` bytes follow, and the checksum matches. At the first one that is not:

- **No good record starts at any later byte:** a crash cut the last append short. The file is truncated there, and new records follow the last good one.
- **A good record comes later:** the file is damaged. Opening it returns `Error::WalDamaged`, and the file is left as it is. (With a policy other than `EveryWrite` a power failure can cause this too, because the disk may write later records first.)

A record of no trades (8 zero bytes) does not count as a later good record, since zeros are also what a crash can leave behind.

Under `FsyncPolicy::EveryWrite`, all returned `ingest()` calls are durable: the WAL record was fsynced before the call returned, so no acked write can be lost.

---

## 3. Manifest (`MANIFEST`)

JSON array of segment metadata objects. Written via write-temp + atomic rename (`MANIFEST.tmp → MANIFEST`), then the directory is synced.

```json
[
  {
    "path":      "segments/2024-01-15/0.tkdb",
    "date":      "2024-01-15",
    "min_ts":    1705276800000000000,
    "max_ts":    1705363199999999999,
    "row_count": 48291042,
    "generation": 0
  }
]
```

`generation` goes up by one for every new segment of a `date`, whether a flush or a compaction wrote it. All segments listed here are live, whatever their generation, and a reader needs all of them. A compaction replaces the segments it merged with its result, and files that are not listed are ignored.

---

## 4. Symbol table (`symbols.json`)

JSON object mapping UTF-8 symbol names to u32 ids. Written via write-temp + atomic rename (`symbols.json.tmp → symbols.json`). Node-global; shared across all date partitions.

```json
{
  "BTCUSDT": 1,
  "ETHUSDT": 2,
  "BNBUSDT": 3
}
```

---

## 5. Encoder details

### 5.1 LEB128 varint (unsigned)

Emit 7 bits per byte, LSB first. Set bit 7 (continuation bit) on all bytes except the last. A u64 fits in at most 10 bytes. If 10 bytes pass without a terminating byte, the decoder returns `Error::VarintOverflow` when more input follows and `Error::Truncated` when it does not.

### 5.2 Zigzag mapping (signed → unsigned)

```
encode(n) = (n << 1) ^ (n >> 63)
decode(u) = (u >> 1) ^ -(u & 1)
```

Maps small-magnitude signed values to small unsigned values for effective LEB128 compression of negative numbers.

### 5.3 Integer columns

A column starts with its **unit**: the largest number that divides every value in the column (1 if they are all 0). The values are stored divided by it.

```
deltas: [unit: varint] [v[i]/unit - v[i-1]/unit : zigzag+varint] ...    where v[-1] = 0
plain:  [unit: varint] [v[i]/unit               : varint] ...
```

The unit removes precision the data does not have. Binance sends times in microseconds, stored here as nanoseconds, and BTCUSDT prices and sizes with eight decimals of which it uses two and five. Without the unit, a one-cent price move would be stored as 1,000,000.

Subtraction and addition wrap around, so any 64-bit values survive the round trip.

### 5.4 Run-length encoding (side column)

```
[value: u8][run: LEB128 u64][value: u8][run: LEB128 u64]...
```

Decoder clamps each run to the number of remaining rows needed, preventing OOM on corrupt data.

### 5.5 Version 1: delta-of-delta (timestamps)

```
[first_ts:    i64 LE, 8 bytes]
[first_delta: zigzag+varint]     ts[1] - ts[0]
[dod[2]:      zigzag+varint]     (ts[2]-ts[1]) - (ts[1]-ts[0])
...
[dod[n-1]:    zigzag+varint]
```

For regularly-arriving ticks (constant inter-arrival time), `dod ≈ 0` for all rows, encoding each dod in 1 byte. Real trades are not regular: on a day of BTCUSDT, plain deltas come out smaller (see `docs/DESIGN.md`).

### 5.6 Version 1: price

All prices in a block are normalised to a common exponent (the minimum exponent present in the block). Mantissa deltas are then zigzag+varint encoded.

Block-level price header (2 bytes before the mantissa stream):
```
[flags:    u8]   bit 0: 0 = delta path, 1 = f64-XOR fallback
[exponent: i8]   common exponent (delta path only)
[first:    i64 LE, 8 bytes]
[deltas:   zigzag+varint...]
```

Prices that would overflow i64 at the common exponent go into separate blocks. Files written before December 22, 2026 can instead have such a block that falls back to the f64-XOR path: each price is converted to f64, the first stored raw (8 bytes LE), and successive values stored as `zigzag(bits(f64[i]) XOR bits(f64[i-1]))` varint.

---

## 6. Independent reader checklist

To write an independent reader:

1. Seek to `EOF - 12`; read `footer_len` (u32 LE), `footer_crc` (u32 LE), verify magic `"TKDB"`. Read the version from the header.
2. Seek to `EOF - 12 - footer_len`; read `footer_len` bytes; verify `crc32 == footer_crc32`.
3. Decode the footer: symbol dict, then block index (59 bytes per entry, count-prefixed).
4. For each desired block: seek to `file_offset`, read `byte_len` bytes, verify `crc32`.
5. Find the five length-prefixed columns. Version 1: decompress the body first.
6. Version 2: decompress each column you need, according to `encoding_flags` bits [1:0]. Decode it (§5).
7. Reconstruct trades: `symbol` from the block index entry, other fields from column batches.
