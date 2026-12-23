/// Binance aggTrades CSV parser.
///
/// # CSV format (Binance public data dumps)
///
/// ```text
/// agg_trade_id,price,qty,first_trade_id,last_trade_id,transact_time,is_buyer_maker
/// 1234,50000.12,0.001,5678,5679,1705276800123,false
/// ```
///
/// Column indices (0-based):
///   0  agg_trade_id   u64
///   1  price          decimal string (e.g., "50000.12")
///   4  last_trade_id  u64  (used as our trade_id for dedup)
///   5  transact_time  u64  milliseconds or microseconds since epoch
///   6  is_buyer_maker bool ("true" = sell-aggressor, "false" = buy-aggressor)
///   7  is_best_match  bool (spot files only; ignored)
///
/// Binance's spot files switched from milliseconds to microseconds with the
/// data of 2025-01-01, without a header or a marker in the file. The two are
/// told apart by size (see `timestamp_ns`).
///
/// # How it is fast
///
///   1. The input is read in large windows (`WINDOW` bytes), and lines are
///      parsed where they lie in that buffer; nothing is copied per line.
///   2. Each window is cut at line boundaries into pieces, and the pieces are
///      parsed on several threads. The trades are then handed to `on_batch`
///      on the calling thread, in file order, in batches of `BATCH_SIZE`,
///      exactly as a one-line-at-a-time parser would.
///   3. A well-formed line is parsed in one pass: each number is read digit
///      by digit up to the comma after it. Numbers short enough that they
///      cannot overflow (18 or 19 digits, depending on the field) need no
///      per-digit overflow check; longer ones take the slow path below.
///   4. Any line that pass doesn't accept (the header, a blank line, a bad
///      field, a very long number, an eighth field) goes to `parse_line`, the
///      original field-splitting parser, which decides what it is and which
///      error to report. So errors are exactly what they always were.
///   5. Price is parsed as fixed-point; no floating-point is involved.
use std::io::{self, Read};

use format::dz::Decimal64;
use format::parallel::map_in_order;
use format::types::{Side, SymbolId, Trade};

use crate::error::IngestError;

/// Number of trades per ingest batch.  Large enough to amortise WAL overhead;
/// small enough that a single batch fits comfortably in L2 cache.
pub const BATCH_SIZE: usize = 4096;

/// How many bytes are read from the input at a time (8 MiB). Memory use is
/// about this plus the trades parsed from it, whatever the input size.
/// 4, 8, 16 and 32 MiB all parse the 2M-row benchmark file at the same speed.
const WINDOW: usize = 8 * 1024 * 1024;

/// Each window is cut into about this many pieces for the threads to share
/// (256 KiB each), so a slow thread holds up the others by one small piece.
const PIECES_PER_WINDOW: usize = 32;

/// Parses Binance aggTrades CSV from `reader`, calling `on_batch` for each
/// completed batch of up to `BATCH_SIZE` trades.
///
/// Skips the header line automatically.  Returns the total number of rows parsed.
///
/// On a bad line, the error for the first bad line in the file is returned,
/// and only the full batches before it have been passed to `on_batch`.
///
/// Parsing uses every core; `on_batch` is always called on the calling
/// thread, with the same batches in the same order as a one-thread parser.
pub fn parse_binance_csv<R, F>(
    reader: R,
    symbol_id: SymbolId,
    on_batch: F,
) -> Result<u64, IngestError>
where
    R: Read,
    F: FnMut(&[Trade]) -> Result<(), IngestError>,
{
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    parse_in_windows(reader, symbol_id, on_batch, WINDOW, threads)
}

/// `parse_binance_csv` with the window size and thread count as parameters,
/// so tests can use windows of a few bytes, where lines straddle windows all
/// the time. The output does not depend on either.
fn parse_in_windows<R, F>(
    mut reader: R,
    symbol_id: SymbolId,
    mut on_batch: F,
    window: usize,
    threads: usize,
) -> Result<u64, IngestError>
where
    R: Read,
    F: FnMut(&[Trade]) -> Result<(), IngestError>,
{
    let piece_len = (window / PIECES_PER_WINDOW).max(1);
    // Bytes read but not parsed yet. Always starts at the start of a line;
    // between windows it holds only the unfinished last line.
    let mut pending: Vec<u8> = Vec::new();
    // The header rule applies to the first line of the input only.
    let mut at_first_line = true;
    let mut batch: Vec<Trade> = Vec::with_capacity(BATCH_SIZE);
    let mut total: u64 = 0;

    loop {
        let carried = pending.len();
        let read = read_window(&mut reader, &mut pending, window);
        let at_end = matches!(read, Ok(true));

        // Parse up to the last newline, keeping the unfinished line for the
        // next window. At the end of the input the last line needs no newline.
        // The carried bytes hold no newline, so only the new bytes are searched.
        let ready = if at_end {
            pending.len()
        } else {
            pending[carried..]
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(0, |i| carried + i + 1)
        };

        if ready > 0 {
            // Pieces are `(bytes, holds the first line of the input)`.
            let pieces: Vec<(&[u8], bool)> = split_at_lines(&pending[..ready], piece_len)
                .into_iter()
                .enumerate()
                .map(|(i, piece)| (piece, at_first_line && i == 0))
                .collect();
            at_first_line = false;

            let parsed = map_in_order(&pieces, threads, |&(piece, first)| {
                parse_piece(piece, symbol_id, first)
            });

            // Hand the trades over in file order, cut into the same batches a
            // line-by-line parser would make. Stop at the first error.
            for (trades, error) in parsed {
                total += trades.len() as u64;
                let mut rest = trades.as_slice();
                while !rest.is_empty() {
                    let take = (BATCH_SIZE - batch.len()).min(rest.len());
                    batch.extend_from_slice(&rest[..take]);
                    rest = &rest[take..];
                    if batch.len() == BATCH_SIZE {
                        on_batch(&batch)?;
                        batch.clear();
                    }
                }
                if let Some(error) = error {
                    // The partial batch before the bad line is not delivered.
                    return Err(error);
                }
            }
            pending.drain(..ready);
        }

        // A read error is reported after every whole line read before it,
        // as reading line by line would.
        read.map_err(IngestError::Io)?;
        if at_end {
            break;
        }
    }

    // Flush remaining trades.
    if !batch.is_empty() {
        on_batch(&batch)?;
    }

    Ok(total)
}

/// Appends up to `want` more bytes from `reader` to `buf`. Returns `true` if
/// the input ended first. On an error, the bytes read before it stay in `buf`.
fn read_window<R: Read>(reader: &mut R, buf: &mut Vec<u8>, want: usize) -> io::Result<bool> {
    buf.reserve(want);
    // `read_to_end` keeps reading (and retries interrupted reads) until the
    // `take` limit or the end of the input, so short reads from a pipe are fine.
    let got = reader.by_ref().take(want as u64).read_to_end(buf)?;
    Ok(got < want)
}

/// Cuts `bytes` into pieces of about `piece_len` bytes, each ending just after
/// a newline (or at the end of `bytes`), so every piece holds whole lines.
fn split_at_lines(bytes: &[u8], piece_len: usize) -> Vec<&[u8]> {
    let mut pieces = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let cut = start + piece_len;
        let end = if cut >= bytes.len() {
            bytes.len()
        } else {
            bytes[cut..]
                .iter()
                .position(|&b| b == b'\n')
                .map_or(bytes.len(), |i| cut + i + 1)
        };
        pieces.push(&bytes[start..end]);
        start = end;
    }
    pieces
}

/// Parses every line of `piece` (whole lines; the last may lack a newline
/// only at the end of the input). Returns the trades in order, and the error
/// for the first bad line, if any; the trades stop just before that line.
///
/// `first_line` says the piece starts with the first line of the input, the
/// only line that may be a header.
fn parse_piece(
    piece: &[u8],
    symbol_id: SymbolId,
    first_line: bool,
) -> (Vec<Trade>, Option<IngestError>) {
    // Real lines are about 56 bytes; this saves most regrowing.
    let mut trades = Vec::with_capacity(piece.len() / 48);
    let mut pos = 0;
    let mut first_line = first_line;

    while pos < piece.len() {
        // Fast path: an ordinary, well-formed trade line.
        if !first_line {
            if let Some((trade, line_len)) = parse_line_fast(&piece[pos..], symbol_id) {
                trades.push(trade);
                pos += line_len;
                continue;
            }
        }

        // Slow path: exactly the original line-by-line rules.
        let end = piece[pos..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(piece.len(), |i| pos + i);
        let bytes = &piece[pos..end];
        pos = end + 1;

        // Strip trailing carriage-return (the newline is already excluded).
        let bytes = bytes.strip_suffix(b"\r").unwrap_or(bytes);

        // Skip header row.
        if first_line {
            first_line = false;
            if bytes.starts_with(b"agg_trade_id") || bytes.starts_with(b"id") {
                continue;
            }
        }

        if bytes.is_empty() {
            continue;
        }

        match parse_line(bytes, symbol_id) {
            Ok(trade) => trades.push(trade),
            Err(error) => return (trades, Some(error)),
        }
    }
    (trades, None)
}

/// Parses one ordinary trade line at the start of `bytes` in a single pass,
/// returning the trade and the line's length including its newline.
///
/// Returns `None` for anything unusual, leaving it to `parse_line`: a header,
/// blank line, missing or eighth field, empty field, non-digit, negative
/// price, or a number long enough that it might overflow. When it does
/// return a trade, it is the trade `parse_line` would return for the line.
fn parse_line_fast(bytes: &[u8], symbol_id: SymbolId) -> Option<(Trade, usize)> {
    let mut pos = 0;

    // Field 0: agg_trade_id
    let trade_id = fast_u64(bytes, &mut pos)?;

    // Field 1: price, e.g. "50000.12". Read the digits on both sides of the
    // dot as one number (5000012), and the digit count after it gives the
    // exponent (-2). Up to 18 digits always fit in an i64.
    let (int_value, int_len) = read_digits(&bytes[pos..], 0);
    if int_len == 0 {
        return None;
    }
    pos += int_len;
    let (mantissa, frac_len) = if bytes.get(pos) == Some(&b'.') {
        let (value, frac_len) = read_digits(&bytes[pos + 1..], int_value);
        if frac_len == 0 {
            return None;
        }
        pos += 1 + frac_len;
        (value, frac_len)
    } else {
        (int_value, 0)
    };
    if int_len + frac_len > 18 {
        return None;
    }
    expect_comma(bytes, &mut pos)?;
    let price = Decimal64 {
        mantissa: mantissa as i64,
        exponent: -(frac_len as i8),
    };

    // Field 2: qty in units of 10^-8: the whole part, then the first 8 digits
    // after the dot (later digits are dropped), padded out to 8 digits.
    // At most 10 whole digits keeps the result below 10^18.
    let (int_value, int_len) = read_digits(&bytes[pos..], 0);
    if int_len == 0 || int_len > 10 {
        return None;
    }
    pos += int_len;
    let size = if bytes.get(pos) == Some(&b'.') {
        let frac = &bytes[pos + 1..];
        let frac_len = frac.iter().take_while(|b| b.is_ascii_digit()).count();
        if frac_len == 0 {
            return None;
        }
        pos += 1 + frac_len;
        let kept = frac_len.min(8);
        let (value, _) = read_digits(&frac[..kept], int_value);
        value * 10u64.pow(8 - kept as u32)
    } else {
        int_value * 100_000_000
    };
    expect_comma(bytes, &mut pos)?;

    // Fields 3 and 4: first_trade_id, last_trade_id (not used, not checked).
    for _ in 0..2 {
        let len = bytes[pos..].iter().position(|&b| b == b',' || b == b'\n')?;
        pos += len;
        expect_comma(bytes, &mut pos)?;
    }

    // Field 5: transact_time
    let ts = timestamp_ns(fast_u64(bytes, &mut pos)?)?;

    // Field 6: is_buyer_maker, up to the end of the line or to an eighth
    // field, which is skipped. A ninth field is an error: `parse_line` reports it.
    let rest = &bytes[pos..];
    let end = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
    let line_len = (pos + end + 1).min(bytes.len());
    let mut fields = rest[..end].splitn(3, |&b| b == b',');
    let field = fields.next()?;
    fields.next();
    if fields.next().is_some() {
        return None;
    }
    let field = field.strip_suffix(b"\r").unwrap_or(field);
    let side = match field {
        b"true" | b"True" | b"TRUE" => Side::Sell,
        b"false" | b"False" | b"FALSE" => Side::Buy,
        _ => Side::Unknown,
    };

    let trade = Trade {
        symbol: symbol_id,
        ts,
        price,
        size,
        side,
        trade_id,
    };
    Some((trade, line_len))
}

/// Reads the run of ASCII digits at the start of `bytes`, continuing the
/// number `value` (so `read_digits(b"12", 50)` gives 5012). Returns the
/// number and how many digits were read. The number wraps around past 19
/// digits; callers reject such long runs before using it.
#[inline]
fn read_digits(bytes: &[u8], mut value: u64) -> (u64, usize) {
    let mut len = 0;
    while let Some(&b) = bytes.get(len) {
        if !b.is_ascii_digit() {
            break;
        }
        value = value.wrapping_mul(10).wrapping_add((b - b'0') as u64);
        len += 1;
    }
    (value, len)
}

/// A field of 1 to 19 digits followed by a comma, which `pos` moves past.
/// 19 digits always fit in a u64, so this can't overflow.
#[inline]
fn fast_u64(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let (value, len) = read_digits(&bytes[*pos..], 0);
    if len == 0 || len > 19 {
        return None;
    }
    *pos += len;
    expect_comma(bytes, pos)?;
    Some(value)
}

/// Moves `pos` past a comma, or returns `None` if there isn't one there.
#[inline]
fn expect_comma(bytes: &[u8], pos: &mut usize) -> Option<()> {
    if bytes.get(*pos) != Some(&b',') {
        return None;
    }
    *pos += 1;
    Some(())
}

/// Converts a `transact_time` to nanoseconds since epoch.
///
/// Every time an i64 of nanoseconds can hold (up to the year 2262) is at most
/// 9.2e12 as milliseconds, so a larger number is taken as microseconds. A
/// microsecond value is that small only until April 1970. `None` if the
/// number is too large for microseconds as well.
fn timestamp_ns(raw: u64) -> Option<i64> {
    let raw = i64::try_from(raw).ok()?;
    raw.checked_mul(1_000_000)
        .or_else(|| raw.checked_mul(1_000))
}

/// Parses a single CSV line into a `Trade`.
///
/// Uses manual field splitting on commas — avoids any heap allocation per line.
/// Returns `IngestError::ParseError` on malformed input.
fn parse_line(bytes: &[u8], symbol_id: SymbolId) -> Result<Trade, IngestError> {
    // Split on commas.  Binance aggTrades has exactly 7 fields.
    let mut fields = [0usize; 8]; // start indices of each field
    fields[0] = 0;
    let mut nfields = 1usize;

    for (i, &b) in bytes.iter().enumerate() {
        if b == b',' {
            if nfields >= 8 {
                return Err(IngestError::ParseError("too many fields".into()));
            }
            fields[nfields] = i + 1;
            nfields += 1;
        }
    }

    if nfields < 7 {
        return Err(IngestError::ParseError(format!(
            "expected 7 fields, got {nfields}"
        )));
    }

    // Field boundaries.
    let field = |idx: usize| -> &[u8] {
        let start = fields[idx];
        let end = if idx + 1 < nfields {
            fields[idx + 1] - 1
        } else {
            bytes.len()
        };
        &bytes[start..end]
    };

    // Field 0: agg_trade_id (used as trade_id)
    let trade_id = parse_u64(field(0))?;

    // Field 1: price (decimal string → Decimal64)
    let price = parse_price(field(1))?;

    // Field 2: qty (decimal string — store as fixed-point u64 with exponent -8)
    let size = parse_qty(field(2))?;

    // Field 5: transact_time
    let ts = timestamp_ns(parse_u64(field(5))?)
        .ok_or_else(|| IngestError::ParseError("timestamp out of range".into()))?;

    // Field 6: is_buyer_maker ("true" = sell aggressor, "false" = buy aggressor)
    let side = match field(6) {
        b"true" | b"True" | b"TRUE" => Side::Sell,
        b"false" | b"False" | b"FALSE" => Side::Buy,
        _ => Side::Unknown,
    };

    Ok(Trade {
        symbol: symbol_id,
        ts,
        price,
        size,
        side,
        trade_id,
    })
}

/// Parses a decimal price string into `Decimal64`.
///
/// Finds the decimal point, counts the digits after it (= exponent magnitude),
/// then parses mantissa as an integer — no floating-point involved.
///
/// Examples:
///   "50000.12"  → Decimal64 { mantissa: 5000012, exponent: -2 }
///   "100"       → Decimal64 { mantissa: 100,     exponent: 0  }
///   "0.00001"   → Decimal64 { mantissa: 1,       exponent: -5 }
fn parse_price(bytes: &[u8]) -> Result<Decimal64, IngestError> {
    // Find decimal point.
    let dot_pos = bytes.iter().position(|&b| b == b'.');

    match dot_pos {
        None => {
            // Integer price.
            let mantissa = parse_i64(bytes)?;
            Ok(Decimal64 {
                mantissa,
                exponent: 0,
            })
        }
        Some(dot) => {
            let frac = &bytes[dot + 1..];
            let exponent = -(frac.len() as i8);

            // Build mantissa by parsing integer + fractional parts together.
            let int_part = parse_i64(&bytes[..dot])?;
            let frac_part = parse_u64(frac)?;

            // Scale int_part by 10^frac.len() then add frac_part.
            let scale = 10i64
                .checked_pow(frac.len() as u32)
                .ok_or_else(|| IngestError::ParseError("price has too many decimals".into()))?;
            let mantissa = int_part
                .checked_mul(scale)
                .and_then(|v| v.checked_add(frac_part as i64))
                .ok_or_else(|| IngestError::ParseError("price overflow".into()))?;

            Ok(Decimal64 { mantissa, exponent })
        }
    }
}

/// Parses a quantity string into a u64 scaled to 8 decimal places (satoshi-style).
///
/// "0.001" → 100_000 (with implicit exponent -8 stored separately in the schema)
///
/// We store qty as the number of "minor units" (smallest representable quantity).
/// For Binance spot: 8 decimal places = satoshi scale.
fn parse_qty(bytes: &[u8]) -> Result<u64, IngestError> {
    let dot_pos = bytes.iter().position(|&b| b == b'.');

    const SCALE_DECIMALS: u32 = 8;
    const SCALE: u64 = 100_000_000; // 10^8

    match dot_pos {
        None => {
            let n = parse_u64(bytes)?;
            n.checked_mul(SCALE)
                .ok_or_else(|| IngestError::ParseError("qty overflow".into()))
        }
        Some(dot) => {
            let int_part = parse_u64(&bytes[..dot])?;
            let frac = &bytes[dot + 1..];

            // Truncate or pad fractional part to exactly SCALE_DECIMALS digits.
            let frac_digits = frac.len() as u32;
            let (frac_val, frac_scale) = if frac_digits <= SCALE_DECIMALS {
                let val = parse_u64(frac)?;
                let scale = 10u64.pow(SCALE_DECIMALS - frac_digits);
                (val * scale, SCALE)
            } else {
                // More digits than we store: truncate.
                let val = parse_u64(&frac[..SCALE_DECIMALS as usize])?;
                (val, SCALE)
            };

            int_part
                .checked_mul(frac_scale)
                .and_then(|v| v.checked_add(frac_val))
                .ok_or_else(|| IngestError::ParseError("qty overflow".into()))
        }
    }
}

/// Parses an ASCII decimal string as u64.  Returns error on non-digit bytes.
#[inline]
fn parse_u64(bytes: &[u8]) -> Result<u64, IngestError> {
    if bytes.is_empty() {
        return Err(IngestError::ParseError("empty u64 field".into()));
    }
    let mut val: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(IngestError::ParseError(format!(
                "non-digit byte 0x{b:02x} in u64 field"
            )));
        }
        val = val
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as u64))
            .ok_or_else(|| IngestError::ParseError("u64 overflow".into()))?;
    }
    Ok(val)
}

/// Parses an ASCII decimal string as i64 (handles optional leading '-').
#[inline]
fn parse_i64(bytes: &[u8]) -> Result<i64, IngestError> {
    if bytes.is_empty() {
        return Err(IngestError::ParseError("empty i64 field".into()));
    }
    if bytes[0] == b'-' {
        let mag = parse_u64(&bytes[1..])?;
        Ok(-(mag as i64))
    } else {
        Ok(parse_u64(bytes)? as i64)
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;
    #[test]
    fn parse_price_integer() {
        let p = parse_price(b"50000").unwrap();
        assert_eq!(p.mantissa, 50000);
        assert_eq!(p.exponent, 0);
    }

    #[test]
    fn parse_price_two_decimals() {
        let p = parse_price(b"50000.12").unwrap();
        assert_eq!(p.mantissa, 5000012);
        assert_eq!(p.exponent, -2);
    }

    #[test]
    fn parse_price_many_decimals() {
        let p = parse_price(b"0.00001").unwrap();
        assert_eq!(p.mantissa, 1);
        assert_eq!(p.exponent, -5);
    }

    #[test]
    fn parse_qty_fractional() {
        // 0.001 BTC = 100_000 satoshis
        let q = parse_qty(b"0.001").unwrap();
        assert_eq!(q, 100_000);
    }

    #[test]
    fn parse_qty_whole() {
        let q = parse_qty(b"5").unwrap();
        assert_eq!(q, 500_000_000);
    }

    #[test]
    fn parse_line_buy() {
        // agg_trade_id,price,qty,first_trade_id,last_trade_id,transact_time,is_buyer_maker
        let line = b"1234567,50000.12,0.001,9999,10000,1705276800123,false";
        let t = parse_line(line, 1).unwrap();
        assert_eq!(t.trade_id, 1234567);
        assert_eq!(t.price.mantissa, 5000012);
        assert_eq!(t.price.exponent, -2);
        assert_eq!(t.ts, 1705276800123 * 1_000_000);
        assert_eq!(t.side, Side::Buy);
    }

    #[test]
    fn parse_line_sell() {
        let line = b"999,29000.00,1.5,1,2,1700000000000,true";
        let t = parse_line(line, 2).unwrap();
        assert_eq!(t.side, Side::Sell);
    }

    #[test]
    fn todays_spot_files_have_microseconds_and_an_eighth_field() {
        // The first two lines of BTCUSDT-aggTrades-2026-12-15.csv.
        let csv = b"4167351593,45740.22000000,0.09188000,7029543269,7029543285,1797292800155111,True,True\n\
                    4167351594,45740.15000000,0.00023000,7029543286,7029543287,1797292800156612,True,True\n";
        let mut all: Vec<Trade> = Vec::new();
        parse_binance_csv(&csv[..], 1, |batch| {
            all.extend_from_slice(batch);
            Ok(())
        })
        .unwrap();
        assert_eq!(all[0].ts, 1_797_292_800_155_111_000);
        assert_eq!(all[1].ts, 1_797_292_800_156_612_000);
        assert_eq!(all[0].size, 9_188_000);
        assert!(parse_line_fast(csv, 1).is_some(), "takes the fast path");
    }

    #[test]
    fn impossible_timestamps_and_prices_are_errors() {
        for line in [
            "1,100.0,1.0,1,1,99999999999999999,true",
            "1,0.1234567890123456789012,1.0,1,1,1700000000000,true",
        ] {
            let result = parse_binance_csv(line.as_bytes(), 1, |_| Ok(()));
            assert!(
                matches!(result, Err(IngestError::ParseError(_))),
                "{line}: {result:?}"
            );
        }
    }

    #[test]
    fn parse_csv_with_header() {
        let csv =
            b"agg_trade_id,price,qty,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n\
                    1,50000.00,0.1,1,1,1705276800000,false\n\
                    2,50001.00,0.2,2,2,1705276800001,true\n";

        let mut all: Vec<Trade> = Vec::new();
        let n = parse_binance_csv(&csv[..], 1, |batch| {
            all.extend_from_slice(batch);
            Ok(())
        })
        .unwrap();

        assert_eq!(n, 2);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].price.mantissa, 5000000);
        assert_eq!(all[1].side, Side::Sell);
    }

    #[test]
    fn parse_csv_batches_correctly() {
        // Generate BATCH_SIZE + 1 lines to force a batch flush.
        let header =
            b"agg_trade_id,price,qty,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n";
        let mut csv = header.to_vec();
        for i in 0..BATCH_SIZE + 1 {
            csv.extend_from_slice(
                format!("{i},100.00,1.0,{i},{i},1705276800{i:03},false\n").as_bytes(),
            );
        }

        let mut batch_count = 0usize;
        let mut total_trades = 0usize;
        parse_binance_csv(&csv[..], 1, |batch| {
            batch_count += 1;
            total_trades += batch.len();
            Ok(())
        })
        .unwrap();

        assert_eq!(batch_count, 2); // one full batch + one remainder
        assert_eq!(total_trades, BATCH_SIZE + 1);
    }

    // ── New parser against the reference ─────────────────────────────────────

    const HEADER: &str =
        "agg_trade_id,price,qty,first_trade_id,last_trade_id,transact_time,is_buyer_maker";

    /// A reader that hands out the input a few bytes at a time (like a pipe),
    /// sometimes reports `Interrupted`, and can fail at a given offset.
    struct ChunkyReader<'a> {
        data: &'a [u8],
        pos: usize,
        /// Bytes per read, used in turn; 0 means "return `Interrupted`".
        chunks: &'a [usize],
        next_chunk: usize,
        /// Fail with an error once this many bytes have been read.
        fail_at: Option<usize>,
    }

    impl Read for ChunkyReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.fail_at == Some(self.pos) {
                return Err(io::Error::other("disk on fire"));
            }
            let chunk = self.chunks[self.next_chunk % self.chunks.len()];
            self.next_chunk += 1;
            if chunk == 0 {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let limit = self.fail_at.unwrap_or(usize::MAX).min(self.data.len());
            let n = chunk.min(buf.len()).min(limit - self.pos);
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    /// How a run is set up, apart from the parser and its window and threads.
    #[derive(Debug, Clone)]
    struct Setup {
        chunks: Vec<usize>,
        fail_read_at: Option<usize>,
        /// `on_batch` returns an error on this call (0-based).
        fail_batch_at: Option<usize>,
    }

    /// Everything a run shows the outside world: each batch passed to
    /// `on_batch`, in order, and the final result (errors as Debug strings).
    #[derive(Debug, PartialEq)]
    enum Outcome {
        Finished {
            batches: Vec<Vec<Trade>>,
            result: Result<u64, String>,
        },
        /// Some inputs make today's parser overflow arithmetic, which panics
        /// in debug builds; the new parser must then panic too.
        Panicked,
    }

    /// Runs `parse` on `input` with the given setup and records the outcome.
    fn run<P>(input: &[u8], setup: &Setup, parse: P) -> Outcome
    where
        P: FnOnce(
            ChunkyReader<'_>,
            &mut dyn FnMut(&[Trade]) -> Result<(), IngestError>,
        ) -> Result<u64, IngestError>,
    {
        let reader = ChunkyReader {
            data: input,
            pos: 0,
            chunks: &setup.chunks,
            next_chunk: 0,
            fail_at: setup.fail_read_at,
        };
        let mut batches: Vec<Vec<Trade>> = Vec::new();
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut on_batch = |batch: &[Trade]| {
                batches.push(batch.to_vec());
                if Some(batches.len() - 1) == setup.fail_batch_at {
                    return Err(IngestError::ParseError("on_batch refused".into()));
                }
                Ok(())
            };
            parse(reader, &mut on_batch)
        }));
        match caught {
            Ok(result) => Outcome::Finished {
                batches,
                result: result.map_err(|e| format!("{e:?}")),
            },
            Err(_) => Outcome::Panicked,
        }
    }

    /// Asserts the new parser behaves exactly like the reference on `input`,
    /// for the given window size and thread count.
    fn assert_same(input: &[u8], setup: &Setup, window: usize, threads: usize) {
        let expected = run(input, setup, |reader, on_batch| {
            reference::parse_binance_csv(reader, 7, on_batch)
        });
        let actual = run(input, setup, |reader, on_batch| {
            parse_in_windows(reader, 7, on_batch, window, threads)
        });
        assert_eq!(
            actual,
            expected,
            "window {window}, threads {threads}, setup {setup:?}, input {:?}",
            String::from_utf8_lossy(input)
        );
    }

    /// The seven fields of a valid row, with varied widths. Some numbers are
    /// long enough to overflow or to fall off the fast path.
    fn valid_fields() -> BoxedStrategy<Vec<String>> {
        (
            "[0-9]{1,19}",
            prop_oneof![
                "[0-9]{1,8}",
                "[0-9]{1,8}\\.[0-9]{1,8}",
                "[0-9]{1,10}\\.[0-9]{1,10}",
            ],
            prop_oneof![
                "[0-9]{1,6}",
                "[0-9]{1,6}\\.[0-9]{1,12}",
                "[0-9]{9,11}(\\.[0-9]{1,3})?",
                "[0-9]{12,20}",
            ],
            "[0-9]{1,12}",
            "[0-9]{1,12}",
            prop_oneof!["17[0-9]{11}", "[0-9]{1,19}"],
            prop_oneof![
                "true",
                "false",
                "True",
                "False",
                "TRUE",
                "FALSE",
                "[a-z]{0,5}"
            ],
        )
            .prop_map(|(a, p, q, f, l, t, s)| vec![a, p, q, f, l, t, s])
            .boxed()
    }

    /// One field that may or may not be valid in any given column.
    fn any_field() -> BoxedStrategy<String> {
        prop_oneof![
            "[0-9]{1,19}",
            "[0-9]{1,8}\\.[0-9]{0,9}",
            "[0-9]{20,24}",
            "-[0-9]{1,5}(\\.[0-9]{0,4})?",
            Just(String::new()),
            "[0-9a-zA-Z.\\- \r]{1,6}",
            "true|false",
            "[0-9]{1,3}\\.[0-9]{8}[0-9a-z.\\-]{1,4}",
        ]
        .boxed()
    }

    /// One line of input, without its line ending.
    fn line() -> BoxedStrategy<String> {
        prop_oneof![
            10 => valid_fields().prop_map(|f| f.join(",")),
            // A valid row with one field replaced.
            4 => (valid_fields(), 0..7usize, any_field()).prop_map(|(mut f, i, x)| {
                f[i] = x;
                f.join(",")
            }),
            // A valid row with a field removed, or one to three added.
            2 => (valid_fields(), 0..7usize, 0..4usize, any_field()).prop_map(
                |(mut f, i, extra, x)| {
                    if extra == 0 {
                        f.remove(i);
                    } else {
                        for _ in 0..extra {
                            f.insert(i, x.clone());
                        }
                    }
                    f.join(",")
                }
            ),
            1 => proptest::collection::vec(any_field(), 0..10).prop_map(|f| f.join(",")),
            // A valid row broken in two at one of its commas, so a line with
            // too few fields is followed by another.
            2 => (valid_fields(), 1..7usize, prop_oneof![Just("\n"), Just("\r\n")]).prop_map(
                |(f, i, newline)| format!("{}{newline}{}", f[..i].join(","), f[i..].join(","))
            ),
            // A stray newline anywhere in a valid row.
            2 => (valid_fields(), any::<prop::sample::Index>()).prop_map(|(f, at)| {
                let mut row = f.join(",");
                row.insert(at.index(row.len() + 1), '\n');
                row
            }),
            1 => Just(String::new()),
            1 => Just("\r".to_string()),
            1 => Just(HEADER.to_string()),
            1 => "[ -~]{0,40}",
        ]
        .boxed()
    }

    /// A row that always parses: no number is long enough to overflow.
    fn good_line() -> BoxedStrategy<String> {
        let fields = (
            "[0-9]{1,19}",
            "[0-9]{1,9}(\\.[0-9]{1,9})?",
            "[0-9]{1,10}(\\.[0-9]{1,12})?",
            "[0-9]{1,12}",
            "[0-9]{1,12}",
            "[0-9]{1,19}",
            prop_oneof!["true", "false", "TRUE", "False", "[a-z]{0,5}"],
            prop_oneof![5 => Just(String::new()), 1 => ",[0-9a-z]{0,4}"],
        );
        prop_oneof![
            10 => fields.prop_map(|(a, p, q, f, l, t, s, x)| format!("{a},{p},{q},{f},{l},{t},{s}{x}")),
            1 => Just(String::new()),
            1 => Just("\r".to_string()),
        ]
        .boxed()
    }

    /// A whole input made of `lines`: optional header, mixed line endings,
    /// and the last line's newline present or not.
    fn csv_text(lines: impl Strategy<Value = String>) -> impl Strategy<Value = Vec<u8>> {
        let ending = prop_oneof![4 => Just("\n"), 2 => Just("\r\n"), 1 => Just("\r\r\n")];
        (
            prop_oneof![Just(""), Just(HEADER), Just("id,p,q,f,l,t,m"), Just("\n")],
            proptest::collection::vec((lines, ending), 0..40),
            any::<bool>(),
        )
            .prop_map(|(header, lines, final_newline)| {
                let mut text = String::new();
                if !header.is_empty() {
                    text.push_str(header);
                    text.push('\n');
                }
                for (line, ending) in &lines {
                    text.push_str(line);
                    text.push_str(ending);
                }
                if !final_newline {
                    while text.ends_with('\n') || text.ends_with('\r') {
                        text.pop();
                    }
                }
                text.into_bytes()
            })
    }

    fn setup(input_len: usize) -> impl Strategy<Value = Setup> {
        (
            proptest::collection::vec(0..64usize, 1..5),
            prop::option::weighted(0.2, 0..input_len + 1),
            prop::option::weighted(0.2, 0..3usize),
        )
            .prop_map(|(mut chunks, fail_read_at, fail_batch_at)| {
                // At least one read in the cycle must make progress.
                chunks.push(1 + chunks[0]);
                Setup {
                    chunks,
                    fail_read_at,
                    fail_batch_at,
                }
            })
    }

    fn window() -> impl Strategy<Value = usize> {
        prop_oneof![4 => 1..80usize, 1 => Just(1 << 16)]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn same_as_reference_on_generated_csv(
            (input, setup) in csv_text(line()).prop_flat_map(|input| {
                let len = input.len();
                (Just(input), setup(len))
            }),
            window in window(),
            threads in 1..5usize,
        ) {
            assert_same(&input, &setup, window, threads);
        }

        #[test]
        fn same_as_reference_on_mostly_valid_csv(
            (input, setup) in csv_text(prop_oneof![12 => good_line(), 1 => line()])
                .prop_flat_map(|input| {
                    let len = input.len();
                    (Just(input), setup(len))
                }),
            window in window(),
            threads in 1..5usize,
        ) {
            assert_same(&input, &setup, window, threads);
        }

        #[test]
        fn same_as_reference_on_valid_csv(
            input in csv_text(good_line()),
            window in window(),
            threads in 1..5usize,
        ) {
            let setup = Setup { chunks: vec![9, 0, 31], fail_read_at: None, fail_batch_at: None };
            assert_same(&input, &setup, window, threads);
        }

        #[test]
        fn same_as_reference_on_csv_like_bytes(
            input in proptest::collection::vec(
                prop_oneof![
                    6 => prop::sample::select(b"0123456789".to_vec()),
                    2 => prop::sample::select(b",.\n\r-tf".to_vec()),
                    1 => any::<u8>(),
                ],
                0..300,
            ),
            window in window(),
            threads in 1..5usize,
        ) {
            let setup = Setup { chunks: vec![17, 0, 5], fail_read_at: None, fail_batch_at: None };
            assert_same(&input, &setup, window, threads);
        }
    }

    /// Several thousand rows, so batches fill up, with at most one bad line.
    fn many_rows() -> impl Strategy<Value = Vec<u8>> {
        (
            proptest::collection::vec(valid_fields(), 1..8),
            4000..9000usize,
            prop::option::of((0..9000usize, line())),
            any::<bool>(),
        )
            .prop_map(|(rows, n, fault, header)| {
                let mut text = String::new();
                if header {
                    text.push_str(HEADER);
                    text.push('\n');
                }
                for i in 0..n {
                    match &fault {
                        Some((at, line)) if *at == i => text.push_str(line),
                        _ => text.push_str(&rows[i % rows.len()].join(",")),
                    }
                    text.push('\n');
                }
                text.into_bytes()
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn same_as_reference_across_full_batches(
            input in many_rows(),
            window in prop_oneof![Just(7usize), Just(1000), Just(1 << 16), Just(1 << 20)],
            threads in 1..5usize,
            fail_batch_at in prop::option::weighted(0.2, 0..2usize),
        ) {
            let setup = Setup { chunks: vec![4096, 100_000, 3], fail_read_at: None, fail_batch_at };
            assert_same(&input, &setup, window, threads);
        }
    }

    /// Odd field values for every column (one at a time, in an otherwise
    /// valid row): empty, signs, dots, spaces, words, and numbers around the
    /// u64, i64 and fast-path length limits.
    #[test]
    fn every_odd_value_in_every_column() {
        const ODD: &[&str] = &[
            "",
            "0",
            "5.",
            ".5",
            "-5",
            "-0",
            "-",
            "-.5",
            "5.5.5",
            "5..5",
            "1e5",
            " 5",
            "5 ",
            "+5",
            "0x10",
            "true",
            "TRUE",
            "nan",
            "\r",
            "\r\r",
            "18446744073709551615",
            "18446744073709551616",
            "9999999999999999999",
            "99999999999999999999",
            "00000000000000000000001",
            "1234567890123456789",
            "123456789.123456789",
            "1234567890.12345678",
            "123456789.1234567890",
            "999999999.999999999",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775807",
            "922337203685477580.7",
            "12345678901",
            "99999999999",
            "999999999999",
            "184467440737",
            "0.123456789",
            "0.12345678x",
            "0.1234567x",
            "0.000000001",
            "1.0000000000",
            "184467440737.09551616",
            "00000000000.5",
        ];
        let good = "1,43250.99,0.025,1,1,1705276801031,true";
        let setup = Setup {
            chunks: vec![1 << 20],
            fail_read_at: None,
            fail_batch_at: None,
        };
        for column in 0..7 {
            for odd in ODD {
                let mut fields: Vec<&str> = good.split(',').collect();
                fields[column] = odd;
                let row = fields.join(",");
                for text in [
                    format!("{good}\n{row}\n{good}\n"),
                    format!("{good}\r\n{row}\r\n{good}"),
                    row.clone(),
                ] {
                    for (window, threads) in [(1 << 16, 1), (5, 2)] {
                        assert_same(text.as_bytes(), &setup, window, threads);
                    }
                }
            }
        }
    }

    /// A newline (or CRLF) at every position of a valid row, between other
    /// valid rows: the halves must fail exactly as before, never merge.
    #[test]
    fn stray_newline_at_every_position() {
        let good = "123,43250.99,0.025,456,789,1705276801031,true";
        let setup = Setup {
            chunks: vec![1 << 20],
            fail_read_at: None,
            fail_batch_at: None,
        };
        for at in 0..=good.len() {
            for newline in ["\n", "\r\n"] {
                let broken = format!("{}{newline}{}", &good[..at], &good[at..]);
                let text = format!("{good}\n{broken}\n{good}\n");
                for (window, threads) in [(1 << 16, 1), (3, 3)] {
                    assert_same(text.as_bytes(), &setup, window, threads);
                }
            }
        }
    }

    /// A bad line just before, on, and after a batch boundary: only the full
    /// batches before it are delivered, never the partial one.
    #[test]
    fn bad_line_near_batch_boundaries() {
        for bad in [0, 4095, 4096, 4097, 8191, 8192, 8193] {
            let mut text = String::from(HEADER);
            text.push('\n');
            for i in 0..10_000 {
                if i == bad {
                    text.push_str("oops\n");
                } else {
                    text.push_str(&format!("{i},100.5,0.25,{i},{i},1705276800000,true\n"));
                }
            }
            let setup = Setup {
                chunks: vec![1 << 20],
                fail_read_at: None,
                fail_batch_at: None,
            };
            for (window, threads) in [(1 << 20, 1), (1 << 20, 4), (100, 3), (5, 2)] {
                assert_same(text.as_bytes(), &setup, window, threads);
            }
            let outcome = run(text.as_bytes(), &setup, |reader, on_batch| {
                parse_in_windows(reader, 7, on_batch, 1000, 4)
            });
            let Outcome::Finished { batches, result } = outcome else {
                panic!("panicked");
            };
            assert_eq!(batches.len(), bad / BATCH_SIZE);
            assert!(batches.iter().all(|b| b.len() == BATCH_SIZE));
            assert_eq!(
                result,
                Err("ParseError(\"expected 7 fields, got 1\")".to_string())
            );
        }
    }

    /// A line longer than the window, and a final line with no newline.
    #[test]
    fn long_lines_and_no_final_newline() {
        let text = format!(
            "{HEADER}\n1,50000.12,0.001,1,1,1705276800123,false\n\
             2,{}.5,0.1,2,2,1705276800124,true\r\n3,1.0,1,3,3,1705276800125,true",
            "0".repeat(300)
        );
        let setup = Setup {
            chunks: vec![3, 1000],
            fail_read_at: None,
            fail_batch_at: None,
        };
        for window in [1, 2, 7, 64, 1 << 16] {
            for threads in [1, 3] {
                assert_same(text.as_bytes(), &setup, window, threads);
            }
        }
    }

    /// The fast path parses real-looking lines; check it accepts them (so
    /// the speed-up is real) and agrees with `parse_line`.
    #[test]
    fn fast_path_takes_ordinary_lines() {
        for line in [
            &b"1,43250.99,0.025,1,1,1705276801031,true"[..],
            b"2,43251.00,0.265,2,2,1705276801994,false",
            b"3,0.00001,12.12345678,3,3,1705276802947,False",
            b"4,123456789.123456789,9999999999.1,4,4,1797292800155111,maybe",
            b"5,45740.22000000,0.09188000,5,5,1797292800155111,True,True",
        ] {
            let (trade, len) = parse_line_fast(line, 3).expect("fast path");
            assert_eq!(len, line.len());
            assert_eq!(trade, parse_line(line, 3).unwrap());
        }
        // Each of these is left to `parse_line`.
        for line in [
            &b""[..],
            b"-1,1,1,1,1,1,true",
            b"1,-1,1,1,1,1,true",
            b"1,1.,1,1,1,1,true",
            b"1,1,1,1,1,1,true,extra,extra",
            b"1,1,1,1,1,9999999999999999999,true",
            b"1,1,1,1,1,1",
            b"1,1234567890.123456789,1,1,1,1,true",
            b"1,1,12345678901,1,1,1,true",
            b"12345678901234567890,1,1,1,1,1,true",
        ] {
            assert!(parse_line_fast(line, 3).is_none(), "{line:?}");
        }
    }

    // ── Reference: the parser before the windowed rewrite ────────────────────
    // (with the same timestamp units and overflow checks as today's)

    mod reference {
        use std::io::{BufReader, Read};

        use format::dz::Decimal64;
        use format::types::{Side, SymbolId, Trade};

        use crate::error::IngestError;

        /// Number of trades per ingest batch.  Large enough to amortise WAL overhead;
        /// small enough that a single batch fits comfortably in L2 cache.
        pub const BATCH_SIZE: usize = 4096;

        /// Parses Binance aggTrades CSV from `reader`, calling `on_batch` for each
        /// completed batch of up to `BATCH_SIZE` trades.
        ///
        /// Skips the header line automatically.  Returns the total number of rows parsed.
        pub fn parse_binance_csv<R, F>(
            reader: R,
            symbol_id: SymbolId,
            mut on_batch: F,
        ) -> Result<u64, IngestError>
        where
            R: Read,
            F: FnMut(&[Trade]) -> Result<(), IngestError>,
        {
            use std::io::BufRead;
            let mut buf_reader = BufReader::with_capacity(1024 * 1024, reader);
            let mut batch: Vec<Trade> = Vec::with_capacity(BATCH_SIZE);
            let mut total: u64 = 0;
            let mut first_line = true;
            // Reuse a single line buffer to avoid per-line heap allocation.
            let mut line_buf: Vec<u8> = Vec::with_capacity(256);

            loop {
                line_buf.clear();
                let n = buf_reader
                    .read_until(b'\n', &mut line_buf)
                    .map_err(IngestError::Io)?;
                if n == 0 {
                    break; // EOF
                }

                // Strip trailing newline / carriage-return.
                let bytes = line_buf.as_slice();
                let bytes = bytes.strip_suffix(b"\n").unwrap_or(bytes);
                let bytes = bytes.strip_suffix(b"\r").unwrap_or(bytes);

                // Skip header row.
                if first_line {
                    first_line = false;
                    if bytes.starts_with(b"agg_trade_id") || bytes.starts_with(b"id") {
                        continue;
                    }
                }

                if bytes.is_empty() {
                    continue;
                }

                let trade = parse_line(bytes, symbol_id)?;
                batch.push(trade);
                total += 1;

                if batch.len() == BATCH_SIZE {
                    on_batch(&batch)?;
                    batch.clear();
                }
            }

            // Flush remaining trades.
            if !batch.is_empty() {
                on_batch(&batch)?;
            }

            Ok(total)
        }

        /// Parses a single CSV line into a `Trade`.
        ///
        /// Uses manual field splitting on commas — avoids any heap allocation per line.
        /// Returns `IngestError::ParseError` on malformed input.
        fn parse_line(bytes: &[u8], symbol_id: SymbolId) -> Result<Trade, IngestError> {
            // Split on commas.  Binance aggTrades has exactly 7 fields.
            let mut fields = [0usize; 8]; // start indices of each field
            fields[0] = 0;
            let mut nfields = 1usize;

            for (i, &b) in bytes.iter().enumerate() {
                if b == b',' {
                    if nfields >= 8 {
                        return Err(IngestError::ParseError("too many fields".into()));
                    }
                    fields[nfields] = i + 1;
                    nfields += 1;
                }
            }

            if nfields < 7 {
                return Err(IngestError::ParseError(format!(
                    "expected 7 fields, got {nfields}"
                )));
            }

            // Field boundaries.
            let field = |idx: usize| -> &[u8] {
                let start = fields[idx];
                let end = if idx + 1 < nfields {
                    fields[idx + 1] - 1
                } else {
                    bytes.len()
                };
                &bytes[start..end]
            };

            // Field 0: agg_trade_id (used as trade_id)
            let trade_id = parse_u64(field(0))?;

            // Field 1: price (decimal string → Decimal64)
            let price = parse_price(field(1))?;

            // Field 2: qty (decimal string — store as fixed-point u64 with exponent -8)
            let size = parse_qty(field(2))?;

            // Field 5: transact_time (milliseconds, or microseconds when
            // that would not fit)
            let raw = parse_u64(field(5))?;
            let ts = if raw <= 9_223_372_036_854 {
                raw as i64 * 1_000_000
            } else if raw <= 9_223_372_036_854_775 {
                raw as i64 * 1_000
            } else {
                return Err(IngestError::ParseError("timestamp out of range".into()));
            };

            // Field 6: is_buyer_maker ("true" = sell aggressor, "false" = buy aggressor)
            let side = match field(6) {
                b"true" | b"True" | b"TRUE" => Side::Sell,
                b"false" | b"False" | b"FALSE" => Side::Buy,
                _ => Side::Unknown,
            };

            Ok(Trade {
                symbol: symbol_id,
                ts,
                price,
                size,
                side,
                trade_id,
            })
        }

        /// Parses a decimal price string into `Decimal64`.
        ///
        /// Finds the decimal point, counts the digits after it (= exponent magnitude),
        /// then parses mantissa as an integer — no floating-point involved.
        ///
        /// Examples:
        ///   "50000.12"  → Decimal64 { mantissa: 5000012, exponent: -2 }
        ///   "100"       → Decimal64 { mantissa: 100,     exponent: 0  }
        ///   "0.00001"   → Decimal64 { mantissa: 1,       exponent: -5 }
        fn parse_price(bytes: &[u8]) -> Result<Decimal64, IngestError> {
            // Find decimal point.
            let dot_pos = bytes.iter().position(|&b| b == b'.');

            match dot_pos {
                None => {
                    // Integer price.
                    let mantissa = parse_i64(bytes)?;
                    Ok(Decimal64 {
                        mantissa,
                        exponent: 0,
                    })
                }
                Some(dot) => {
                    let frac = &bytes[dot + 1..];
                    let exponent = -(frac.len() as i8);

                    // Build mantissa by parsing integer + fractional parts together.
                    let int_part = parse_i64(&bytes[..dot])?;
                    let frac_part = parse_u64(frac)?;

                    // Scale int_part by 10^frac.len() then add frac_part.
                    let scale = 10i64.checked_pow(frac.len() as u32).ok_or_else(|| {
                        IngestError::ParseError("price has too many decimals".into())
                    })?;
                    let mantissa = int_part
                        .checked_mul(scale)
                        .and_then(|v| v.checked_add(frac_part as i64))
                        .ok_or_else(|| IngestError::ParseError("price overflow".into()))?;

                    Ok(Decimal64 { mantissa, exponent })
                }
            }
        }

        /// Parses a quantity string into a u64 scaled to 8 decimal places (satoshi-style).
        ///
        /// "0.001" → 100_000 (with implicit exponent -8 stored separately in the schema)
        ///
        /// We store qty as the number of "minor units" (smallest representable quantity).
        /// For Binance spot: 8 decimal places = satoshi scale.
        fn parse_qty(bytes: &[u8]) -> Result<u64, IngestError> {
            let dot_pos = bytes.iter().position(|&b| b == b'.');

            const SCALE_DECIMALS: u32 = 8;
            const SCALE: u64 = 100_000_000; // 10^8

            match dot_pos {
                None => {
                    let n = parse_u64(bytes)?;
                    n.checked_mul(SCALE)
                        .ok_or_else(|| IngestError::ParseError("qty overflow".into()))
                }
                Some(dot) => {
                    let int_part = parse_u64(&bytes[..dot])?;
                    let frac = &bytes[dot + 1..];

                    // Truncate or pad fractional part to exactly SCALE_DECIMALS digits.
                    let frac_digits = frac.len() as u32;
                    let (frac_val, frac_scale) = if frac_digits <= SCALE_DECIMALS {
                        let val = parse_u64(frac)?;
                        let scale = 10u64.pow(SCALE_DECIMALS - frac_digits);
                        (val * scale, SCALE)
                    } else {
                        // More digits than we store: truncate.
                        let val = parse_u64(&frac[..SCALE_DECIMALS as usize])?;
                        (val, SCALE)
                    };

                    int_part
                        .checked_mul(frac_scale)
                        .and_then(|v| v.checked_add(frac_val))
                        .ok_or_else(|| IngestError::ParseError("qty overflow".into()))
                }
            }
        }

        /// Parses an ASCII decimal string as u64.  Returns error on non-digit bytes.
        #[inline]
        fn parse_u64(bytes: &[u8]) -> Result<u64, IngestError> {
            if bytes.is_empty() {
                return Err(IngestError::ParseError("empty u64 field".into()));
            }
            let mut val: u64 = 0;
            for &b in bytes {
                if !b.is_ascii_digit() {
                    return Err(IngestError::ParseError(format!(
                        "non-digit byte 0x{b:02x} in u64 field"
                    )));
                }
                val = val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add((b - b'0') as u64))
                    .ok_or_else(|| IngestError::ParseError("u64 overflow".into()))?;
            }
            Ok(val)
        }

        /// Parses an ASCII decimal string as i64 (handles optional leading '-').
        #[inline]
        fn parse_i64(bytes: &[u8]) -> Result<i64, IngestError> {
            if bytes.is_empty() {
                return Err(IngestError::ParseError("empty i64 field".into()));
            }
            if bytes[0] == b'-' {
                let mag = parse_u64(&bytes[1..])?;
                Ok(-(mag as i64))
            } else {
                Ok(parse_u64(bytes)? as i64)
            }
        }
    }
}
