/// Delta + zigzag + varint encoding for price mantissas.
///
/// # Representation
///
/// Prices are stored as `Decimal64 { mantissa: i64, exponent: i8 }`.
/// The actual price is `mantissa * 10^exponent`.
///
/// Within a (segment, symbol) block all trades typically share the same
/// exponent (e.g., BTCUSDT with 2 decimal places → exponent = -2).
/// When that holds, the deltas between successive mantissas are tiny
/// (a few ticks), compressing extremely well with zigzag + varint.
///
/// # Block-level exponent handling
///
/// All `Decimal64` entries in a block must be reduced to a single common
/// exponent before encoding their mantissas.
///
/// Algorithm:
/// 1. Find `min_exp = min(entry.exponent for entry in block)`.
/// 2. For each entry: `scaled_mantissa = entry.mantissa * 10^(entry.exponent - min_exp)`.
///    (Because `min_exp` is the most negative, the scale factor is ≥ 1.)
/// 3. If any rescale would overflow `i64`, fall back to the raw fallback path
///    (XOR-with-previous on the raw IEEE-754 f64 bit pattern, then varint of XOR).
/// 4. Encode deltas of the scaled mantissas with zigzag + varint.
///
/// The block header records `min_exp` and a flag bit distinguishing the two paths.
///
/// # Wire format per block
///
/// ```text
/// [flags: u8]            bit 0 = 0 → delta path, 1 → raw f64-XOR fallback
/// [exponent: i8]         common exponent (only meaningful on delta path)
/// [first_mantissa or first_f64_bits: i64 LE, 8 bytes]
/// [successive delta/xor values: zigzag+varint i64]*
/// ```
use crate::{varint, Error};

const FLAG_FALLBACK: u8 = 0x01;

/// The exponent of every mantissa the fallback path decodes to (8 decimal
/// places). The header's exponent byte is 0 there and means nothing.
const FALLBACK_EXPONENT: i8 = -8;

/// A price value stored as fixed-point decimal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Decimal64 {
    pub mantissa: i64,
    pub exponent: i8,
}

/// Encodes a slice of `Decimal64` prices into `buf`.
///
/// Returns the common exponent used (valid only on the delta path; on
/// the fallback path the exponent field in the header is set to 0 and
/// should be ignored by the reader).
pub fn encode(prices: &[Decimal64], buf: &mut Vec<u8>) {
    if prices.is_empty() {
        return;
    }

    // Determine the minimum (most negative) exponent in the block.
    // prices is non-empty (checked by caller); fold is infallible.
    let min_exp = prices.iter().map(|p| p.exponent).fold(i8::MAX, i8::min);

    // Attempt to rescale every price to min_exp.  If any rescale overflows
    // i64, we fall back to the f64-XOR path.
    match try_rescale(prices, min_exp) {
        Some(mantissas) => encode_delta_path(&mantissas, min_exp, buf),
        None => encode_fallback_path(prices, buf),
    }
}

/// The exponent that goes with the mantissas of an encoded price column:
/// the price of a row is `mantissa * 10^exponent`. 0 for an empty column.
pub fn column_exponent(src: &[u8]) -> i8 {
    match src {
        [flags, ..] if flags & FLAG_FALLBACK != 0 => FALLBACK_EXPONENT,
        [_, exponent, ..] => *exponent as i8,
        _ => 0,
    }
}

/// True if `encode` can store these prices exactly, on the delta path.
/// Otherwise the prices are too far apart to share one exponent in an i64,
/// and `encode` would fall back to rounded f64s.
pub fn fits_one_exponent(prices: impl Iterator<Item = Decimal64> + Clone) -> bool {
    let min_exp = prices.clone().map(|p| p.exponent).fold(i8::MAX, i8::min);
    // The usual case, one exponent for all, needs no multiplication.
    let mut prices = prices.filter(|p| p.exponent != min_exp);
    prices.all(|p| rescale(p, min_exp).is_some())
}

/// Decodes exactly `n_rows` prices from `src`.
///
/// Never panics; returns an error on malformed input.
pub fn decode(src: &[u8], n_rows: usize) -> Result<Vec<Decimal64>, Error> {
    if n_rows == 0 {
        return Ok(Vec::new());
    }
    let header = check_header(src, n_rows)?;
    if header.fallback {
        decode_fallback_path(src, n_rows)
    } else {
        let mut out = Vec::with_capacity(n_rows);
        decode_delta_path(src, n_rows, header.first_raw, |mantissa| {
            out.push(Decimal64 {
                mantissa,
                exponent: header.exponent,
            })
        })?;
        Ok(out)
    }
}

/// Decodes exactly `n_rows` prices from `src` and returns only their
/// mantissas: the same as `decode(src, n_rows)` followed by taking
/// `.mantissa` of each price, but on the usual delta path it writes the
/// mantissas straight into the result without building `Decimal64`s.
pub fn decode_mantissas(src: &[u8], n_rows: usize) -> Result<Vec<i64>, Error> {
    if n_rows == 0 {
        return Ok(Vec::new());
    }
    let header = check_header(src, n_rows)?;
    if header.fallback {
        // Rare (only when rescaling would overflow); not worth a second copy.
        Ok(decode_fallback_path(src, n_rows)?
            .iter()
            .map(|p| p.mantissa)
            .collect())
    } else {
        let mut out = Vec::with_capacity(n_rows);
        decode_delta_path(src, n_rows, header.first_raw, |mantissa| out.push(mantissa))?;
        Ok(out)
    }
}

/// The fixed 10-byte header at the start of a price column.
struct Header {
    fallback: bool,
    exponent: i8,
    /// The first mantissa (delta path) or the first f64's bits (fallback).
    first_raw: i64,
}

/// Checks that `src` can hold `n_rows` (≥ 1) prices and reads its header.
fn check_header(src: &[u8], n_rows: usize) -> Result<Header, Error> {
    // We need at least the 2-byte header + 8-byte first value.
    if src.len() < 10 {
        return Err(Error::Truncated {
            expected: 10 - src.len().min(10),
        });
    }

    // Allocation guard: after the 10-byte header, each subsequent value is at
    // least 1 varint byte.
    let min_needed = 10 + n_rows.saturating_sub(1);
    if n_rows > 1 && src.len() < min_needed {
        return Err(Error::AllocationGuard {
            declared: n_rows,
            remaining: src.len(),
        });
    }

    let s = &src[2..10];
    Ok(Header {
        fallback: src[0] & FLAG_FALLBACK != 0,
        exponent: src[1] as i8,
        first_raw: i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]),
    })
}

// ── Delta path ────────────────────────────────────────────────────────────────

/// Tries to rescale all mantissas to `min_exp`.
///
/// Returns `None` if any rescale would overflow `i64`.
fn try_rescale(prices: &[Decimal64], min_exp: i8) -> Option<Vec<i64>> {
    prices.iter().map(|&p| rescale(p, min_exp)).collect()
}

/// `p`'s mantissa at exponent `min_exp` (which must be ≤ `p.exponent`), or
/// `None` if it does not fit an `i64`.
pub(crate) fn rescale(p: Decimal64, min_exp: i8) -> Option<i64> {
    if p.exponent == min_exp {
        return Some(p.mantissa);
    }
    // Widened: exponents 127 and -128 are 255 apart, more than an i8 holds.
    let shift = (p.exponent as i32 - min_exp as i32) as u32;
    p.mantissa.checked_mul(10i64.checked_pow(shift)?)
}

fn encode_delta_path(mantissas: &[i64], exponent: i8, buf: &mut Vec<u8>) {
    buf.push(0x00); // flags: delta path
    buf.push(exponent as u8);

    // First mantissa stored verbatim.
    buf.extend_from_slice(&mantissas[0].to_le_bytes());

    // Subsequent values encoded as zigzag+varint deltas.
    // Mantissa deltas for market prices are typically small (1–10 ticks).
    //
    // Uses wrapping arithmetic: real prices never overflow, but the encoder
    // must be panic-free on arbitrary i64 mantissas (proptest generates
    // i64::MIN/MAX extremes), and wrapping_sub/wrapping_add form a group
    // under mod 2^64 — so `a.wrapping_add(b.wrapping_sub(a)) == b` holds
    // EXACTLY for every i64, making the roundtrip exact even when
    // intermediate deltas "overflow" by wrapping. Same reasoning as
    // `dod::encode` for timestamp deltas.
    let mut prev = mantissas[0];
    for &m in &mantissas[1..] {
        let delta = m.wrapping_sub(prev);
        varint::encode_i64(delta, buf);
        prev = m;
    }
}

/// Hands each of the `n_rows` mantissas to `emit`, in order: the first one
/// from the header, then each previous one plus the next zigzag delta.
fn decode_delta_path(
    src: &[u8],
    n_rows: usize,
    first_mantissa: i64,
    mut emit: impl FnMut(i64),
) -> Result<(), Error> {
    emit(first_mantissa);

    // The deltas start past flags(1) + exp(1) + first(8).
    let mut prev = first_mantissa;
    varint::decode_each(&src[10..], n_rows - 1, |zigzagged| {
        // wrapping_add is the exact inverse of encode's wrapping_sub — see
        // the comment in encode_delta_path.
        let m = prev.wrapping_add(varint::zigzag_decode(zigzagged));
        emit(m);
        prev = m;
    })?;
    Ok(())
}

// ── Fallback path (f64 XOR) ───────────────────────────────────────────────────
//
// When mantissas cannot be rescaled without overflow, we convert each price to
// f64, store the first as raw bits, then store successive XOR-with-previous
// values encoded as zigzag+varint.  XOR of close IEEE-754 doubles shares many
// high bits, so varint compression still helps.

fn encode_fallback_path(prices: &[Decimal64], buf: &mut Vec<u8>) {
    buf.push(FLAG_FALLBACK);
    buf.push(0x00); // exponent field unused in fallback; reserved as 0

    let to_f64 = |p: &Decimal64| -> f64 { (p.mantissa as f64) * 10f64.powi(p.exponent as i32) };

    let first_bits = to_f64(&prices[0]).to_bits() as i64;
    buf.extend_from_slice(&first_bits.to_le_bytes());

    let mut prev_bits = first_bits as u64;
    for p in &prices[1..] {
        let bits = to_f64(p).to_bits();
        let xor = (bits ^ prev_bits) as i64;
        varint::encode_i64(xor, buf);
        prev_bits = bits;
    }
}

fn decode_fallback_path(src: &[u8], n_rows: usize) -> Result<Vec<Decimal64>, Error> {
    // The fallback path loses the exact mantissa: every value comes back
    // rounded to 8 decimal places, and one past about 9.2e10 is cut off there.
    // `SegmentWriter` never writes it any more (it splits the block instead,
    // see `fits_one_exponent`); this is for files written before that.
    let s = &src[2..10];
    let first_bits = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]) as u64;
    let first_f64 = f64::from_bits(first_bits);

    let scale = 10i64.pow(8); // matches FALLBACK_EXPONENT

    let f64_to_decimal = |f: f64| -> Decimal64 {
        Decimal64 {
            mantissa: (f * scale as f64).round() as i64,
            exponent: FALLBACK_EXPONENT,
        }
    };

    let mut out = Vec::with_capacity(n_rows);
    out.push(f64_to_decimal(first_f64));

    let mut pos = 10usize;
    let mut prev_bits = first_bits;

    for _ in 1..n_rows {
        let (xor_signed, consumed) = varint::decode_i64(&src[pos..])?;
        pos += consumed;
        let bits = (xor_signed as u64) ^ prev_bits;
        let f = f64::from_bits(bits);
        out.push(f64_to_decimal(f));
        prev_bits = bits;
    }

    Ok(out)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn d(mantissa: i64, exponent: i8) -> Decimal64 {
        Decimal64 { mantissa, exponent }
    }

    #[test]
    fn empty() {
        let mut buf = Vec::new();
        encode(&[], &mut buf);
        assert!(buf.is_empty());
        assert_eq!(decode(&[], 0).unwrap(), vec![]);
    }

    #[test]
    fn single_price() {
        let prices = vec![d(5432100, -2)];
        let mut buf = Vec::new();
        encode(&prices, &mut buf);
        let decoded = decode(&buf, 1).unwrap();
        assert_eq!(decoded, prices);
    }

    #[test]
    fn same_exponent_delta_path() {
        // BTC prices near 50000.00 with exponent -2.
        let prices = vec![
            d(5000000, -2),
            d(5000001, -2),
            d(4999999, -2),
            d(5000050, -2),
        ];
        let mut buf = Vec::new();
        encode(&prices, &mut buf);
        assert_eq!(buf[0], 0x00, "expected delta-path flag");
        let decoded = decode(&buf, 4).unwrap();
        assert_eq!(decoded, prices);
    }

    #[test]
    fn mixed_exponents_rescaled() {
        // exponents -2 and -3 → rescale to -3.
        let prices = vec![d(50000, -2), d(500010, -3), d(50002, -2)];
        let mut buf = Vec::new();
        encode(&prices, &mut buf);
        assert_eq!(buf[0], 0x00, "expected delta-path flag after rescale");
        let decoded = decode(&buf, 3).unwrap();
        // After rescaling to exponent -3, the original values should be preserved.
        for (orig, dec) in prices.iter().zip(decoded.iter()) {
            let orig_val = orig.mantissa as f64 * 10f64.powi(orig.exponent as i32);
            let dec_val = dec.mantissa as f64 * 10f64.powi(dec.exponent as i32);
            let diff = (orig_val - dec_val).abs();
            assert!(diff < 1e-6, "orig={orig_val} dec={dec_val}");
        }
    }

    #[test]
    fn decode_truncated_no_panic() {
        let prices = vec![d(100, -2), d(101, -2), d(102, -2)];
        let mut buf = Vec::new();
        encode(&prices, &mut buf);
        // Give only the header — should error, not panic.
        let _ = decode(&buf[..5], 3);
    }

    #[test]
    fn decode_arbitrary_no_panic() {
        let _ = decode(b"\x00\xfe\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80", 4);
    }

    #[test]
    fn exponents_far_apart_do_not_overflow() {
        // 127 - (-128) does not fit an i8.
        let prices = [d(1, i8::MAX), d(1, i8::MIN)];
        assert!(!fits_one_exponent(prices.iter().copied()));
        encode(&prices, &mut Vec::new());
    }

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn prop_mantissas_and_column_exponent_give_the_price(
            mantissas in proptest::collection::vec(-1_000_000_000_000i64..1_000_000_000_000, 1..60),
            exponents in proptest::collection::vec(-8i8..=0, 1..60),
        ) {
            let prices: Vec<Decimal64> = mantissas.iter().zip(exponents.iter().cycle())
                .map(|(&mantissa, &exponent)| Decimal64 { mantissa, exponent })
                .collect();
            let mut buf = Vec::new();
            encode(&prices, &mut buf);
            let scale = 10f64.powi(column_exponent(&buf) as i32);
            for (p, m) in prices.iter().zip(decode_mantissas(&buf, prices.len()).unwrap()) {
                let want = p.mantissa as f64 * 10f64.powi(p.exponent as i32);
                let got = m as f64 * scale;
                if want.abs() > 9.2e10 && !fits_one_exponent(prices.iter().copied()) {
                    continue; // the fallback path cannot hold it
                }
                prop_assert!((want - got).abs() <= 1e-9 * want.abs().max(1.0), "{want} vs {got}");
            }
        }

        #[test]
        fn prop_same_exponent_roundtrip(
            mantissas in proptest::collection::vec(-1_000_000_000i64..1_000_000_000, 1..256),
            exponent in -8i8..=0,
        ) {
            let prices: Vec<Decimal64> = mantissas.iter()
                .map(|&m| Decimal64 { mantissa: m, exponent })
                .collect();
            let mut buf = Vec::new();
            encode(&prices, &mut buf);
            let decoded = decode(&buf, prices.len()).unwrap();
            prop_assert_eq!(decoded, prices);
        }

        #[test]
        fn prop_decode_no_panic(data: Vec<u8>, n in 0usize..512) {
            let _ = decode(&data, n);
        }

        #[test]
        fn prop_batch_matches_scalar(
            flags in prop_oneof![Just(0u8), Just(FLAG_FALLBACK), any::<u8>()],
            head in proptest::collection::vec(any::<u8>(), 0..11),
            body in crate::varint::test_bytes::tricky_bytes(),
            n in 0usize..400,
        ) {
            // `flags` then `head` stand in for the 10-byte header, sometimes short.
            let src = [vec![flags], head, body].concat();
            check_against_scalar(&src, n)?;
        }

        #[test]
        fn prop_batch_matches_scalar_on_real_columns(
            mantissas in proptest::collection::vec(any::<i64>(), 1..300),
            exponents in proptest::collection::vec(-8i8..=0, 1..300),
            cut in any::<proptest::sample::Index>(),
            extra in 0usize..3,
        ) {
            // Mixed exponents and huge mantissas sometimes take the fallback path.
            let prices: Vec<Decimal64> = mantissas.iter().zip(exponents.iter().cycle())
                .map(|(&mantissa, &exponent)| Decimal64 { mantissa, exponent })
                .collect();
            let mut buf = Vec::new();
            encode(&prices, &mut buf);
            let end = cut.index(buf.len() + 1);
            for n in [prices.len(), prices.len() + extra, prices.len().saturating_sub(extra)] {
                check_against_scalar(&buf, n)?;
                check_against_scalar(&buf[..end], n)?;
            }
        }
    }

    /// `decode` and `decode_mantissas` must both give what the old scalar
    /// `decode` gave (for `decode_mantissas`: its mantissas).
    fn check_against_scalar(src: &[u8], n: usize) -> Result<(), TestCaseError> {
        let want = decode_scalar(src, n);
        prop_assert_eq!(format!("{:?}", decode(src, n)), format!("{:?}", want));
        let want_mantissas = want.map(|p| p.iter().map(|p| p.mantissa).collect::<Vec<_>>());
        prop_assert_eq!(
            format!("{:?}", decode_mantissas(src, n)),
            format!("{:?}", want_mantissas)
        );
        Ok(())
    }

    /// `decode` as it was before the batch varint decoder: one
    /// `varint::decode_i64` call per row. The fallback path is unchanged,
    /// so the reference calls it as it is.
    fn decode_scalar(src: &[u8], n_rows: usize) -> Result<Vec<Decimal64>, Error> {
        if n_rows == 0 {
            return Ok(Vec::new());
        }
        if src.len() < 10 {
            return Err(Error::Truncated {
                expected: 10 - src.len().min(10),
            });
        }
        let min_needed = 10 + n_rows.saturating_sub(1);
        if n_rows > 1 && src.len() < min_needed {
            return Err(Error::AllocationGuard {
                declared: n_rows,
                remaining: src.len(),
            });
        }
        let flags = src[0];
        let exponent = src[1] as i8;
        let s = &src[2..10];
        let first_mantissa = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
        if flags & FLAG_FALLBACK != 0 {
            return decode_fallback_path(src, n_rows);
        }
        let mut out = Vec::with_capacity(n_rows);
        out.push(Decimal64 {
            mantissa: first_mantissa,
            exponent,
        });
        let mut pos = 10usize;
        let mut prev = first_mantissa;
        for _ in 1..n_rows {
            let (delta, consumed) = varint::decode_i64(&src[pos..])?;
            pos += consumed;
            let m = prev.wrapping_add(delta);
            out.push(Decimal64 {
                mantissa: m,
                exponent,
            });
            prev = m;
        }
        Ok(out)
    }
}
