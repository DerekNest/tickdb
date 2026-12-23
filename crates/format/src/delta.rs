//! Integer columns of format version 2: `ts`, price mantissas, `size` and
//! `trade_id`.
//!
//! Market data has more precision in its units than in its values. Binance
//! reports times in microseconds, which we store as nanoseconds, and prices
//! and sizes with eight decimals of which BTCUSDT uses two and five. So every
//! column starts with its **unit**, the largest number that divides all of its
//! values, and stores the values divided by it:
//!
//! ```text
//! deltas: [unit: varint] [v[i] / unit - v[i-1] / unit: zigzag varint]*   (v[-1] = 0)
//! plain:  [unit: varint] [v[i] / unit: varint]*
//! ```
//!
//! `ts`, price and `trade_id` change little from one row to the next, so they
//! are stored as deltas. A size says nothing about the next one, so sizes are
//! stored plain.
//!
//! # Why not delta-of-delta for `ts`, as in version 1
//!
//! Delta-of-delta is good for ticks at a steady rate. Real trades come in
//! bursts, where the previous gap predicts the next one badly and taking the
//! difference of two gaps only adds noise. On a day of BTCUSDT it needs 1.44
//! bytes per trade after compression and plain deltas need 1.16.

use crate::{varint, Error};

/// Appends `values` to `buf` as deltas. Works for any `i64`s: deltas that
/// overflow wrap around, and wrap back when they are added up again.
pub fn encode_deltas(values: &[i64], buf: &mut Vec<u8>) {
    // A unit of 2^63 (only i64::MIN and zeros) does not fit an i64.
    let unit = i64::try_from(unit(values.iter().map(|v| v.unsigned_abs()))).unwrap_or(1);
    varint::encode_u64(unit as u64, buf);
    let mut prev = 0i64;
    for v in values {
        let v = v / unit;
        varint::encode_i64(v.wrapping_sub(prev), buf);
        prev = v;
    }
}

/// Decodes exactly `n_rows` values written by `encode_deltas`, handing each
/// to `map` on its way into the result.
pub fn decode_deltas<T>(
    src: &[u8],
    n_rows: usize,
    map: impl Fn(i64) -> T,
) -> Result<Vec<T>, Error> {
    let (unit, rows) = read_unit(src, n_rows)?;
    let unit = unit as i64;
    let mut out = Vec::with_capacity(n_rows);
    let mut v = 0i64;
    varint::decode_each(rows, n_rows, |delta| {
        v = v.wrapping_add(varint::zigzag_decode(delta));
        out.push(map(v.wrapping_mul(unit)));
    })?;
    Ok(out)
}

/// Appends `values` to `buf` without deltas.
pub fn encode_plain(values: &[u64], buf: &mut Vec<u8>) {
    let unit = unit(values.iter().copied());
    varint::encode_u64(unit, buf);
    for v in values {
        varint::encode_u64(v / unit, buf);
    }
}

/// Decodes exactly `n_rows` values written by `encode_plain`.
pub fn decode_plain(src: &[u8], n_rows: usize) -> Result<Vec<u64>, Error> {
    let (unit, rows) = read_unit(src, n_rows)?;
    let mut out = Vec::with_capacity(n_rows);
    varint::decode_each(rows, n_rows, |v| out.push(v.wrapping_mul(unit)))?;
    Ok(out)
}

/// The greatest common divisor of `values`; 1 if they are all 0.
fn unit(values: impl Iterator<Item = u64>) -> u64 {
    let mut unit = 0;
    for v in values {
        let mut rest = v;
        // Euclid's algorithm. Once `unit` is found this is one division.
        while rest != 0 {
            (unit, rest) = (rest, unit % rest);
        }
        if unit == 1 {
            break;
        }
    }
    unit.max(1)
}

/// Splits a column into its unit and its rows, and checks that `n_rows` rows
/// can be there (a varint is at least one byte) before any memory is reserved
/// for them.
fn read_unit(src: &[u8], n_rows: usize) -> Result<(u64, &[u8]), Error> {
    let (unit, used) = varint::decode_u64(src)?;
    let rows = &src[used..];
    if n_rows > rows.len() {
        return Err(Error::AllocationGuard {
            declared: n_rows,
            remaining: rows.len(),
        });
    }
    Ok((unit, rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn deltas(values: &[i64]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_deltas(values, &mut buf);
        buf
    }

    fn plain(values: &[u64]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_plain(values, &mut buf);
        buf
    }

    #[test]
    fn unit_is_the_largest_common_divisor() {
        for (values, want) in [
            (&[3_000_000, 5_000_000, 12_000_000][..], 1_000_000),
            (&[12, 18, 24], 6),
            (&[7, 11], 1),
            (&[0, 0, 40], 40),
            (&[0, 0], 1),
            (&[], 1),
        ] {
            assert_eq!(unit(values.iter().copied()), want, "{values:?}");
        }
    }

    #[test]
    fn consecutive_ids_take_one_byte_each() {
        let ids: Vec<i64> = (3_000_000_000..3_000_001_000).collect();
        // One byte of unit, five for the first id, one for each of the rest.
        assert_eq!(deltas(&ids).len(), 1 + 5 + 999);
    }

    #[test]
    fn unused_decimals_cost_nothing() {
        let cents: Vec<i64> = (0..1000).map(|i| 4_574_022 + i % 7).collect();
        let e8: Vec<i64> = cents.iter().map(|c| c * 1_000_000).collect();
        assert!(deltas(&e8).len() <= deltas(&cents).len() + 3);
    }

    #[test]
    fn extremes_roundtrip() {
        for values in [
            &[i64::MIN, 0, i64::MIN][..],
            &[i64::MIN, i64::MAX, -1, 0, 1],
            &[i64::MAX],
            &[],
        ] {
            let back = decode_deltas(&deltas(values), values.len(), |v| v).unwrap();
            assert_eq!(back, values);
        }
        let values = [u64::MAX, 0, u64::MAX];
        assert_eq!(decode_plain(&plain(&values), 3).unwrap(), values);
    }

    #[test]
    fn more_rows_than_bytes_is_refused_before_allocating() {
        let buf = plain(&[1, 2, 3]);
        for n_rows in [4, usize::MAX] {
            assert!(matches!(
                decode_plain(&buf, n_rows),
                Err(Error::AllocationGuard { .. })
            ));
        }
    }

    proptest! {
        #[test]
        fn prop_roundtrip(values: Vec<i64>, scale in 1i64..1_000_000) {
            let scaled: Vec<i64> = values.iter().map(|v| (v >> 20) * scale).collect();
            for values in [&values, &scaled] {
                let back = decode_deltas(&deltas(values), values.len(), |v| v).unwrap();
                prop_assert_eq!(&back, values);
                let values: Vec<u64> = values.iter().map(|&v| v as u64).collect();
                prop_assert_eq!(decode_plain(&plain(&values), values.len()).unwrap(), values);
            }
        }

        #[test]
        fn prop_decode_never_panics(src: Vec<u8>, n_rows in 0usize..300) {
            let _ = decode_deltas(&src, n_rows, |v| v);
            let _ = decode_plain(&src, n_rows);
        }
    }
}
