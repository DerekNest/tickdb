/// LEB128 unsigned varint encoding / decoding, plus zigzag mapping for signed integers.
///
/// All other encoders in this crate build on top of these primitives.
use crate::Error;

// ── Unsigned LEB128 ──────────────────────────────────────────────────────────

/// Appends the LEB128 encoding of `value` to `buf`.
///
/// LEB128: emit 7 bits per byte, LSB first.  Set the high bit on every byte
/// except the last.  A u64 fits in at most 10 bytes (⌈64/7⌉ = 10).
pub fn encode_u64(mut value: u64, buf: &mut Vec<u8>) {
    loop {
        // Take the lowest 7 bits.
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            // More bytes follow — set the continuation bit.
            byte |= 0x80;
        }
        buf.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// Decodes one LEB128 u64 from `src`, returning `(value, bytes_consumed)`.
///
/// Returns `Error::Truncated` if `src` ends mid-varint, or
/// `Error::VarintOverflow` if the value exceeds 64 bits.
pub fn decode_u64(src: &[u8]) -> Result<(u64, usize), Error> {
    let mut result: u64 = 0;
    let mut shift = 0u32;

    for (i, &byte) in src.iter().enumerate() {
        if shift >= 64 {
            // A 10-byte varint is valid (max u64), but 11+ bytes means the
            // value cannot fit in u64.
            return Err(Error::VarintOverflow);
        }
        // The bottom 7 bits are data.
        let low7 = (byte & 0x7F) as u64;
        result |= low7 << shift;
        shift += 7;

        if byte & 0x80 == 0 {
            // Continuation bit clear → this is the final byte.
            return Ok((result, i + 1));
        }
    }

    Err(Error::Truncated { expected: 1 })
}

// ── Zigzag mapping (signed ↔ unsigned) ──────────────────────────────────────

/// Maps a signed i64 to an unsigned u64 using zigzag encoding.
///
/// Zigzag maps small-magnitude signed values to small unsigned values so that
/// LEB128 compression is effective on negative numbers:
///   0 → 0,  -1 → 1,  1 → 2,  -2 → 3,  2 → 4, …
///
/// Formula: `(n << 1) ^ (n >> 63)`.
/// The arithmetic right-shift fills the upper bits with the sign bit, giving
/// an all-ones mask for negative numbers.
#[inline]
pub fn zigzag_encode(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

/// Inverts zigzag encoding.
///
/// Formula: `(u >> 1) ^ -(u & 1)`.
/// The mask `-(u & 1)` is all-ones when the LSB is 1 (was negative), all-zeros
/// otherwise — this is the arithmetic XOR complement of the right-shift.
#[inline]
pub fn zigzag_decode(u: u64) -> i64 {
    ((u >> 1) as i64) ^ -((u & 1) as i64)
}

// ── Signed convenience wrappers ──────────────────────────────────────────────

/// Zigzag-encodes `value` then appends its LEB128 form to `buf`.
#[inline]
pub fn encode_i64(value: i64, buf: &mut Vec<u8>) {
    encode_u64(zigzag_encode(value), buf);
}

/// Decodes a zigzag+LEB128 i64 from `src`, returning `(value, bytes_consumed)`.
#[inline]
pub fn decode_i64(src: &[u8]) -> Result<(i64, usize), Error> {
    let (u, n) = decode_u64(src)?;
    Ok((zigzag_decode(u), n))
}

// ── Batch helpers used by other encoder modules ──────────────────────────────

/// Encodes a slice of u64s as successive LEB128 varints into `buf`.
pub fn encode_u64_slice(values: &[u64], buf: &mut Vec<u8>) {
    for &v in values {
        encode_u64(v, buf);
    }
}

/// Decodes exactly `n_rows` LEB128 u64 values from `src`.
pub fn decode_u64_slice(src: &[u8], n_rows: usize) -> Result<Vec<u64>, Error> {
    // Allocation guard: each varint is at least 1 byte.  If n_rows > src.len()
    // the decode would fail anyway, but we check upfront to avoid allocating a
    // huge Vec before we even start reading.
    if n_rows > src.len() {
        return Err(Error::AllocationGuard {
            declared: n_rows,
            remaining: src.len(),
        });
    }

    let mut out = Vec::with_capacity(n_rows);
    decode_each(src, n_rows, |v| out.push(v))?;
    Ok(out)
}

// ── Batch decoding ───────────────────────────────────────────────────────────

/// Decodes `n` varints from the start of `src`, in order, handing each value
/// to `f`. Returns the number of bytes they took.
///
/// Gives exactly what calling `decode_u64` `n` times would: the same values,
/// and on bad input the same error at the same varint (`f` has then been
/// called for the values before it). Each column decoder passes a closure
/// that turns the raw value into its own (zigzag, running sums, ...), so a
/// whole column is decoded in one pass with no intermediate `Vec`.
///
/// Why it is faster than calling `decode_u64` per value: while at least 8
/// bytes remain, it loads them as one `u64` and looks at all 8 continuation
/// bits at once. If none is set and 8 or more values are still wanted, those
/// are 8 one-byte varints (the usual case for prices) and all 8 are handed
/// over together. Otherwise one bit operation finds where the next varint
/// ends, and its value is read out of the word with no bounds checks and no
/// overflow checks (a varint of at most 8 bytes holds at most 56 bits, so
/// it cannot overflow). A varint longer than 8 bytes, and the last few
/// bytes of the input, go through `decode_u64` itself, which is where every
/// error is produced.
#[inline]
pub fn decode_each(src: &[u8], n: usize, mut f: impl FnMut(u64)) -> Result<usize, Error> {
    // Bit 7 of every byte: the continuation bits.
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;

    let mut pos = 0usize;
    let mut left = n;
    while left > 0 {
        if pos + 8 <= src.len() {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(&src[pos..pos + 8]);
            let word = u64::from_le_bytes(bytes);

            // Eight one-byte varints in a row.
            if left >= 8 && word & HIGH_BITS == 0 {
                for b in bytes {
                    f(b as u64);
                }
                pos += 8;
                left -= 8;
                continue;
            }

            // A byte whose top bit is clear is the last byte of a varint.
            // `ends` has bit 7 of byte k set when byte k is such a byte.
            let ends = !word & HIGH_BITS;
            if ends != 0 {
                // Bytes up to and including the first end: 1..=8.
                let len = (ends.trailing_zeros() / 8 + 1) as usize;
                // Byte k carries bits 7k..7k+6 of the value.
                let mut value = 0u64;
                for k in 0..len {
                    value |= ((word >> (8 * k)) & 0x7F) << (7 * k);
                }
                f(value);
                pos += len;
                left -= 1;
                continue;
            }
        }

        // Slow path: fewer than 8 bytes left, or a varint longer than 8 bytes.
        let (value, used) = decode_u64(&src[pos..])?;
        f(value);
        pos += used;
        left -= 1;
    }
    Ok(pos)
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// Byte strings for checking the batch decoders against the scalar ones,
/// shared by the varint, dod and dz tests.
#[cfg(test)]
pub(crate) mod test_bytes {
    use proptest::collection::vec;
    use proptest::prelude::*;

    /// One varint-like piece: a proper encoding of a value of any length; a
    /// 10-byte varint whose last byte has bits beyond 64 (which `decode_u64`
    /// drops); or an overlong run of 10 to 13 continuation bytes.
    fn piece() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            4 => prop_oneof![
                0u64..128,
                0u64..1 << 21,
                0u64..1 << 35,
                (1u64 << 56)..=u64::MAX,
                any::<u64>(),
            ]
            .prop_map(|v| {
                let mut b = Vec::new();
                super::encode_u64(v, &mut b);
                b
            }),
            1 => (vec(0x80u8..=0xFF, 9), 0u8..0x80).prop_map(|(mut b, last)| {
                b.push(last);
                b
            }),
            1 => vec(0x80u8..=0xFF, 10..14),
        ]
    }

    /// Random bytes, bytes biased towards the interesting values, and runs
    /// of pieces, possibly cut short.
    pub(crate) fn tricky_bytes() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            vec(any::<u8>(), 0..300),
            vec(
                prop_oneof![
                    0u8..0x80,
                    0x80u8..=0xFF,
                    Just(0x80u8),
                    Just(0xFF),
                    Just(0x7F)
                ],
                0..300
            ),
            (
                vec(piece(), 0..80),
                any::<prop::sample::Index>(),
                any::<bool>()
            )
                .prop_map(|(pieces, cut, do_cut)| {
                    let mut b = pieces.concat();
                    if do_cut {
                        b.truncate(cut.index(b.len() + 1));
                    }
                    b
                }),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── zigzag round-trip ────────────────────────────────────────────────────

    #[test]
    fn zigzag_zero() {
        assert_eq!(zigzag_encode(0), 0);
        assert_eq!(zigzag_decode(0), 0);
    }

    #[test]
    fn zigzag_positive() {
        assert_eq!(zigzag_encode(1), 2);
        assert_eq!(zigzag_encode(i64::MAX), u64::MAX - 1);
    }

    #[test]
    fn zigzag_negative() {
        assert_eq!(zigzag_encode(-1), 1);
        assert_eq!(zigzag_encode(i64::MIN), u64::MAX);
    }

    #[test]
    fn zigzag_roundtrip_edges() {
        for v in [0i64, 1, -1, i64::MAX, i64::MIN, 127, -128] {
            assert_eq!(zigzag_decode(zigzag_encode(v)), v);
        }
    }

    // ── u64 varint ──────────────────────────────────────────────────────────

    #[test]
    fn u64_single_byte() {
        let mut buf = Vec::new();
        encode_u64(0, &mut buf);
        assert_eq!(buf, &[0x00]);
        let (v, n) = decode_u64(&buf).unwrap();
        assert_eq!((v, n), (0, 1));
    }

    #[test]
    fn u64_multibyte() {
        // 300 = 0x12C.  LEB128: 0xAC 0x02
        let mut buf = Vec::new();
        encode_u64(300, &mut buf);
        assert_eq!(buf, &[0xAC, 0x02]);
        let (v, n) = decode_u64(&buf).unwrap();
        assert_eq!((v, n), (300, 2));
    }

    #[test]
    fn u64_max() {
        let mut buf = Vec::new();
        encode_u64(u64::MAX, &mut buf);
        assert_eq!(buf.len(), 10); // u64::MAX needs exactly 10 bytes
        let (v, _) = decode_u64(&buf).unwrap();
        assert_eq!(v, u64::MAX);
    }

    #[test]
    fn decode_truncated() {
        // High bit set but no following byte — truncated stream.
        assert!(matches!(decode_u64(&[0x80]), Err(Error::Truncated { .. })));
    }

    #[test]
    fn decode_overflow() {
        // 11 bytes, all with continuation bits — value > 2^70, overflows u64.
        let bad = [0x80u8; 11];
        assert!(matches!(decode_u64(&bad), Err(Error::VarintOverflow)));
    }

    // ── i64 round-trip ──────────────────────────────────────────────────────

    #[test]
    fn i64_roundtrip_edges() {
        for v in [0i64, 1, -1, 127, -128, i64::MAX, i64::MIN] {
            let mut buf = Vec::new();
            encode_i64(v, &mut buf);
            let (decoded, _) = decode_i64(&buf).unwrap();
            assert_eq!(decoded, v, "failed for {v}");
        }
    }

    // ── proptest round-trips ─────────────────────────────────────────────────

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn prop_u64_roundtrip(v: u64) {
            let mut buf = Vec::new();
            encode_u64(v, &mut buf);
            let (decoded, consumed) = decode_u64(&buf).unwrap();
            prop_assert_eq!(decoded, v);
            prop_assert_eq!(consumed, buf.len());
        }

        #[test]
        fn prop_i64_roundtrip(v: i64) {
            let mut buf = Vec::new();
            encode_i64(v, &mut buf);
            let (decoded, consumed) = decode_i64(&buf).unwrap();
            prop_assert_eq!(decoded, v);
            prop_assert_eq!(consumed, buf.len());
        }

        #[test]
        fn prop_u64_slice_roundtrip(values in proptest::collection::vec(any::<u64>(), 0..512)) {
            let mut buf = Vec::new();
            encode_u64_slice(&values, &mut buf);
            let decoded = decode_u64_slice(&buf, values.len()).unwrap();
            prop_assert_eq!(decoded, values);
        }

        #[test]
        fn prop_decode_never_panics(data: Vec<u8>) {
            // The decoder must never panic on arbitrary bytes — it may return Err.
            let _ = decode_u64(&data);
        }

        #[test]
        fn prop_batch_matches_scalar(data in test_bytes::tricky_bytes(), n in 0usize..400) {
            check_batch_against_scalar(&data, n);
        }
    }

    // ── batch decoder against the scalar reference ───────────────────────────

    /// `decode_u64_slice` as it was before the batch decoder: one
    /// `decode_u64` call per value. The reference the batch path must match.
    fn decode_u64_slice_scalar(src: &[u8], n_rows: usize) -> Result<Vec<u64>, Error> {
        if n_rows > src.len() {
            return Err(Error::AllocationGuard {
                declared: n_rows,
                remaining: src.len(),
            });
        }
        let mut out = Vec::with_capacity(n_rows);
        let mut pos = 0;
        for _ in 0..n_rows {
            let (v, consumed) = decode_u64(&src[pos..])?;
            out.push(v);
            pos += consumed;
        }
        Ok(out)
    }

    /// `n` scalar decodes from the start of `src`: the values decoded before
    /// any error, and the bytes used or the error.
    fn decode_each_scalar(src: &[u8], n: usize) -> (Vec<u64>, Result<usize, Error>) {
        let mut values = Vec::new();
        let mut pos = 0;
        for _ in 0..n {
            match decode_u64(&src[pos..]) {
                Ok((v, used)) => {
                    values.push(v);
                    pos += used;
                }
                Err(e) => return (values, Err(e)),
            }
        }
        (values, Ok(pos))
    }

    fn check_batch_against_scalar(src: &[u8], n: usize) {
        assert_eq!(
            format!("{:?}", decode_u64_slice(src, n)),
            format!("{:?}", decode_u64_slice_scalar(src, n)),
            "decode_u64_slice, n = {n}, src = {src:02x?}"
        );
        let mut values = Vec::new();
        let result = decode_each(src, n, |v| values.push(v));
        let (want_values, want_result) = decode_each_scalar(src, n);
        assert_eq!(values, want_values, "n = {n}, src = {src:02x?}");
        assert_eq!(
            format!("{result:?}"),
            format!("{want_result:?}"),
            "n = {n}, src = {src:02x?}"
        );
    }

    #[test]
    fn batch_matches_scalar_for_every_length_and_position() {
        // A varint of every length from 1 to 10 bytes, plus the two
        // malformed shapes, placed after 0..10 one-byte values and followed
        // by 0..10 more bytes, so it is decoded both by the 8-byte fast
        // path and by the slow path near the end of the input.
        let mut shapes: Vec<Vec<u8>> = (0..10)
            .map(|len| {
                let mut b = vec![0xABu8; len];
                b.push(0x55);
                b
            })
            .collect();
        // 10 bytes whose last byte has bits that do not fit in 64 bits.
        shapes.push([vec![0xFFu8; 9], vec![0x7F]].concat());
        // 11 bytes: overflow.
        shapes.push([vec![0x80u8; 10], vec![0x01]].concat());
        // Ends while still continuing: truncated.
        shapes.push(vec![0x80u8; 5]);
        for shape in &shapes {
            for before in 0..10 {
                for after in 0..10 {
                    let mut src = vec![0x05u8; before];
                    src.extend_from_slice(shape);
                    src.extend(std::iter::repeat_n(0x7Fu8, after));
                    for n in 0..=before + 1 + after {
                        check_batch_against_scalar(&src, n);
                    }
                }
            }
        }
    }

    #[test]
    fn ten_byte_varint_drops_bits_past_64_like_decode_u64() {
        // Followed by 8 more bytes, so the fast path loads a word here and
        // must hand this varint to decode_u64.
        let mut src = [vec![0xFFu8; 9], vec![0x7F]].concat();
        src.extend_from_slice(&[0; 8]);
        let (want, used) = decode_u64(&src).unwrap();
        assert_eq!((want, used), (u64::MAX, 10));
        let mut got = Vec::new();
        assert_eq!(decode_each(&src, 1, |v| got.push(v)).unwrap(), 10);
        assert_eq!(got, vec![want]);
    }
}
