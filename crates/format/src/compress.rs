/// Outer block compression: zstd-3 (cold default) and a passthrough (no compression).
///
/// lz4 is in the allowed-deps list and will be added once the build environment
/// supports lz4_flex ≥ 0.11.  For now, the flag byte space is reserved so
/// the file format is forward-compatible.
///
/// # Block header compression flags (low 2 bits of `encoding_flags`)
///
/// ```text
/// 0b00  →  NONE  (raw domain-encoded bytes)
/// 0b01  →  LZ4   (reserved; decoder returns Error::UnknownCompression until implemented)
/// 0b10  →  ZSTD3 (zstd compression level 3)
/// ```
use crate::Error;

pub const COMPRESS_NONE: u8 = 0x00;
pub const COMPRESS_LZ4: u8 = 0x01;
pub const COMPRESS_ZSTD3: u8 = 0x02;

/// Compresses `data` with the requested method, appending to `out`.
/// Returns the flag byte that identifies the method actually used.
pub fn compress(data: &[u8], method: u8, out: &mut Vec<u8>) -> Result<u8, Error> {
    match method {
        COMPRESS_NONE => {
            out.extend_from_slice(data);
            Ok(COMPRESS_NONE)
        }
        COMPRESS_LZ4 => {
            // lz4_flex not yet available in this build environment; fall through to zstd.
            compress_zstd(data, out)?;
            Ok(COMPRESS_ZSTD3)
        }
        COMPRESS_ZSTD3 => {
            compress_zstd(data, out)?;
            Ok(COMPRESS_ZSTD3)
        }
        other => Err(Error::UnknownCompression(other)),
    }
}

/// Decompresses `data` according to `flag` and returns the decompressed bytes.
///
/// `max_len` is the largest output the caller can legitimately expect. For
/// zstd it is also exactly how much memory is reserved: the whole frame is
/// decompressed in one call straight into a buffer of that capacity, so
/// there is no growing buffer and no second copy. A frame that would
/// produce more than `max_len` bytes (only possible if the data is corrupt
/// or hostile) is an `Error::Zstd`, and nothing beyond `max_len` is ever
/// allocated.
///
/// We cannot size the buffer from the frame itself: blocks are written with
/// zstd's streaming encoder, which does not record the decompressed size in
/// the frame header. The caller derives `max_len` from the block's row count
/// instead (see `segment::max_body_len`).
///
/// `COMPRESS_NONE` returns a copy of `data`; it is already in memory, so
/// `max_len` is not needed to bound anything there.
pub fn decompress(data: &[u8], flag: u8, max_len: usize) -> Result<Vec<u8>, Error> {
    match flag {
        COMPRESS_NONE => Ok(data.to_vec()),
        COMPRESS_LZ4 => Err(Error::UnknownCompression(COMPRESS_LZ4)),
        // Empty input is zero frames, which the one-shot decoder accepts as
        // an empty result. The streaming decoder used before called it an
        // incomplete frame, and so do we: a stored block is never empty.
        COMPRESS_ZSTD3 if data.is_empty() => Err(Error::Zstd("incomplete frame".to_string())),
        COMPRESS_ZSTD3 => {
            zstd::bulk::decompress(data, max_len).map_err(|e| Error::Zstd(e.to_string()))
        }
        other => Err(Error::UnknownCompression(other)),
    }
}

fn compress_zstd(data: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
    let encoded = zstd::encode_all(data, 3).map_err(|e| Error::Zstd(e.to_string()))?;
    out.extend_from_slice(&encoded);
    Ok(())
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn zstd_frame(data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        assert_eq!(
            compress(data, COMPRESS_ZSTD3, &mut out).unwrap(),
            COMPRESS_ZSTD3
        );
        out
    }

    fn sample() -> Vec<u8> {
        (0..100_000u32)
            .flat_map(|i| (i % 251).to_le_bytes())
            .collect()
    }

    #[test]
    fn frames_carry_no_content_size() {
        // Why the reader needs its own bound: the streaming encoder leaves
        // the content size out of the frame header (descriptor byte 4,
        // bits 7-6 and the single-segment bit 5 all zero).
        let frame = zstd_frame(&sample());
        assert_eq!(&frame[..4], &[0x28, 0xB5, 0x2F, 0xFD]);
        assert_eq!(frame[4] & 0b1110_0000, 0);
    }

    #[test]
    fn zstd_matches_streaming_decoder() {
        let data = sample();
        let frame = zstd_frame(&data);
        let streamed = zstd::decode_all(&frame[..]).unwrap();
        assert_eq!(streamed, data);
        assert_eq!(
            decompress(&frame, COMPRESS_ZSTD3, data.len()).unwrap(),
            data
        );
        assert_eq!(
            decompress(&frame, COMPRESS_ZSTD3, data.len() * 3).unwrap(),
            data
        );
    }

    #[test]
    fn zstd_output_larger_than_max_len_is_an_error() {
        let data = sample();
        let frame = zstd_frame(&data);
        assert!(matches!(
            decompress(&frame, COMPRESS_ZSTD3, data.len() - 1),
            Err(Error::Zstd(_))
        ));
        // A frame of zeros compresses about 10,000 to 1; the reader still
        // reserves no more than it was told to and reports an error.
        let bomb = zstd_frame(&vec![0u8; 10_000_000]);
        assert!(bomb.len() < 10_000);
        assert!(matches!(
            decompress(&bomb, COMPRESS_ZSTD3, 1_000_000),
            Err(Error::Zstd(_))
        ));
    }

    #[test]
    fn zstd_corrupt_input_is_an_error() {
        let data = sample();
        let frame = zstd_frame(&data);
        for cut in [0, 1, 3, 4, 10, frame.len() / 2, frame.len() - 1] {
            assert!(zstd::decode_all(&frame[..cut]).is_err(), "cut at {cut}");
            assert!(
                matches!(
                    decompress(&frame[..cut], COMPRESS_ZSTD3, data.len()),
                    Err(Error::Zstd(_))
                ),
                "cut at {cut}"
            );
        }
        assert!(matches!(
            decompress(b"not a zstd frame", COMPRESS_ZSTD3, 1 << 20),
            Err(Error::Zstd(_))
        ));
    }

    #[test]
    fn none_and_unknown_flags() {
        assert_eq!(decompress(b"abc", COMPRESS_NONE, 0).unwrap(), b"abc");
        assert!(matches!(
            decompress(b"abc", COMPRESS_LZ4, 10),
            Err(Error::UnknownCompression(COMPRESS_LZ4))
        ));
        assert!(matches!(
            decompress(b"abc", 0x03, 10),
            Err(Error::UnknownCompression(0x03))
        ));
    }

    use proptest::prelude::*;

    /// The one-shot decoder must give the old streaming decoder's answer,
    /// except that output over `max_len` is refused. Errors are always
    /// `Error::Zstd`, and nothing over `max_len` is ever returned.
    ///
    /// One known difference: see `huge_window_header_is_not_refused`.
    fn check_against_streaming(data: &[u8], max_len: usize) -> Result<(), TestCaseError> {
        let new = decompress(data, COMPRESS_ZSTD3, max_len);
        match zstd::decode_all(data) {
            Ok(old) if old.len() <= max_len => prop_assert_eq!(new.unwrap(), old),
            Err(e) if e.to_string().contains("too much memory") => {
                if let Ok(out) = new {
                    prop_assert!(out.len() <= max_len);
                }
            }
            _ => prop_assert!(matches!(new, Err(Error::Zstd(_)))),
        }
        Ok(())
    }

    #[test]
    fn huge_window_header_is_not_refused() {
        // Byte 5 of our frames is the window descriptor. 0x58 ^ 0xF0 = 0xA8
        // asks for a 2^31-byte window. The streaming decoder refused that
        // ("Frame requires too much memory for decoding") because it would
        // have had to allocate the window. The one-shot decoder writes
        // straight into our buffer and needs no window, so it decodes the
        // frame correctly. Our writer never asks for such a window (level 3
        // uses at most 2^21), a block with a flipped byte fails its CRC
        // first, and the output is still capped at `max_len`.
        let data = sample();
        let mut frame = zstd_frame(&data);
        assert_eq!(frame[5], 0x58);
        frame[5] ^= 0xF0;
        assert!(zstd::decode_all(&frame[..]).is_err());
        assert_eq!(
            decompress(&frame, COMPRESS_ZSTD3, data.len()).unwrap(),
            data
        );
        assert!(matches!(
            decompress(&frame, COMPRESS_ZSTD3, data.len() - 1),
            Err(Error::Zstd(_))
        ));
    }

    proptest! {
        #[test]
        fn prop_zstd_garbage_agrees_with_streaming(data: Vec<u8>, max_len in 0usize..100_000) {
            check_against_streaming(&data, max_len)?;
        }

        #[test]
        fn prop_zstd_damaged_frame_agrees_with_streaming(
            at in any::<prop::sample::Index>(),
            xor in 1u8..=255,
            cut in any::<prop::sample::Index>(),
        ) {
            let data = sample();
            let mut frame = zstd_frame(&data);
            let i = at.index(frame.len());
            frame[i] ^= xor;
            // Also try the damaged frame cut short, or with garbage after it.
            let end = cut.index(frame.len() + 1);
            check_against_streaming(&frame, data.len())?;
            check_against_streaming(&frame[..end], data.len())?;
            frame.extend_from_slice(&[0xAB; 7]);
            check_against_streaming(&frame, data.len())?;
        }

        #[test]
        fn prop_zstd_agrees_with_streaming(data: Vec<u8>, slack in 0usize..64) {
            let frame = zstd_frame(&data);
            let out = decompress(&frame, COMPRESS_ZSTD3, data.len() + slack).unwrap();
            prop_assert_eq!(out, data);
        }
    }
}
