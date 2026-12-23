#![no_main]
use format::delta;
use libfuzzer_sys::fuzz_target;

// Fuzz the integer column decoders of format version 2.
//
// They must never panic or OOM regardless of input: the allocation guard
// (n_rows vs remaining bytes) prevents OOM, and a corrupt unit or delta only
// gives wrong numbers, never an overflow panic.
fuzz_target!(|data: &[u8]| {
    if data.len() < 2 {
        return;
    }
    // Use the first two bytes as a u16 row count. Cap at 4096 so the
    // fuzzer exercises the guard without timing out on enormous row counts.
    let n_rows = u16::from_le_bytes([data[0], data[1]]) as usize % 4096;
    let src = &data[2..];
    let _ = delta::decode_deltas(src, n_rows, |v| v);
    let _ = delta::decode_plain(src, n_rows);
});
