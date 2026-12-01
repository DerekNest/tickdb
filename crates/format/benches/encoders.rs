use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use format::dz::Decimal64;
use format::{compress, dod, dz, rle, size_col};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const N: usize = 65_536; // target block size

fn bench_dod(c: &mut Criterion) {
    let ts: Vec<i64> = (0..N as i64)
        .map(|i| 1_700_000_000_000_000_000i64 + i * 100_000)
        .collect();

    let mut group = c.benchmark_group("dod");
    group.throughput(Throughput::Elements(N as u64));

    group.bench_function("encode", |b| {
        let mut buf = Vec::with_capacity(N * 10);
        b.iter(|| {
            buf.clear();
            dod::encode(black_box(&ts), &mut buf);
        });
    });

    let mut buf = Vec::new();
    dod::encode(&ts, &mut buf);
    group.bench_function("decode", |b| {
        b.iter(|| dod::decode(black_box(&buf), N).unwrap());
    });

    group.finish();
}

fn bench_dz(c: &mut Criterion) {
    let prices: Vec<Decimal64> = (0..N as i64)
        .map(|i| Decimal64 {
            mantissa: 5_000_000 + (i % 100),
            exponent: -2,
        })
        .collect();

    let mut group = c.benchmark_group("dz");
    group.throughput(Throughput::Elements(N as u64));

    group.bench_function("encode", |b| {
        let mut buf = Vec::with_capacity(N * 10);
        b.iter(|| {
            buf.clear();
            dz::encode(black_box(&prices), &mut buf);
        });
    });

    let mut buf = Vec::new();
    dz::encode(&prices, &mut buf);
    group.bench_function("decode", |b| {
        b.iter(|| dz::decode(black_box(&buf), N).unwrap());
    });

    group.finish();
}

fn bench_rle(c: &mut Criterion) {
    // Realistic: long buy runs with occasional sells.
    let sides: Vec<u8> = (0..N).map(|i| if i % 47 == 0 { 1 } else { 0 }).collect();

    let mut group = c.benchmark_group("rle");
    group.throughput(Throughput::Elements(N as u64));

    group.bench_function("encode", |b| {
        let mut buf = Vec::with_capacity(N);
        b.iter(|| {
            buf.clear();
            rle::encode(black_box(&sides), &mut buf);
        });
    });

    let mut buf = Vec::new();
    rle::encode(&sides, &mut buf);
    group.bench_function("decode", |b| {
        b.iter(|| rle::decode(black_box(&buf), N).unwrap());
    });

    group.finish();
}

fn bench_size_col(c: &mut Criterion) {
    let sizes: Vec<u64> = (0..N as u64).map(|i| 1 + (i % 1000)).collect();

    let mut group = c.benchmark_group("size_col");
    group.throughput(Throughput::Elements(N as u64));

    group.bench_function("encode", |b| {
        let mut buf = Vec::with_capacity(N * 3);
        b.iter(|| {
            buf.clear();
            size_col::encode(black_box(&sizes), &mut buf);
        });
    });

    let mut buf = Vec::new();
    size_col::encode(&sizes, &mut buf);
    group.bench_function("decode", |b| {
        b.iter(|| size_col::decode(black_box(&buf), N).unwrap());
    });

    group.finish();
}

/// One block's worth of synthetic trades, shaped like the benchmark data:
/// timestamps about 1 s apart with ±50 ms of jitter (in ns), price moving
/// -2..=2 ticks per trade, sizes uniform in 100_000..200_000_000, random
/// sides, and trade ids counting up from 1.
struct Columns {
    ts: Vec<i64>,
    prices: Vec<Decimal64>,
    sizes: Vec<u64>,
    sides: Vec<u8>,
    trade_ids: Vec<u64>,
}

fn synthetic_columns(n: usize) -> Columns {
    let mut rng = StdRng::seed_from_u64(42);
    let mut ts = Vec::with_capacity(n);
    let mut prices = Vec::with_capacity(n);
    let mut t = 1_705_276_800_000_000_000i64;
    let mut mantissa = 4_300_000i64;
    for _ in 0..n {
        t += 1_000_000_000 + rng.gen_range(-50_000_000..=50_000_000);
        mantissa += rng.gen_range(-2..=2);
        ts.push(t);
        prices.push(Decimal64 {
            mantissa,
            exponent: -2,
        });
    }
    Columns {
        ts,
        prices,
        sizes: (0..n)
            .map(|_| rng.gen_range(100_000..200_000_000))
            .collect(),
        sides: (0..n).map(|_| rng.gen_range(0..2)).collect(),
        trade_ids: (1..=n as u64).collect(),
    }
}

/// Encoded bytes of each column, as the segment writer produces them.
struct Encoded {
    ts: Vec<u8>,
    price: Vec<u8>,
    size: Vec<u8>,
    side: Vec<u8>,
    trade_id: Vec<u8>,
}

fn encode_columns(c: &Columns) -> Encoded {
    let mut e = Encoded {
        ts: Vec::new(),
        price: Vec::new(),
        size: Vec::new(),
        side: Vec::new(),
        trade_id: Vec::new(),
    };
    dod::encode(&c.ts, &mut e.ts);
    dz::encode(&c.prices, &mut e.price);
    size_col::encode(&c.sizes, &mut e.size);
    rle::encode(&c.sides, &mut e.side);
    size_col::encode(&c.trade_ids, &mut e.trade_id);
    e
}

/// Decoding each column of a realistic block, the way `RawBlock` does.
fn bench_columns(c: &mut Criterion) {
    let enc = encode_columns(&synthetic_columns(N));

    let mut group = c.benchmark_group("column");
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("ts", |b| {
        b.iter(|| dod::decode(black_box(&enc.ts), N).unwrap());
    });
    group.bench_function("price_mantissa", |b| {
        b.iter(|| {
            let prices = dz::decode(black_box(&enc.price), N).unwrap();
            prices.iter().map(|p| p.mantissa).collect::<Vec<i64>>()
        });
    });
    group.bench_function("size", |b| {
        b.iter(|| size_col::decode(black_box(&enc.size), N).unwrap());
    });
    group.bench_function("trade_id", |b| {
        b.iter(|| size_col::decode(black_box(&enc.trade_id), N).unwrap());
    });
    group.finish();
}

/// Decompressing one realistic zstd-compressed block body.
fn bench_block(c: &mut Criterion) {
    let enc = encode_columns(&synthetic_columns(N));

    // Same layout as `SegmentWriter::write_block`: each column as
    // [len: u32 LE][bytes], in the order ts, price, size, side, trade_id.
    let mut body = Vec::new();
    for col in [&enc.ts, &enc.price, &enc.size, &enc.side, &enc.trade_id] {
        body.extend_from_slice(&(col.len() as u32).to_le_bytes());
        body.extend_from_slice(col);
    }
    let mut compressed = Vec::new();
    compress::compress(&body, compress::COMPRESS_ZSTD3, &mut compressed).unwrap();

    let mut group = c.benchmark_group("block");
    group.throughput(Throughput::Bytes(body.len() as u64));
    // The bound the segment reader passes for a full block (see
    // `segment::max_body_len`): 42 bytes per row plus 20.
    let max_len = 42 * N + 20;
    group.bench_function("decompress", |b| {
        b.iter(|| {
            compress::decompress(black_box(&compressed), compress::COMPRESS_ZSTD3, max_len).unwrap()
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_dod,
    bench_dz,
    bench_rle,
    bench_size_col,
    bench_columns,
    bench_block
);
criterion_main!(benches);
