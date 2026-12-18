//! Codec-level decode benchmarks: the path `MultiplexedConnection` actually
//! uses — one `ValueCodec` reused across replies over one reused `BytesMut` —
//! as opposed to `bench_decode`, which calls `parse_redis_value` and builds a
//! fresh parser per call.
//!
//! Two things are reported per payload:
//!
//! - heap allocations for one decode with a fresh codec and buffer, and
//!   allocations per 100 cycles with both reused (the connection shape), with
//!   the decoded values dropped at once, the last one kept until the next one
//!   is decoded, or all of a cycle's values kept until the cycle ends (as a
//!   pipeline's are);
//! - wall-clock time through the reused codec, split into single-reply and
//!   pipelined groups, and pipelines with their values kept.

use std::hint::black_box;

use bytes::BytesMut;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use redis::{Value, ValueCodec};
use tokio_util::codec::Decoder;

mod common;

use common::{array_header, bulk, simple};

#[global_allocator]
static GLOBAL: common::CountingAllocator = common::CountingAllocator;

/// An array nested `depth` deep: `*1\r\n` x `depth` around a single integer.
fn nested(depth: usize) -> Vec<u8> {
    let mut v = Vec::new();
    for _ in 0..depth {
        array_header(&mut v, 1);
    }
    v.extend_from_slice(b":1\r\n");
    v
}

/// A flat array of `count` bulk strings of `leaf` bytes each.
fn leaf_array(count: usize, leaf: usize) -> Vec<u8> {
    let mut v = Vec::new();
    array_header(&mut v, count);
    let data = vec![b'x'; leaf];
    for _ in 0..count {
        bulk(&mut v, &data);
    }
    v
}

/// Single-reply payloads: one `decode` per cycle.
fn singles() -> Vec<(&'static str, Vec<u8>, usize)> {
    let mut out: Vec<(&'static str, Vec<u8>, usize)> = Vec::new();

    out.push(("ok", b"+OK\r\n".to_vec(), 1));
    out.push(("int", b":1\r\n".to_vec(), 1));

    let mut get_20b = Vec::new();
    bulk(&mut get_20b, &[b'a'; 20]);
    out.push(("get_20b", get_20b, 1));

    out.push((
        "array_3_ints",
        b"*3\r\n:100\r\n:101\r\n:102\r\n".to_vec(),
        1,
    ));

    for depth in [1usize, 3, 10, 50, 90] {
        out.push((
            Box::leak(format!("nest_{depth}").into_boxed_str()),
            nested(depth),
            1,
        ));
    }

    // Same payload as bench_decode's array_5000_small_bulks.
    let mut array_5000 = Vec::new();
    array_header(&mut array_5000, 5000);
    for i in 0..5000 {
        bulk(&mut array_5000, format!("value:{i:08}").as_bytes());
    }
    out.push(("array_5000_small_bulks", array_5000, 1));

    for leaf in [8usize, 128, 512, 1024, 2048] {
        out.push((
            Box::leak(format!("array_500_leaf_{leaf}").into_boxed_str()),
            leaf_array(500, leaf),
            1,
        ));
    }

    let mut get_16k = Vec::new();
    bulk(&mut get_16k, &[b'a'; 16 * 1024]);
    out.push(("get_16k", get_16k, 1));

    let mut bulk_1mb = Vec::new();
    bulk(&mut bulk_1mb, &vec![b'x'; 1024 * 1024]);
    out.push(("bulk_1mb", bulk_1mb, 1));

    out
}

/// Pipelined payloads: many replies appended per cycle, decoded one per call
/// on the same codec/buffer — the shape of a pipelined connection.
fn pipelines() -> Vec<(&'static str, Vec<u8>, usize)> {
    let mut out: Vec<(&'static str, Vec<u8>, usize)> = Vec::new();

    let mut pipe_1000_ok = Vec::new();
    for _ in 0..1000 {
        simple(&mut pipe_1000_ok, "OK");
    }
    out.push(("pipe_1000_ok", pipe_1000_ok, 1000));

    let mut pipe_1000_get20 = Vec::new();
    for _ in 0..1000 {
        bulk(&mut pipe_1000_get20, &[b'a'; 20]);
    }
    out.push(("pipe_1000_get20", pipe_1000_get20, 1000));

    for (count, leaf) in [
        (500usize, 8usize),
        (500, 128),
        (500, 512),
        (500, 1024),
        (500, 2048),
        (100, 4096),
        (20, 16 * 1024),
    ] {
        // A flat run of bulk replies (no array header): the true pipelined
        // shape, one decode per reply.
        let mut v = Vec::new();
        let data = vec![b'x'; leaf];
        for _ in 0..count {
            bulk(&mut v, &data);
        }
        out.push((
            Box::leak(format!("pipe_{count}_leaf_{leaf}").into_boxed_str()),
            v,
            count,
        ));
    }

    out
}

/// Which decoded values a cycle keeps alive.
#[derive(Clone, Copy)]
enum Keep {
    /// None: each value is dropped once decoded.
    Nothing,
    /// The last value, until the next one is decoded.
    Last,
    /// All of a cycle's values, until the cycle ends.
    All,
}

/// One fill-and-drain cycle through a reused codec and buffer, mirroring a
/// connection: keep spare capacity, append the payload, decode exactly the
/// number of replies it contains (a connection only decodes while it has
/// bytes). `kept` holds the values `keep` keeps.
fn cycle(
    codec: &mut ValueCodec,
    buf: &mut BytesMut,
    payload: &[u8],
    replies: usize,
    keep: Keep,
    kept: &mut Vec<Value>,
) {
    buf.reserve(payload.len());
    buf.extend_from_slice(payload);
    for _ in 0..replies {
        let value = codec
            .decode(buf)
            .expect("valid reply")
            .expect("complete reply");
        match keep {
            Keep::Nothing => drop(black_box(value)),
            Keep::Last => {
                kept.clear();
                kept.push(value);
            }
            Keep::All => kept.push(value),
        }
    }
    debug_assert!(buf.is_empty(), "the drain loop must consume every reply");
    if let Keep::All = keep {
        black_box(&kept);
        kept.clear();
    }
}

/// Allocations and bytes allocated over 100 cycles through a reused codec and
/// buffer, after two cycles to warm up.
fn steady_allocations(bytes: &[u8], replies: usize, keep: Keep) -> (usize, usize) {
    let mut codec = ValueCodec::default();
    let mut buf = BytesMut::with_capacity(bytes.len() * 4 + 64 * 1024);
    let mut kept = Vec::with_capacity(replies);
    cycle(&mut codec, &mut buf, bytes, replies, keep, &mut kept);
    cycle(&mut codec, &mut buf, bytes, replies, keep, &mut kept);
    let before = common::alloc_snapshot();
    for _ in 0..100 {
        cycle(&mut codec, &mut buf, bytes, replies, keep, &mut kept);
    }
    before.since()
}

fn report_allocations(payloads: &[(&'static str, Vec<u8>, usize)]) {
    println!("\n=== codec allocations (lower is better) ===");
    println!(
        "{:<26} {:>12} {:>12} {:>16} {:>16} {:>16} {:>16} {:>16} {:>16}",
        "payload",
        "fresh_allocs",
        "fresh_bytes",
        "drop_allocs/100",
        "drop_bytes/100",
        "last_allocs/100",
        "last_bytes/100",
        "all_allocs/100",
        "all_bytes/100",
    );
    for (name, bytes, replies) in payloads {
        // Fresh: a new codec and buffer per decode (bench_decode's shape).
        let warm = {
            let mut codec = ValueCodec::default();
            let mut buf = BytesMut::from(&bytes[..]);
            codec.decode(&mut buf).unwrap()
        };
        drop(warm);
        let before = common::alloc_snapshot();
        {
            let mut codec = ValueCodec::default();
            let mut buf = BytesMut::from(&bytes[..]);
            let value = codec.decode(&mut buf).unwrap();
            black_box(&value);
            drop(value);
        }
        let (fresh_count, fresh_bytes) = before.since();

        // Steady: the same codec and buffer across cycles.
        let (drop_count, drop_bytes) = steady_allocations(bytes, *replies, Keep::Nothing);
        let (last_count, last_bytes) = steady_allocations(bytes, *replies, Keep::Last);
        let (all_count, all_bytes) = steady_allocations(bytes, *replies, Keep::All);

        println!(
            "{name:<26} {fresh_count:>12} {fresh_bytes:>12} {drop_count:>16} {drop_bytes:>16} \
             {last_count:>16} {last_bytes:>16} {all_count:>16} {all_bytes:>16}"
        );
    }
    println!();
}

fn bench_group(
    c: &mut Criterion,
    group: &str,
    payloads: &[(&'static str, Vec<u8>, usize)],
    keep: Keep,
) {
    let mut group = c.benchmark_group(group);
    for (name, bytes, replies) in payloads {
        group.throughput(Throughput::Bytes(bytes.len() as u64));
        group.bench_function(*name, |b| {
            let mut codec = ValueCodec::default();
            let mut buf = BytesMut::with_capacity(bytes.len() * 4 + 64 * 1024);
            let mut kept = Vec::with_capacity(*replies);
            b.iter(|| cycle(&mut codec, &mut buf, bytes, *replies, keep, &mut kept));
        });
    }
    group.finish();
}

fn bench_codec(c: &mut Criterion) {
    let mut payloads = singles();
    payloads.extend(pipelines());
    report_allocations(&payloads);
    bench_group(c, "codec_single", &singles(), Keep::Nothing);
    bench_group(c, "codec_pipeline", &pipelines(), Keep::Nothing);
    bench_group(c, "codec_pipeline_kept", &pipelines(), Keep::All);
}

criterion_group!(benches, bench_codec);
criterion_main!(benches);
