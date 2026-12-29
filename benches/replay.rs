use std::{
    fs::{self, File},
    hint::black_box,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use replay::{
    LimitOrder, OrderBook, Price, Quantity, Side, observe::BufferedFileObserver,
    replay::replay as replay_log,
};

// Both workloads log 30,000 records, so throughput is records/sec for each.
const RECORDS: u64 = 30_000;
const PAIRS: u64 = 10_000;
const RESTING: u64 = 15_000;
static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

fn order(id: u64, side: Side, price: i64) -> LimitOrder {
    LimitOrder {
        id,
        side,
        price: Price::new(price).unwrap(),
        quantity: Quantity::new(1).unwrap(),
    }
}

// Log generation is setup, outside the timed region; only the bytes replay.
fn log_bytes(build: impl FnOnce(&mut OrderBook)) -> Vec<u8> {
    let id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let path: PathBuf = std::env::temp_dir().join(format!(
        "replay-replay-bench-{}-{id}.log",
        std::process::id()
    ));
    let mut book =
        OrderBook::new_with_observer(BufferedFileObserver::new(File::create(&path).unwrap()));
    build(&mut book);
    book.finish().unwrap();
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(path).unwrap();
    bytes
}

fn crossing_pairs_log() -> Vec<u8> {
    log_bytes(|book| {
        for pair in 0..PAIRS {
            book.submit(order(pair * 2 + 1, Side::Sell, 100)).unwrap();
            book.submit(order(pair * 2 + 2, Side::Buy, 100)).unwrap();
        }
    })
}

fn rest_cancel_log() -> Vec<u8> {
    log_bytes(|book| {
        for id in 1..=RESTING {
            book.submit(order(id, Side::Buy, 100 + (id % 100) as i64))
                .unwrap();
        }
        for id in 1..=RESTING {
            book.cancel(id).unwrap();
        }
    })
}

fn replay_benchmarks(c: &mut Criterion) {
    let crossing = crossing_pairs_log();
    let rest_cancel = rest_cancel_log();
    // Fail setup, not the timings, if a workload stops logging 30,000 records.
    assert_eq!(replay_log(&crossing).unwrap().records, RECORDS as usize);
    assert_eq!(
        replay_log(&crossing).unwrap().trades_verified,
        PAIRS as usize
    );
    assert_eq!(replay_log(&rest_cancel).unwrap().records, RECORDS as usize);

    let mut group = c.benchmark_group("replay");
    group.throughput(Throughput::Elements(RECORDS));
    group.bench_function("crossing_pairs_30000_records", |b| {
        b.iter(|| black_box(replay_log(black_box(&crossing)).unwrap()));
    });
    group.bench_function("rest_cancel_30000_records", |b| {
        b.iter(|| black_box(replay_log(black_box(&rest_cancel)).unwrap()));
    });
    group.finish();
}

criterion_group!(benches, replay_benchmarks);
criterion_main!(benches);
