use std::{
    fs::{self, File, OpenOptions},
    hint::black_box,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use replay::{
    LimitOrder, OrderBook, Price, Quantity, Side,
    observe::{BufferedFileObserver, MemoryMappedFileObserver, Observer},
};

const TRADE_COUNT: u64 = 10_000;
const MMAP_INITIAL_SIZE: usize = 1024 * 1024;
static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

fn submit_crossing_orders(book: &mut OrderBook) {
    let price = Price::new(100).unwrap();

    for trade_number in 0..TRADE_COUNT {
        let sell_id = trade_number * 2 + 1;
        let buy_id = sell_id + 1;
        book.submit(LimitOrder {
            id: sell_id,
            side: Side::Sell,
            price,
            quantity: Quantity::new(1).unwrap(),
        })
        .unwrap();

        let trades = book
            .submit(LimitOrder {
                id: buy_id,
                side: Side::Buy,
                price,
                quantity: Quantity::new(1).unwrap(),
            })
            .unwrap();
        assert_eq!(trades.len(), 1);
        black_box(trades);
    }
}

fn run_with_observer(observer: impl Observer + 'static) {
    let mut book = OrderBook::new_with_observer(observer);
    submit_crossing_orders(&mut book);
    book.finish().unwrap();
}

fn benchmark_file_path(observer_name: &str) -> PathBuf {
    let id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "replay-{observer_name}-bench-{}-{id}.log",
        std::process::id()
    ))
}

// Each iteration owns a distinct file. Criterion can prepare multiple inputs
// before timing them, so reusing a path could truncate a live mmap or log.
struct TemporaryLog(PathBuf);

impl Drop for TemporaryLog {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn temporary_log(name: &str) -> (File, TemporaryLog) {
    let path = benchmark_file_path(name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    (file, TemporaryLog(path))
}

fn observer_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("observers");
    group.throughput(Throughput::Elements(TRADE_COUNT));

    group.bench_function(BenchmarkId::new("no_observer", TRADE_COUNT), |b| {
        b.iter(|| {
            let mut book = OrderBook::new();
            submit_crossing_orders(&mut book);
            black_box(book);
        });
    });

    group.bench_function(BenchmarkId::new("buffered_file", TRADE_COUNT), |b| {
        b.iter_batched(
            || temporary_log("buffered"),
            |(file, log)| {
                run_with_observer(BufferedFileObserver::new(file));
                log
            },
            BatchSize::PerIteration,
        );
    });

    group.bench_function(BenchmarkId::new("memory_mapped_file", TRADE_COUNT), |b| {
        b.iter_batched(
            || temporary_log("mmap"),
            |(file, log)| {
                run_with_observer(MemoryMappedFileObserver::new(file, MMAP_INITIAL_SIZE).unwrap());
                log
            },
            BatchSize::PerIteration,
        );
    });

    group.finish();
}

criterion_group!(benches, observer_benchmarks);
criterion_main!(benches);
