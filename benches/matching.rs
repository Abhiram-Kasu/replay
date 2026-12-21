use std::{hint::black_box, num::NonZero};

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use replay::{LimitOrder, OrderBook, Side};

const ORDERS: u64 = 10_000;

fn resting_book(side: Side) -> OrderBook {
    let mut book = OrderBook::new();
    for id in 1..=ORDERS {
        book.submit(LimitOrder {
            id,
            side,
            price: NonZero::new(100 + (id % 100) as i64).unwrap(),
            quantity: 1,
        })
        .unwrap();
    }
    book
}

fn matching_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("matching");
    group.throughput(Throughput::Elements(ORDERS));
    group.bench_function("rest_10000_orders_100_levels", |b| {
        b.iter(|| black_box(resting_book(Side::Buy)));
    });
    group.bench_function("cancel_10000_orders_100_levels", |b| {
        b.iter_batched(
            || resting_book(Side::Buy),
            |mut book| {
                for id in 1..=ORDERS {
                    black_box(book.cancel(id).unwrap());
                }
                book
            },
            BatchSize::SmallInput,
        );
    });
    for (name, maker_side, taker_side, price) in [
        ("sweep_10000_asks_100_levels", Side::Sell, Side::Buy, 199),
        ("sweep_10000_bids_100_levels", Side::Buy, Side::Sell, 100),
    ] {
        group.bench_function(name, |b| {
            b.iter_batched(
                || resting_book(maker_side),
                |mut book| {
                    black_box(
                        book.submit(LimitOrder {
                            id: ORDERS + 1,
                            side: taker_side,
                            price: NonZero::new(price).unwrap(),
                            quantity: ORDERS,
                        })
                        .unwrap(),
                    )
                },
                BatchSize::SmallInput,
            );
        });
    }
    group.bench_function("sweep_10000_asks_100_levels_submit_into", |b| {
        let mut trades = Vec::new();
        b.iter_batched(
            || resting_book(Side::Sell),
            |mut book| {
                trades.clear();
                book.submit_into(
                    LimitOrder {
                        id: ORDERS + 1,
                        side: Side::Buy,
                        price: NonZero::new(199).unwrap(),
                        quantity: ORDERS,
                    },
                    &mut trades,
                )
                .unwrap();
                black_box(&trades);
                book
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

criterion_group!(benches, matching_benchmarks);
criterion_main!(benches);
