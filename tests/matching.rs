use replay::{BookError, Level, LimitOrder, OrderBook, Price, Quantity, Side, Trade};

fn order(id: u64, side: Side, price: i64, quantity: u64) -> LimitOrder {
    LimitOrder {
        id,
        side,
        price: Price::new(price).unwrap(),
        quantity: Quantity::new(quantity).unwrap(),
    }
}

#[test]
fn rejected_orders_do_not_reserve_ids_or_change_the_book() {
    let mut book = OrderBook::new();
    // Non-positive prices and zero quantities fail at construction,
    // before an ID is involved.
    assert_eq!(Price::new(-1), Err(BookError::NonPositivePrice));
    assert_eq!(Price::new(0), Err(BookError::NonPositivePrice));
    assert_eq!(Quantity::new(0), Err(BookError::ZeroQuantity));
    book.submit(order(1, Side::Buy, 100, 1)).unwrap();
    book.submit(order(2, Side::Sell, 100, 1)).unwrap();
    assert_eq!(
        book.submit(order(2, Side::Buy, 99, 1)),
        Err(BookError::DuplicateOrderId(2))
    );
    assert_eq!(book.cancel(1), Err(BookError::UnknownOrderId(1)));
    assert_eq!(book.resting_order_count(), 0);
}

#[test]
fn aggregates_large_quantities_without_overflow() {
    let mut book = OrderBook::new();
    book.submit(order(1, Side::Buy, 100, u64::MAX)).unwrap();
    book.submit(order(2, Side::Buy, 100, u64::MAX)).unwrap();
    assert_eq!(book.best_bid().unwrap().quantity, u128::from(u64::MAX) * 2);
}

// Independent reference: a flat arrival-ordered list, with a linear best-price
// scan rather than the engine's maps and per-level queues.
struct Resting {
    order: LimitOrder,
    remaining: u64,
}

#[derive(Default)]
struct Reference(Vec<Resting>);

impl Reference {
    fn submit(&mut self, incoming: LimitOrder) -> Vec<Trade> {
        let mut remaining = incoming.quantity.get();
        let mut trades = Vec::new();
        while remaining > 0 {
            let candidate = self
                .0
                .iter()
                .enumerate()
                .filter(|(_, maker)| {
                    maker.order.side != incoming.side
                        && match incoming.side {
                            Side::Buy => maker.order.price <= incoming.price,
                            Side::Sell => maker.order.price >= incoming.price,
                        }
                })
                .min_by_key(|(index, maker)| {
                    (
                        match incoming.side {
                            Side::Buy => i128::from(maker.order.price.get()),
                            Side::Sell => -i128::from(maker.order.price.get()),
                        },
                        *index,
                    )
                })
                .map(|(index, _)| index);
            let Some(index) = candidate else { break };
            let maker = &mut self.0[index];
            let quantity = maker.remaining.min(remaining);
            trades.push(Trade {
                maker_id: maker.order.id,
                taker_id: incoming.id,
                price: maker.order.price,
                quantity: Quantity::new(quantity).unwrap(),
            });
            maker.remaining -= quantity;
            remaining -= quantity;
            if maker.remaining == 0 {
                self.0.remove(index);
            }
        }
        if remaining > 0 {
            self.0.push(Resting {
                order: incoming,
                remaining,
            });
        }
        trades
    }

    fn best(&self, side: Side) -> Option<Level> {
        let price = self
            .0
            .iter()
            .filter(|resting| resting.order.side == side)
            .map(|resting| resting.order.price)
            .reduce(|a, b| match side {
                Side::Buy => a.max(b),
                Side::Sell => a.min(b),
            })?;
        let orders: Vec<_> = self
            .0
            .iter()
            .filter(|resting| resting.order.side == side && resting.order.price == price)
            .collect();
        Some(Level {
            price,
            quantity: orders.iter().map(|o| u128::from(o.remaining)).sum(),
            order_count: orders.len(),
        })
    }
}

#[test]
fn seeded_sessions_match_a_reference_model() {
    for seed in 1..=16_u64 {
        let mut state = seed;
        let mut book = OrderBook::new();
        let mut reference = Reference::default();
        for id in 1..=2000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            if state % 5 == 0 && !reference.0.is_empty() {
                let index = (state >> 16) as usize % reference.0.len();
                let expected = reference.0.remove(index);
                let cancelled = book.cancel(expected.order.id).unwrap();
                assert_eq!(
                    (cancelled.side, cancelled.price, cancelled.quantity.get()),
                    (
                        expected.order.side,
                        expected.order.price,
                        expected.remaining
                    )
                );
            } else {
                let incoming = order(
                    id,
                    if state & 256 == 0 {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                    95 + ((state >> 32) % 11) as i64,
                    1 + ((state >> 40) % 20),
                );
                assert_eq!(
                    book.submit(incoming).unwrap(),
                    reference.submit(incoming),
                    "seed {seed}, step {id}"
                );
            }
            assert_eq!(book.best_bid(), reference.best(Side::Buy));
            assert_eq!(book.best_ask(), reference.best(Side::Sell));
            assert_eq!(book.resting_order_count(), reference.0.len());
            if let (Some(bid), Some(ask)) = (book.best_bid(), book.best_ask()) {
                assert!(bid.price < ask.price);
            }
        }
        // Drain every remaining order to verify deep quantities as well as top of book.
        for expected in reference.0 {
            let cancelled = book.cancel(expected.order.id).unwrap();
            assert_eq!(cancelled.quantity.get(), expected.remaining);
        }
        assert_eq!(book.resting_order_count(), 0);
    }
}

#[test]
fn observer_failure_stops_subsequent_commands_without_panicking() {
    struct FailingObserver;
    impl replay::observe::Observer for FailingObserver {
        fn log(
            &mut self,
            _: &replay::observe::TimedEvent,
        ) -> Result<(), Box<dyn std::error::Error>> {
            Err(std::io::Error::other("disk failure").into())
        }
    }
    let mut book = OrderBook::new_with_observer(FailingObserver);
    let expected = Err(BookError::ObserverFailure("disk failure".into()));
    assert_eq!(book.submit(order(1, Side::Buy, 100, 1)), expected);
    assert_eq!(book.submit(order(2, Side::Sell, 100, 1)), expected);
    assert!(matches!(book.cancel(1), Err(BookError::ObserverFailure(_))));
    assert_eq!(book.resting_order_count(), 0);
    assert!(book.finish().is_err());
}

fn temp_path(label: &str) -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "replay-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

#[test]
fn flush_drains_async_observer_mid_session_and_book_continues() {
    use replay::observe::BufferedFileObserver;
    use std::fs::{self, File};

    let path = temp_path("book-flush");
    let mut book =
        OrderBook::new_with_observer(BufferedFileObserver::new(File::create(&path).unwrap()));
    book.submit(order(1, Side::Sell, 100, 2)).unwrap();
    book.flush().unwrap();
    // Header plus one New record reached the file mid-session.
    assert_eq!(fs::metadata(&path).unwrap().len(), 6 + 54);

    let trades = book.submit(order(2, Side::Buy, 100, 1)).unwrap();
    assert_eq!(trades.len(), 1);
    book.flush().unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 6 + 54 + 54 + 61);

    book.cancel(1).unwrap();
    book.flush().unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 6 + 54 + 54 + 61 + 37);
    book.finish().unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 6 + 54 + 54 + 61 + 37);
    fs::remove_file(path).unwrap();
}

#[test]
fn flush_surfaces_async_write_error_mid_session() {
    use replay::observe::BufferedFileObserver;
    use std::fs::{self, File};

    let path = temp_path("book-flush-readonly");
    File::create(&path).unwrap();
    // Read-only handle: the queued event buffers in userspace, so the
    // failure only exists asynchronously until flush forces it out.
    let mut book =
        OrderBook::new_with_observer(BufferedFileObserver::new(File::open(&path).unwrap()));
    book.submit(order(1, Side::Sell, 100, 2)).unwrap();
    let expected = book.flush().unwrap_err();
    assert!(matches!(expected, BookError::ObserverFailure(_)));
    assert_eq!(
        book.submit(order(2, Side::Buy, 100, 1)),
        Err(expected.clone())
    );
    assert_eq!(book.flush(), Err(expected.clone()));
    assert_eq!(book.finish(), Err(expected));
    fs::remove_file(path).unwrap();
}
