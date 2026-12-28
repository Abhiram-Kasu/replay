use std::{
    fs::{self, File},
    path::PathBuf,
};

use replay::{
    Level, LimitOrder, OrderBook, Price, Quantity, Side, StopLimitOrder,
    observe::{BufferedFileObserver, Event, log_header, record_checksum},
    replay::{Record, ReplayError, decode, replay as replay_log, verify},
};

fn temp_path(label: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "replay-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ))
}

fn order(id: u64, side: Side, price: i64, quantity: u64) -> LimitOrder {
    LimitOrder {
        id,
        side,
        price: Price::new(price).unwrap(),
        quantity: Quantity::new(quantity).unwrap(),
    }
}

fn run_script(book: &mut OrderBook) {
    book.submit(order(1, Side::Sell, 100, 5)).unwrap();
    book.submit(order(2, Side::Sell, 100, 3)).unwrap();
    assert_eq!(book.submit(order(3, Side::Buy, 100, 6)).unwrap().len(), 2);
    book.submit(order(4, Side::Sell, 101, 4)).unwrap();
    assert_eq!(book.submit(order(5, Side::Buy, 101, 2)).unwrap().len(), 1);
    assert_eq!(book.cancel(4).unwrap().quantity.get(), 4);
    book.submit(order(6, Side::Buy, 99, 7)).unwrap();
}

fn scripted_session() -> (Vec<u8>, u64, Option<Level>, Option<Level>, usize) {
    let path = temp_path("scripted");
    let mut book =
        OrderBook::new_with_observer(BufferedFileObserver::new(File::create(&path).unwrap()));
    run_script(&mut book);
    let digest = book.digest();
    let bid = book.best_bid();
    let ask = book.best_ask();
    let count = book.resting_order_count();
    book.finish().unwrap();
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(path).unwrap();
    (bytes, digest, bid, ask, count)
}

fn encode(records: &[Record]) -> Vec<u8> {
    let mut bytes = log_header().to_vec();
    for record in records {
        let start = bytes.len();
        bytes.push(match record.event {
            Event::New(_) => 1,
            Event::Trade(_) => 2,
            Event::Cancel { .. } => 3,
            Event::Amend { .. } => 4,
            Event::NewStop(_) => 5,
            Event::StopTriggered { .. } => 6,
        });
        bytes.extend_from_slice(&record.sequence.to_le_bytes());
        bytes.extend_from_slice(&record.time.to_le_bytes());
        match record.event {
            Event::New(order) => {
                bytes.extend_from_slice(&order.id.to_le_bytes());
                bytes.push(match order.side {
                    Side::Buy => 0,
                    Side::Sell => 1,
                });
                bytes.extend_from_slice(&order.price.get().to_le_bytes());
                bytes.extend_from_slice(&order.quantity.get().to_le_bytes());
            }
            Event::Trade(trade) => {
                bytes.extend_from_slice(&trade.maker_id.to_le_bytes());
                bytes.extend_from_slice(&trade.taker_id.to_le_bytes());
                bytes.extend_from_slice(&trade.price.get().to_le_bytes());
                bytes.extend_from_slice(&trade.quantity.get().to_le_bytes());
            }
            Event::Cancel { order_id } => {
                bytes.extend_from_slice(&order_id.to_le_bytes());
            }
            Event::Amend {
                order_id,
                new_price,
                new_quantity,
            } => {
                bytes.extend_from_slice(&order_id.to_le_bytes());
                bytes.push(u8::from(new_price.is_some()));
                bytes.extend_from_slice(&new_price.map_or(0, |price| price.get()).to_le_bytes());
                bytes.push(u8::from(new_quantity.is_some()));
                bytes.extend_from_slice(&new_quantity.map_or(0, Quantity::get).to_le_bytes());
            }
            Event::NewStop(order) => {
                bytes.extend_from_slice(&order.id.to_le_bytes());
                bytes.push(match order.side {
                    Side::Buy => 0,
                    Side::Sell => 1,
                });
                bytes.extend_from_slice(&order.stop_price.get().to_le_bytes());
                bytes.extend_from_slice(&order.limit_price.get().to_le_bytes());
                bytes.extend_from_slice(&order.quantity.get().to_le_bytes());
            }
            Event::StopTriggered { order_id } => {
                bytes.extend_from_slice(&order_id.to_le_bytes());
            }
        }
        bytes.extend_from_slice(&record_checksum(&bytes[start..]).to_le_bytes());
    }
    bytes
}

#[test]
fn replay_rebuilds_the_live_book() {
    let (bytes, digest, bid, ask, count) = scripted_session();
    let replayed = replay_log(&bytes).unwrap();
    assert_eq!(replayed.records, 10);
    assert_eq!(replayed.trades_verified, 3);
    assert_eq!(replayed.digest, digest);
    assert_eq!(replayed.book.best_bid(), bid);
    assert_eq!(replayed.book.best_ask(), ask);
    assert_eq!(replayed.book.resting_order_count(), count);
}

#[test]
fn verify_accepts_a_matching_book_and_rejects_a_different_one() {
    let (bytes, _, _, _, _) = scripted_session();
    let mut live = OrderBook::new();
    run_script(&mut live);
    let replayed = verify(&bytes, &live).unwrap();
    assert_eq!(replayed.records, 10);

    live.submit(order(7, Side::Buy, 98, 1)).unwrap();
    assert!(matches!(
        verify(&bytes, &live),
        Err(ReplayError::DigestMismatch { .. })
    ));
}

#[test]
fn corrupted_trade_is_rejected() {
    let (bytes, _, _, _, _) = scripted_session();
    let mut records = decode(&bytes).unwrap();
    for record in &mut records {
        if let Event::Trade(trade) = &mut record.event {
            trade.quantity = Quantity::new(trade.quantity.get() + 1).unwrap();
            break;
        }
    }
    assert!(matches!(
        replay_log(&encode(&records)),
        Err(ReplayError::TradeMismatch { .. })
    ));
}

#[test]
fn legacy_log_is_rejected() {
    let mut bytes = vec![1u8];
    bytes.extend_from_slice(&0_u128.to_le_bytes());
    bytes.extend_from_slice(&1_u64.to_le_bytes());
    bytes.push(0);
    bytes.extend_from_slice(&100_i64.to_le_bytes());
    bytes.extend_from_slice(&5_u64.to_le_bytes());
    assert!(matches!(replay_log(&bytes), Err(ReplayError::LegacyFormat)));
}

#[test]
fn sequence_gap_and_amend_are_rejected() {
    let (bytes, _, _, _, _) = scripted_session();
    let mut records = decode(&bytes).unwrap();
    records[1].sequence += 1;
    assert!(matches!(
        replay_log(&encode(&records)),
        Err(ReplayError::SequenceGap { .. })
    ));

    let mut records = decode(&bytes).unwrap();
    records.push(Record {
        sequence: records.len() as u64,
        time: 0,
        event: Event::Amend {
            order_id: 1,
            new_price: None,
            new_quantity: Some(Quantity::new(1).unwrap()),
        },
    });
    assert!(matches!(
        replay_log(&encode(&records)),
        Err(ReplayError::AmendNotSupported)
    ));
}

#[test]
fn seeded_session_replays() {
    for seed in 1..=4_u64 {
        let mut state = seed;
        let path = temp_path("seeded");
        let mut logged =
            OrderBook::new_with_observer(BufferedFileObserver::new(File::create(&path).unwrap()));
        let mut live = OrderBook::new();
        let mut resting: Vec<(LimitOrder, u64)> = Vec::new();
        for id in 1..=2000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            if state % 5 == 0 && !resting.is_empty() {
                let index = (state >> 16) as usize % resting.len();
                let expected = resting.remove(index);
                let cancelled = logged.cancel(expected.0.id).unwrap();
                assert_eq!(live.cancel(expected.0.id).unwrap(), cancelled);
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
                let trades = logged.submit(incoming).unwrap();
                assert_eq!(live.submit(incoming).unwrap(), trades);
                let mut filled = 0;
                for trade in &trades {
                    filled += trade.quantity.get();
                    let index = resting
                        .iter()
                        .position(|maker| maker.0.id == trade.maker_id)
                        .unwrap();
                    resting[index].1 -= trade.quantity.get();
                    if resting[index].1 == 0 {
                        resting.remove(index);
                    }
                }
                if filled < incoming.quantity.get() {
                    resting.push((incoming, incoming.quantity.get() - filled));
                }
            }
        }
        for expected in resting {
            let cancelled = logged.cancel(expected.0.id).unwrap();
            assert_eq!(live.cancel(expected.0.id).unwrap(), cancelled);
        }
        let digest = live.digest();
        logged.finish().unwrap();
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(path).unwrap();
        let replayed = verify(&bytes, &live).unwrap();
        assert_eq!(replayed.digest, digest);
        assert_eq!(replayed.book.resting_order_count(), 0);
    }
}

fn stop(id: u64, side: Side, stop_price: i64, limit_price: i64, quantity: u64) -> StopLimitOrder {
    StopLimitOrder {
        id,
        side,
        stop_price: Price::new(stop_price).unwrap(),
        limit_price: Price::new(limit_price).unwrap(),
        quantity: Quantity::new(quantity).unwrap(),
    }
}

#[test]
fn stop_session_replays_with_cascade_and_held_stop() {
    let path = temp_path("stops");
    let mut logged =
        OrderBook::new_with_observer(BufferedFileObserver::new(File::create(&path).unwrap()));
    let mut live = OrderBook::new();
    // Asks at 100 and 105; a buy stop at 100 whose fill at 105 then
    // triggers a second buy stop at 105; a sell stop that stays held.
    for book in [&mut logged, &mut live] {
        book.submit(order(1, Side::Sell, 100, 5)).unwrap();
        book.submit(order(2, Side::Sell, 105, 5)).unwrap();
        book.submit_stop_limit(stop(3, Side::Buy, 100, 105, 8))
            .unwrap();
        book.submit_stop_limit(stop(4, Side::Buy, 105, 105, 2))
            .unwrap();
        book.submit_stop_limit(stop(5, Side::Sell, 90, 90, 1))
            .unwrap();
        let trades = book.submit(order(6, Side::Buy, 100, 1)).unwrap();
        assert_eq!(trades.len(), 4);
        assert_eq!(book.held_stop_count(), 1);
    }
    let digest = live.digest();
    logged.finish().unwrap();
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(path).unwrap();
    let replayed = verify(&bytes, &live).unwrap();
    assert_eq!(replayed.digest, digest);
    assert_eq!(replayed.trades_verified, 4);
    assert_eq!(replayed.book.held_stop_count(), 1);
    assert_eq!(replayed.book.best_bid(), live.best_bid());
    assert_eq!(replayed.book.best_ask(), live.best_ask());
}

#[test]
fn version_2_log_without_stops_still_replays() {
    let (bytes, digest, _, _, _) = scripted_session();
    // Same records, header downgraded: no stop tags, so v2 decodes it.
    let mut v2 = bytes;
    v2[4..6].copy_from_slice(&2_u16.to_le_bytes());
    let replayed = replay_log(&v2).unwrap();
    assert_eq!(replayed.digest, digest);
    assert_eq!(replayed.trades_verified, 3);
}
