//! A deterministic, price-time-priority limit order book.
//!
//! Prices are expressed as integer ticks and quantities as integer lots.  That
//! is intentional: floating-point values are unsuitable for matching rules
//! because equal-looking decimal values may compare differently in binary.
pub mod observe;
pub mod replay;
mod worker;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZero,
};

use crate::observe::Event;
use crate::observe::Observer;
use crate::observe::TimedEvent;

pub type OrderId = u64;

/// A positive price in integer ticks. Non-positive prices are
/// unrepresentable; construction is the only validation point.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Price(NonZero<i64>);

impl Price {
    pub const fn new(ticks: i64) -> Result<Self, BookError> {
        match NonZero::new(ticks) {
            Some(ticks) if ticks.get() > 0 => Ok(Self(ticks)),
            _ => Err(BookError::NonPositivePrice),
        }
    }

    pub const fn get(self) -> i64 {
        self.0.get()
    }
}

impl std::fmt::Debug for Price {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::fmt::Display for Price {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

pub type Quantity = u64;

/// The side of an order.  A buy order matches the best ask; a sell order
/// matches the best bid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Buy,
    Sell,
}

/// A client instruction to enter one limit order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LimitOrder {
    pub id: OrderId,
    pub side: Side,
    /// Integer price ticks, for example cents when one tick is one cent.
    pub price: Price,
    pub quantity: Quantity,
}

/// A fill created by the matching engine.  The trade takes place at the
/// resting (maker) order's price.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Trade {
    pub maker_id: OrderId,
    pub taker_id: OrderId,
    pub price: Price,
    pub quantity: Quantity,
}

/// The public view of a price level.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Level {
    pub price: Price,
    /// Aggregate lots; widened so multiple valid u64 orders cannot overflow.
    pub quantity: u128,
    pub order_count: usize,
}

/// Information returned when an order is cancelled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CancelledOrder {
    pub id: OrderId,
    pub side: Side,
    pub price: Price,
    pub quantity: Quantity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BookError {
    NonPositivePrice,
    ZeroQuantity,
    DuplicateOrderId(OrderId),
    UnknownOrderId(OrderId),
    /// Logging failed. The book is fail-stop; the command may have taken effect.
    ObserverFailure(String),
}

impl std::fmt::Display for BookError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NonPositivePrice => write!(f, "price must be positive"),
            Self::ZeroQuantity => write!(f, "quantity must be nonzero"),
            Self::DuplicateOrderId(id) => write!(f, "order ID {id} was already used"),
            Self::UnknownOrderId(id) => write!(f, "order ID {id} is not resting"),
            Self::ObserverFailure(error) => write!(f, "observer failed: {error}"),
        }
    }
}
impl std::error::Error for BookError {}

#[derive(Debug, Default)]
struct PriceLevel {
    /// FIFO is the "time priority" part of price-time priority.
    queue: VecDeque<OrderId>,
}

#[derive(Clone, Copy, Debug)]
struct RestingOrder {
    side: Side,
    price: Price,
    remaining: Quantity,
}

/// A single-instrument continuous limit order book.
///
/// `BTreeMap` makes the best-price selection deterministic: the lowest ask is
/// the first ask key, and the highest bid is the last bid key.  It also makes
/// the book's iteration order stable when we later serialize or replay it.
#[derive(Default)]
pub struct OrderBook {
    observer: Option<Box<dyn Observer>>,
    observer_failure: Option<String>,
    next_sequence: u64,
    bids: BTreeMap<Price, PriceLevel>,
    asks: BTreeMap<Price, PriceLevel>,
    resting_orders: BTreeMap<OrderId, RestingOrder>,
    /// IDs are never reused, including when an order fully executes instead
    /// of becoming a resting order.  This makes an event stream unambiguous.
    seen_order_ids: BTreeSet<OrderId>,
}

impl std::fmt::Debug for OrderBook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderBook")
            .field(
                "observer",
                &match self.observer {
                    Some(_) => "Attached Observer",
                    None => "No Observer",
                }
                .to_owned(),
            )
            .field("bids", &self.bids)
            .field("asks", &self.asks)
            .field("resting_orders", &self.resting_orders)
            .field("seen_order_ids", &self.seen_order_ids)
            .field("next_sequence", &self.next_sequence)
            .finish()
    }
}

impl OrderBook {
    pub fn new_with_observer(observer: impl Observer + 'static) -> Self {
        Self {
            observer: Some(Box::new(observer)),
            ..Self::default()
        }
    }
    pub fn new() -> Self {
        Self::default()
    }

    /// Submit a limit order, immediately matching any executable quantity.
    /// Returns fills in their exact matching order.
    pub fn submit(&mut self, order: LimitOrder) -> Result<Vec<Trade>, BookError> {
        let mut trades = Vec::new();
        self.submit_into(order, &mut trades)?;
        Ok(trades)
    }

    /// Like [`submit`](Self::submit), but appends fills to `trades` instead
    /// of allocating a new vector. The buffer is not cleared first; the
    /// caller owns clearing it between orders to reuse its capacity.
    pub fn submit_into(
        &mut self,
        order: LimitOrder,
        trades: &mut Vec<Trade>,
    ) -> Result<(), BookError> {
        self.check_observer()?;
        if order.quantity == 0 {
            return Err(BookError::ZeroQuantity);
        }
        if !self.seen_order_ids.insert(order.id) {
            return Err(BookError::DuplicateOrderId(order.id));
        }

        let mut remaining = order.quantity;
        let first_fill = trades.len();

        self.publish(Event::New(order))?;

        match order.side {
            Side::Buy => {
                while remaining > 0 {
                    let Some(best_ask) = self.asks.first_key_value().map(|(&price, _)| price)
                    else {
                        break;
                    };
                    if best_ask > order.price {
                        // Too high
                        break;
                    }
                    self.match_ask(order.id, best_ask, &mut remaining, trades);
                }
            }
            Side::Sell => {
                while remaining > 0 {
                    let Some(best_bid) = self.bids.last_key_value().map(|(&price, _)| price) else {
                        break;
                    };
                    if best_bid < order.price {
                        break;
                    }
                    self.match_bid(order.id, best_bid, &mut remaining, trades);
                }
            }
        }

        if remaining > 0 {
            self.rest(
                RestingOrder {
                    side: order.side,
                    price: order.price,
                    remaining,
                },
                order.id,
            );
        }

        for trade in trades[first_fill..].iter().copied() {
            self.publish(Event::Trade(trade))?;
        }

        Ok(())
    }

    /// Remove the unfilled portion of a resting order.
    pub fn cancel(&mut self, id: OrderId) -> Result<CancelledOrder, BookError> {
        self.check_observer()?;
        let order = self
            .resting_orders
            .remove(&id)
            .ok_or(BookError::UnknownOrderId(id))?;

        let levels = match order.side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let level = levels
            .get_mut(&order.price)
            .expect("resting order must have a price level");
        let queue_position = level
            .queue
            .iter()
            .position(|&queued_id| queued_id == id)
            .expect("resting order must occur in its price-level queue");
        level.queue.remove(queue_position);
        if level.queue.is_empty() {
            levels.remove(&order.price);
        }

        self.publish(Event::Cancel { order_id: id })?;

        Ok(CancelledOrder {
            id,
            side: order.side,
            price: order.price,
            quantity: order.remaining,
        })
    }

    /// Consume the book, drain observer queues, and report asynchronous errors.
    /// Call this to verify successful output; dropping the book is best-effort.
    pub fn finish(mut self) -> Result<(), BookError> {
        let completion = self
            .observer
            .as_mut()
            .map_or(Ok(()), |observer| observer.finish());
        self.check_observer()?;
        completion.map_err(|error| BookError::ObserverFailure(error.to_string()))
    }

    fn check_observer(&self) -> Result<(), BookError> {
        match &self.observer_failure {
            Some(error) => Err(BookError::ObserverFailure(error.clone())),
            None => Ok(()),
        }
    }

    fn publish(&mut self, event: Event) -> Result<(), BookError> {
        let timed = TimedEvent::sequenced(event, self.next_sequence);
        self.next_sequence += 1;
        if let Some(observer) = &mut self.observer
            && let Err(error) = observer.log(&timed)
        {
            let message = error.to_string();
            self.observer_failure = Some(message.clone());
            return Err(BookError::ObserverFailure(message));
        }
        Ok(())
    }

    pub fn best_bid(&self) -> Option<Level> {
        self.bids
            .last_key_value()
            .map(|(&price, level)| self.level(price, level))
    }

    pub fn best_ask(&self) -> Option<Level> {
        self.asks
            .first_key_value()
            .map(|(&price, level)| self.level(price, level))
    }

    pub fn resting_order_count(&self) -> usize {
        self.resting_orders.len()
    }

    /// Stable digest of resting state, for verifying a replayed book matches
    /// the live one. FNV-1a over resting orders in canonical order: bids then
    /// asks, each in ascending price and FIFO queue order.
    pub fn digest(&self) -> u64 {
        let mut hash = 0xcbf29ce484222325_u64;
        for (side, levels) in [(Side::Buy, &self.bids), (Side::Sell, &self.asks)] {
            for (price, level) in levels {
                for id in &level.queue {
                    let order = &self.resting_orders[id];
                    hash = mix_u64(hash, *id);
                    hash = mix_u64(hash, side as u64);
                    hash = mix_u64(hash, price.get() as u64);
                    hash = mix_u64(hash, order.remaining);
                }
            }
        }
        hash
    }

    fn rest(&mut self, order: RestingOrder, id: OrderId) {
        let levels = match order.side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        levels.entry(order.price).or_default().queue.push_back(id);
        self.resting_orders.insert(id, order);
    }

    /// Match against the front of the best ask level.  The queue front is the
    /// earliest order at that price, so it must fill before every later order.
    fn match_ask(
        &mut self,
        taker_id: OrderId,
        price: Price,
        remaining: &mut Quantity,
        trades: &mut Vec<Trade>,
    ) {
        let maker_id = *self
            .asks
            .get(&price)
            .expect("best ask price must exist")
            .queue
            .front()
            .expect("price level must contain an order");
        let maker = self
            .resting_orders
            .get_mut(&maker_id)
            .expect("queued ID must point to a resting order");
        let filled = (*remaining).min(maker.remaining);
        maker.remaining -= filled;
        *remaining -= filled;
        trades.push(Trade {
            maker_id,
            taker_id,
            price,
            quantity: filled,
        });

        if maker.remaining == 0 {
            self.remove_filled_front(Side::Sell, price, maker_id);
        }
    }

    fn match_bid(
        &mut self,
        taker_id: OrderId,
        price: Price,
        remaining: &mut Quantity,
        trades: &mut Vec<Trade>,
    ) {
        let maker_id = *self
            .bids
            .get(&price)
            .expect("best bid price must exist")
            .queue
            .front()
            .expect("price level must contain an order");
        let maker = self
            .resting_orders
            .get_mut(&maker_id)
            .expect("queued ID must point to a resting order");
        let filled = (*remaining).min(maker.remaining);
        maker.remaining -= filled;
        *remaining -= filled;
        trades.push(Trade {
            maker_id,
            taker_id,
            price,
            quantity: filled,
        });

        if maker.remaining == 0 {
            self.remove_filled_front(Side::Buy, price, maker_id);
        }
    }

    fn remove_filled_front(&mut self, side: Side, price: Price, id: OrderId) {
        self.resting_orders.remove(&id);
        let levels = match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        let level = levels
            .get_mut(&price)
            .expect("filled order's price level must exist");
        let popped = level.queue.pop_front();
        debug_assert_eq!(popped, Some(id));
        if level.queue.is_empty() {
            levels.remove(&price);
        }
    }

    fn level(&self, price: Price, level: &PriceLevel) -> Level {
        let quantity = level
            .queue
            .iter()
            .map(|id| u128::from(self.resting_orders[id].remaining))
            .sum();
        Level {
            price,
            quantity,
            order_count: level.queue.len(),
        }
    }
}

fn mix_u64(mut hash: u64, value: u64) -> u64 {
    for byte in value.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct RecordingObserver {
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl Observer for RecordingObserver {
        fn log(&mut self, event: &observe::TimedEvent) -> Result<(), Box<dyn std::error::Error>> {
            self.events.lock().unwrap().push(event.event());
            Ok(())
        }
    }

    fn order(id: OrderId, side: Side, price: Price, quantity: Quantity) -> LimitOrder {
        LimitOrder {
            id,
            side,
            price,
            quantity,
        }
    }

    #[test]
    fn observer_receives_new_trade_and_cancel_events() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut book = OrderBook::new_with_observer(RecordingObserver {
            events: Arc::clone(&events),
        });
        let price = Price::new(100).unwrap();

        book.submit(order(1, Side::Sell, price, 2)).unwrap();
        book.submit(order(2, Side::Buy, price, 1)).unwrap();
        book.cancel(1).unwrap();

        let events = events.lock().unwrap();
        assert!(matches!(events[0], Event::New(order) if order.id == 1));
        assert!(matches!(events[1], Event::New(order) if order.id == 2));
        assert!(matches!(events[2], Event::Trade(trade)
            if trade.maker_id == 1 && trade.taker_id == 2 && trade.quantity == 1));
        assert!(matches!(events[3], Event::Cancel { order_id: 1 }));
    }

    #[test]
    fn submit_into_appends_same_fills_as_submit() {
        let price = Price::new(100).unwrap();
        let mut expected_book = OrderBook::new();
        expected_book
            .submit(order(1, Side::Sell, price, 5))
            .unwrap();
        let expected = expected_book.submit(order(2, Side::Buy, price, 3)).unwrap();

        let mut book = OrderBook::new();
        book.submit(order(1, Side::Sell, price, 5)).unwrap();
        let mut trades = Vec::with_capacity(4);
        book.submit_into(order(2, Side::Buy, price, 3), &mut trades)
            .unwrap();

        assert_eq!(trades, expected);
    }

    #[test]
    fn submit_into_no_fill_leaves_buffer_unchanged() {
        let price = Price::new(100).unwrap();
        let mut book = OrderBook::new();
        let mut trades = vec![Trade {
            maker_id: 9,
            taker_id: 8,
            price,
            quantity: 1,
        }];

        book.submit_into(order(1, Side::Buy, price, 2), &mut trades)
            .unwrap();

        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].maker_id, 9);
    }

    #[test]
    fn submit_into_buffer_reused_across_orders() {
        let price = Price::new(100).unwrap();
        let mut book = OrderBook::new();
        book.submit(order(1, Side::Sell, price, 5)).unwrap();

        let mut trades = Vec::new();
        book.submit_into(order(2, Side::Buy, price, 2), &mut trades)
            .unwrap();
        let capacity = trades.capacity();
        assert_eq!(trades.len(), 1);

        // Append semantics: caller clears, capacity is kept.
        trades.clear();
        book.submit_into(order(3, Side::Buy, price, 3), &mut trades)
            .unwrap();
        assert_eq!(trades.len(), 1);
        assert_eq!(trades[0].taker_id, 3);
        assert_eq!(trades.capacity(), capacity);
    }

    #[test]
    fn matches_in_price_then_time_priority() {
        let mut book = OrderBook::new();
        book.submit(order(1, Side::Sell, Price::new(101).unwrap(), 5))
            .unwrap();
        book.submit(order(2, Side::Sell, Price::new(101).unwrap(), 4))
            .unwrap();
        book.submit(order(3, Side::Sell, Price::new(102).unwrap(), 7))
            .unwrap();

        let trades = book
            .submit(order(4, Side::Buy, Price::new(102).unwrap(), 10))
            .unwrap();

        assert_eq!(
            trades,
            vec![
                Trade {
                    maker_id: 1,
                    taker_id: 4,
                    price: Price::new(101).unwrap(),
                    quantity: 5
                },
                Trade {
                    maker_id: 2,
                    taker_id: 4,
                    price: Price::new(101).unwrap(),
                    quantity: 4
                },
                Trade {
                    maker_id: 3,
                    taker_id: 4,
                    price: Price::new(102).unwrap(),
                    quantity: 1
                },
            ]
        );
        assert_eq!(
            book.best_ask(),
            Some(Level {
                price: Price::new(102).unwrap(),
                quantity: 6,
                order_count: 1
            })
        );
        assert_eq!(book.best_bid(), None);
    }

    #[test]
    fn execution_uses_the_resting_orders_price() {
        let mut book = OrderBook::new();
        book.submit(order(1, Side::Buy, Price::new(100).unwrap(), 3))
            .unwrap();

        let trades = book
            .submit(order(2, Side::Sell, Price::new(99).unwrap(), 2))
            .unwrap();

        assert_eq!(
            trades,
            vec![Trade {
                maker_id: 1,
                taker_id: 2,
                price: Price::new(100).unwrap(),
                quantity: 2
            }]
        );
        assert_eq!(
            book.best_bid(),
            Some(Level {
                price: Price::new(100).unwrap(),
                quantity: 1,
                order_count: 1
            })
        );
    }

    #[test]
    fn cancel_removes_only_the_requested_order() {
        let mut book = OrderBook::new();
        book.submit(order(1, Side::Buy, Price::new(100).unwrap(), 2))
            .unwrap();
        book.submit(order(2, Side::Buy, Price::new(100).unwrap(), 5))
            .unwrap();

        assert_eq!(
            book.cancel(1),
            Ok(CancelledOrder {
                id: 1,
                side: Side::Buy,
                price: Price::new(100).unwrap(),
                quantity: 2
            })
        );
        assert_eq!(
            book.best_bid(),
            Some(Level {
                price: Price::new(100).unwrap(),
                quantity: 5,
                order_count: 1
            })
        );
        assert_eq!(book.cancel(1), Err(BookError::UnknownOrderId(1)));
    }

    #[test]
    fn price_rejects_non_positive_ticks() {
        assert_eq!(Price::new(0), Err(BookError::NonPositivePrice));
        assert_eq!(Price::new(-1), Err(BookError::NonPositivePrice));
        assert_eq!(Price::new(100).unwrap().get(), 100);
        assert!(Price::new(99).unwrap() < Price::new(100).unwrap());
    }

    #[test]
    fn order_book_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<OrderBook>();
        assert_send::<observe::MultiObserver<2>>();
    }

    #[test]
    fn rejects_invalid_or_reused_ids() {
        let mut book = OrderBook::new();
        assert_eq!(
            book.submit(order(1, Side::Buy, Price::new(100).unwrap(), 0)),
            Err(BookError::ZeroQuantity)
        );
        book.submit(order(1, Side::Buy, Price::new(100).unwrap(), 1))
            .unwrap();
        assert_eq!(
            book.submit(order(1, Side::Sell, Price::new(100).unwrap(), 1)),
            Err(BookError::DuplicateOrderId(1))
        );
    }
}
