//! Verified event-log replay.
//!
//! Decodes versioned binary logs, re-executes the logged commands against a
//! fresh book, checks the logged trades against the trades replay produces,
//! and compares the rebuilt book's digest with the live book's. Commands
//! (New, NewStop, Cancel) are replayed; trades and stop triggers are
//! outputs, never re-applied, and must match replay's outputs in order.

use std::io;

use std::sync::{Arc, Mutex};

use crate::{
    BookError, LimitOrder, OrderBook, Price, Quantity, Side, StopLimitOrder, Trade,
    observe::{Event, LOG_HEADER_LEN, LOG_MAGIC, Observer, TimedEvent, record_checksum},
};

/// One decoded log record: engine sequence, wall-clock timestamp, event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Record {
    pub sequence: u64,
    pub time: u128,
    pub event: Event,
}

#[derive(Debug)]
pub enum ReplayError {
    Io(io::Error),
    LegacyFormat,
    UnsupportedVersion(u16),
    Truncated,
    InvalidTag(u8),
    InvalidSide(u8),
    NonPositivePrice,
    ZeroQuantity,
    ChecksumMismatch { sequence: u64 },
    SequenceGap { expected: u64, found: u64 },
    UnexpectedTrade(Trade),
    UnexpectedStopTrigger(u64),
    MissingStopTrigger(u64),
    StopTriggerMismatch { expected: u64, found: u64 },
    TradeMismatch { expected: Trade, found: Trade },
    MissingTrade(Trade),
    AmendNotSupported,
    Book(BookError),
    DigestMismatch { expected: u64, found: u64 },
}

impl std::fmt::Display for ReplayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::LegacyFormat => write!(
                f,
                "log has no version header; legacy unversioned logs are rejected"
            ),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported log version {version}")
            }
            Self::Truncated => write!(f, "log ends mid-header or mid-record"),
            Self::InvalidTag(tag) => write!(f, "unknown record tag {tag}"),
            Self::InvalidSide(side) => write!(f, "unknown side {side}"),
            Self::NonPositivePrice => write!(f, "record price must be positive"),
            Self::ZeroQuantity => write!(f, "record quantity must be nonzero"),
            Self::ChecksumMismatch { sequence } => write!(
                f,
                "record {sequence} failed its checksum; the log is corrupted"
            ),
            Self::SequenceGap { expected, found } => {
                write!(f, "sequence gap: expected record {expected}, found {found}")
            }
            Self::UnexpectedTrade(trade) => {
                write!(f, "trade without a preceding command: {trade:?}")
            }
            Self::UnexpectedStopTrigger(id) => {
                write!(f, "stop trigger without a preceding command: order {id}")
            }
            Self::MissingStopTrigger(id) => {
                write!(
                    f,
                    "replayed stop trigger for order {id} is missing from the log"
                )
            }
            Self::StopTriggerMismatch { expected, found } => write!(
                f,
                "logged stop trigger for order {found} does not match replayed trigger for order {expected}"
            ),
            Self::TradeMismatch { expected, found } => write!(
                f,
                "logged trade {found:?} does not match replayed trade {expected:?}"
            ),
            Self::MissingTrade(trade) => {
                write!(f, "replayed trade {trade:?} is missing from the log")
            }
            Self::AmendNotSupported => write!(f, "log contains an Amend record"),
            Self::Book(error) => write!(f, "replay command failed: {error}"),
            Self::DigestMismatch { expected, found } => write!(
                f,
                "rebuilt book digest {found:#x} does not match live book {expected:#x}"
            ),
        }
    }
}

impl std::error::Error for ReplayError {}

impl From<io::Error> for ReplayError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<BookError> for ReplayError {
    fn from(error: BookError) -> Self {
        Self::Book(error)
    }
}

/// The rebuilt book and what replay checked.
pub struct ReplayedBook {
    pub book: OrderBook,
    pub digest: u64,
    pub records: usize,
    pub trades_verified: usize,
}

/// Decode a versioned log. Empty input decodes to zero records; any other
/// file must start with the version header.
pub fn decode(data: &[u8]) -> Result<Vec<Record>, ReplayError> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    if data.len() < LOG_HEADER_LEN {
        return Err(ReplayError::Truncated);
    }
    if data[..4] != *LOG_MAGIC {
        return Err(ReplayError::LegacyFormat);
    }
    let version = u16::from_le_bytes(data[4..6].try_into().unwrap());
    if !(2..=3).contains(&version) {
        return Err(ReplayError::UnsupportedVersion(version));
    }
    let mut cursor = Cursor {
        data,
        offset: LOG_HEADER_LEN,
    };
    // 37 bytes is the smallest record (Cancel/StopTriggered), so this
    // capacity holds every record without growing.
    let mut records = Vec::with_capacity((data.len() - LOG_HEADER_LEN) / 37);
    let mut expected_sequence = 0;
    while cursor.offset < data.len() {
        records.push(cursor.record(expected_sequence, version)?);
        expected_sequence += 1;
    }
    Ok(records)
}

/// Rebuild the book from a log, verifying each logged output (trade or
/// stop trigger) against the outputs replay produces, in order.
pub fn replay(data: &[u8]) -> Result<ReplayedBook, ReplayError> {
    let records = decode(data)?;
    // Record replay's own events so outputs can be compared exactly,
    // including trigger/trade interleaving during cascades.
    let produced = Arc::new(Mutex::new(Vec::new()));
    struct RecordingObserver(Arc<Mutex<Vec<Event>>>);
    impl Observer for RecordingObserver {
        fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn std::error::Error>> {
            self.0.lock().unwrap().push(event.event());
            Ok(())
        }
    }
    let mut book = OrderBook::new_with_observer(RecordingObserver(Arc::clone(&produced)));
    let mut index = 0;
    let mut trades_verified = 0;
    // Cleared per command, so both buffers keep their capacity.
    let mut trades = Vec::new();
    while index < records.len() {
        let record = records[index];
        trades.clear();
        match record.event {
            Event::New(order) => book.submit_into(order, &mut trades)?,
            Event::NewStop(order) => book.submit_stop_limit_into(order, &mut trades)?,
            Event::Cancel { order_id } => book.cancel(order_id).map(|_| ())?,
            Event::Trade(trade) => return Err(ReplayError::UnexpectedTrade(trade)),
            Event::StopTriggered { order_id } => {
                return Err(ReplayError::UnexpectedStopTrigger(order_id));
            }
            Event::Amend { .. } => return Err(ReplayError::AmendNotSupported),
        }
        index += 1;
        // The command republishes itself first; the rest are its outputs.
        let mut produced = produced.lock().unwrap();
        for &expected in produced.iter().skip(1) {
            let Some(next) = records.get(index) else {
                return Err(missing_output(expected));
            };
            match (expected, next.event) {
                (Event::Trade(expected), Event::Trade(found)) => {
                    if found != expected {
                        return Err(ReplayError::TradeMismatch { expected, found });
                    }
                    trades_verified += 1;
                }
                (
                    Event::StopTriggered { order_id: expected },
                    Event::StopTriggered { order_id: found },
                ) => {
                    if found != expected {
                        return Err(ReplayError::StopTriggerMismatch { expected, found });
                    }
                }
                (expected, _) => return Err(missing_output(expected)),
            }
            index += 1;
        }
        produced.clear();
    }
    Ok(ReplayedBook {
        digest: book.digest(),
        book,
        records: records.len(),
        trades_verified,
    })
}

fn missing_output(expected: Event) -> ReplayError {
    match expected {
        Event::Trade(trade) => ReplayError::MissingTrade(trade),
        Event::StopTriggered { order_id } => ReplayError::MissingStopTrigger(order_id),
        // Commands never appear as outputs.
        _ => unreachable!("command event in replay outputs"),
    }
}

/// Replay a log and require the rebuilt book to match a live book's digest.
pub fn verify(data: &[u8], book: &OrderBook) -> Result<ReplayedBook, ReplayError> {
    let replayed = replay(data)?;
    let expected = book.digest();
    if replayed.digest != expected {
        return Err(ReplayError::DigestMismatch {
            expected,
            found: replayed.digest,
        });
    }
    Ok(replayed)
}

struct Cursor<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn bytes(&mut self, len: usize) -> Result<&'a [u8], ReplayError> {
        let end = self.offset + len;
        if end > self.data.len() {
            return Err(ReplayError::Truncated);
        }
        let bytes = &self.data[self.offset..end];
        self.offset = end;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8, ReplayError> {
        Ok(self.bytes(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, ReplayError> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, ReplayError> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn u128(&mut self) -> Result<u128, ReplayError> {
        Ok(u128::from_le_bytes(self.bytes(16)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64, ReplayError> {
        Ok(i64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn price(&mut self) -> Result<Price, ReplayError> {
        let value = self.i64()?;
        Price::new(value).map_err(|_| ReplayError::NonPositivePrice)
    }

    fn quantity(&mut self) -> Result<Quantity, ReplayError> {
        let value = self.u64()?;
        Quantity::new(value).map_err(|_| ReplayError::ZeroQuantity)
    }

    fn side(&mut self) -> Result<Side, ReplayError> {
        match self.u8()? {
            0 => Ok(Side::Buy),
            1 => Ok(Side::Sell),
            side => Err(ReplayError::InvalidSide(side)),
        }
    }

    fn record(&mut self, expected_sequence: u64, version: u16) -> Result<Record, ReplayError> {
        let start = self.offset;
        let tag = self.u8()?;
        let sequence = self.u64()?;
        if sequence != expected_sequence {
            return Err(ReplayError::SequenceGap {
                expected: expected_sequence,
                found: sequence,
            });
        }
        let time = self.u128()?;
        let event = match tag {
            1 => {
                let id = self.u64()?;
                let side = self.side()?;
                let price = self.price()?;
                let quantity = self.quantity()?;
                Event::New(LimitOrder {
                    id,
                    side,
                    price,
                    quantity,
                })
            }
            5 if version >= 3 => {
                let id = self.u64()?;
                let side = self.side()?;
                let stop_price = self.price()?;
                let limit_price = self.price()?;
                let quantity = self.quantity()?;
                Event::NewStop(StopLimitOrder {
                    id,
                    side,
                    stop_price,
                    limit_price,
                    quantity,
                })
            }
            6 if version >= 3 => Event::StopTriggered {
                order_id: self.u64()?,
            },
            2 => {
                let maker_id = self.u64()?;
                let taker_id = self.u64()?;
                let price = self.price()?;
                let quantity = self.quantity()?;
                Event::Trade(Trade {
                    maker_id,
                    taker_id,
                    price,
                    quantity,
                })
            }
            3 => Event::Cancel {
                order_id: self.u64()?,
            },
            4 => {
                let order_id = self.u64()?;
                let has_price = self.u8()? != 0;
                let price = self.i64()?;
                let has_quantity = self.u8()? != 0;
                let quantity = self.u64()?;
                let new_price = if has_price {
                    Some(Price::new(price).map_err(|_| ReplayError::NonPositivePrice)?)
                } else {
                    None
                };
                let new_quantity = if has_quantity {
                    Some(Quantity::new(quantity).map_err(|_| ReplayError::ZeroQuantity)?)
                } else {
                    None
                };
                Event::Amend {
                    order_id,
                    new_price,
                    new_quantity,
                }
            }
            tag => return Err(ReplayError::InvalidTag(tag)),
        };
        let stored = self.u32()?;
        if record_checksum(&self.data[start..self.offset - 4]) != stored {
            return Err(ReplayError::ChecksumMismatch { sequence });
        }
        Ok(Record {
            sequence,
            time,
            event,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::log_header;

    fn header(version: u16) -> Vec<u8> {
        let mut bytes = log_header().to_vec();
        bytes[4..6].copy_from_slice(&version.to_le_bytes());
        bytes
    }

    fn record(tag: u8, sequence: u64, payload: &[u8]) -> Vec<u8> {
        let mut bytes = vec![tag];
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.extend_from_slice(&0_u128.to_le_bytes());
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&record_checksum(&bytes).to_le_bytes());
        bytes
    }

    fn new_payload(id: u64, side: u8, price: i64, quantity: u64) -> Vec<u8> {
        let mut payload = id.to_le_bytes().to_vec();
        payload.push(side);
        payload.extend_from_slice(&price.to_le_bytes());
        payload.extend_from_slice(&quantity.to_le_bytes());
        payload
    }

    fn stop_payload(id: u64, side: u8, stop: i64, limit: i64, quantity: u64) -> Vec<u8> {
        let mut payload = id.to_le_bytes().to_vec();
        payload.push(side);
        payload.extend_from_slice(&stop.to_le_bytes());
        payload.extend_from_slice(&limit.to_le_bytes());
        payload.extend_from_slice(&quantity.to_le_bytes());
        payload
    }

    fn trade_payload(maker_id: u64, taker_id: u64, price: i64, quantity: u64) -> Vec<u8> {
        let mut payload = maker_id.to_le_bytes().to_vec();
        payload.extend_from_slice(&taker_id.to_le_bytes());
        payload.extend_from_slice(&price.to_le_bytes());
        payload.extend_from_slice(&quantity.to_le_bytes());
        payload
    }

    fn log(records: Vec<Vec<u8>>) -> Vec<u8> {
        let mut bytes = header(3);
        for record in records {
            bytes.extend(record);
        }
        bytes
    }

    #[test]
    fn empty_input_decodes_to_no_records() {
        assert!(decode(&[]).unwrap().is_empty());
    }

    #[test]
    fn header_only_decodes_to_no_records() {
        assert!(decode(&header(2)).unwrap().is_empty());
    }

    #[test]
    fn legacy_log_without_a_header_is_rejected() {
        let bytes = record(1, 0, &new_payload(1, 0, 100, 5));
        assert!(matches!(decode(&bytes), Err(ReplayError::LegacyFormat)));
    }

    #[test]
    fn unsupported_version_is_rejected() {
        assert!(matches!(
            decode(&header(1)),
            Err(ReplayError::UnsupportedVersion(1))
        ));
        assert!(matches!(
            decode(&header(4)),
            Err(ReplayError::UnsupportedVersion(4))
        ));
        // Version 2 logs predate stop records and still decode.
        assert!(decode(&header(2)).unwrap().is_empty());
    }

    #[test]
    fn truncated_header_and_record_are_rejected() {
        assert!(matches!(decode(b"RP"), Err(ReplayError::Truncated)));
        let bytes = log(vec![vec![1, 0, 0]]);
        assert!(matches!(decode(&bytes), Err(ReplayError::Truncated)));
    }

    #[test]
    fn unknown_tag_side_and_price_are_rejected() {
        let bytes = log(vec![record(9, 0, &[])]);
        assert!(matches!(decode(&bytes), Err(ReplayError::InvalidTag(9))));
        let bytes = log(vec![record(1, 0, &new_payload(1, 2, 100, 5))]);
        assert!(matches!(decode(&bytes), Err(ReplayError::InvalidSide(2))));
        let bytes = log(vec![record(1, 0, &new_payload(1, 0, 0, 5))]);
        assert!(matches!(decode(&bytes), Err(ReplayError::NonPositivePrice)));
    }

    #[test]
    fn negative_record_price_fails_decode_and_replay() {
        for bytes in [
            log(vec![record(1, 0, &new_payload(1, 0, -100, 5))]),
            log(vec![record(2, 0, &trade_payload(1, 2, -100, 5))]),
        ] {
            assert!(matches!(decode(&bytes), Err(ReplayError::NonPositivePrice)));
            assert!(matches!(replay(&bytes), Err(ReplayError::NonPositivePrice)));
        }
    }

    #[test]
    fn zero_record_quantity_fails_decode_and_replay() {
        let mut amend_payload = 1_u64.to_le_bytes().to_vec();
        amend_payload.push(0);
        amend_payload.extend_from_slice(&0_i64.to_le_bytes());
        amend_payload.push(1);
        amend_payload.extend_from_slice(&0_u64.to_le_bytes());
        for bytes in [
            log(vec![record(1, 0, &new_payload(1, 0, 100, 0))]),
            log(vec![record(5, 0, &stop_payload(1, 0, 100, 101, 0))]),
            log(vec![record(2, 0, &trade_payload(1, 2, 100, 0))]),
            log(vec![record(4, 0, &amend_payload)]),
        ] {
            assert!(matches!(decode(&bytes), Err(ReplayError::ZeroQuantity)));
            assert!(matches!(replay(&bytes), Err(ReplayError::ZeroQuantity)));
        }
    }

    #[test]
    fn sequence_gap_is_rejected() {
        let bytes = log(vec![
            record(1, 0, &new_payload(1, 0, 100, 5)),
            record(1, 2, &new_payload(2, 1, 100, 5)),
        ]);
        assert!(matches!(
            decode(&bytes),
            Err(ReplayError::SequenceGap {
                expected: 1,
                found: 2
            })
        ));
    }

    #[test]
    fn flipped_field_bytes_fail_the_checksum() {
        let log = log(vec![record(1, 0, &new_payload(1, 0, 100, 5))]);
        // New record: tag(1) + sequence(8) + time(16) + id(8) + side(1)
        // + price(8) + quantity(8), after the 6-byte header.
        for (offset, field) in [(6 + 25, "id"), (6 + 34, "price"), (6 + 42, "quantity")] {
            let mut corrupted = log.clone();
            corrupted[offset] ^= 0xff;
            assert!(
                matches!(
                    decode(&corrupted),
                    Err(ReplayError::ChecksumMismatch { sequence: 0 })
                ),
                "flipped {field} byte must fail the checksum"
            );
        }
    }

    #[test]
    fn flipped_trade_price_fails_the_checksum() {
        let log = log(vec![
            record(1, 0, &new_payload(1, 1, 100, 2)),
            record(1, 1, &new_payload(2, 0, 100, 1)),
            record(2, 2, &trade_payload(1, 2, 100, 1)),
        ]);
        // Trade record starts after two 54-byte New records; its price sits
        // 41 bytes into the record (tag + sequence + time + maker + taker).
        let mut corrupted = log.clone();
        corrupted[6 + 54 + 54 + 41] ^= 0xff;
        assert!(matches!(
            decode(&corrupted),
            Err(ReplayError::ChecksumMismatch { sequence: 2 })
        ));
    }

    #[test]
    fn decodes_new_trade_and_cancel_records() {
        let bytes = log(vec![
            record(1, 0, &new_payload(1, 1, 100, 2)),
            record(1, 1, &new_payload(2, 0, 100, 1)),
            record(2, 2, &trade_payload(1, 2, 100, 1)),
            record(3, 3, &1_u64.to_le_bytes()),
        ]);
        let records = decode(&bytes).unwrap();
        assert_eq!(records.len(), 4);
        assert_eq!(records[0].sequence, 0);
        assert!(matches!(records[0].event, Event::New(order) if order.id == 1));
        assert!(matches!(records[2].event, Event::Trade(trade)
            if trade.maker_id == 1 && trade.taker_id == 2 && trade.quantity.get() == 1));
        assert!(matches!(records[3].event, Event::Cancel { order_id: 1 }));
        assert_eq!(records[3].sequence, 3);
    }

    #[test]
    fn decodes_stop_records_only_in_version_3() {
        let bytes = log(vec![
            record(5, 0, &stop_payload(1, 0, 100, 101, 3)),
            record(6, 1, &1_u64.to_le_bytes()),
        ]);
        let records = decode(&bytes).unwrap();
        assert!(matches!(records[0].event, Event::NewStop(order)
            if order.id == 1 && order.stop_price.get() == 100
                && order.limit_price.get() == 101 && order.quantity.get() == 3));
        assert!(matches!(
            records[1].event,
            Event::StopTriggered { order_id: 1 }
        ));
        // The same records under a version 2 header are unknown tags.
        let mut v2 = bytes;
        v2[4..6].copy_from_slice(&2_u16.to_le_bytes());
        assert!(matches!(decode(&v2), Err(ReplayError::InvalidTag(5))));
        // A non-positive stop price fails decode like any other price.
        let bytes = log(vec![record(5, 0, &stop_payload(1, 0, -100, 101, 3))]);
        assert!(matches!(decode(&bytes), Err(ReplayError::NonPositivePrice)));
    }
}
