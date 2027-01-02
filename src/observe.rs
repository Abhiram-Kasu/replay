use std::error::Error;
use std::fmt::Display;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::{SystemTime, UNIX_EPOCH};

use memmap2::{MmapMut, MmapOptions};

use crate::worker::Worker;
use crate::{LimitOrder, Price, Quantity, StopLimitOrder, Trade};
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Event {
    New(LimitOrder),
    NewStop(StopLimitOrder),
    StopTriggered {
        order_id: u64,
    },
    Trade(Trade),
    Cancel {
        order_id: u64,
    },
    Amend {
        order_id: u64,
        new_price: Option<Price>,
        new_quantity: Option<Quantity>,
    },
}
/// Versioned log format: every file starts with this header, then records.
/// Version 2 appends a 4-byte FNV-1a checksum to each record. Version 3
/// adds stop-limit records (tags 5 and 6); version 2 logs still decode.
pub const LOG_MAGIC: &[u8; 4] = b"RPLY";
pub const LOG_VERSION: u16 = 3;
pub const LOG_HEADER_LEN: usize = 6;

/// FNV-1a 32-bit checksum over a record's bytes, stored after each record.
pub fn record_checksum(bytes: &[u8]) -> u32 {
    let mut hash = 0x811c9dc5_u32;
    for &byte in bytes {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}

pub fn log_header() -> [u8; LOG_HEADER_LEN] {
    let mut header = [0; LOG_HEADER_LEN];
    header[..4].copy_from_slice(LOG_MAGIC);
    header[4..].copy_from_slice(&LOG_VERSION.to_le_bytes());
    header
}

impl From<Event> for TimedEvent {
    fn from(event: Event) -> Self {
        Self::sequenced(event, 0)
    }
}
#[derive(Clone, Copy)]
pub struct TimedEvent {
    event: Event,
    sequence: u64,
    time: u128,
}

impl TimedEvent {
    const MAX_BINARY_LEN: usize = 62;

    pub fn sequenced(event: Event, sequence: u64) -> Self {
        Self {
            event,
            sequence,
            time: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Failed to get current time")
                .as_nanos(),
        }
    }

    pub fn event(&self) -> Event {
        self.event
    }

    fn binary_len(&self) -> usize {
        match self.event {
            Event::New(_) => 54,
            Event::NewStop(_) => 62,
            Event::StopTriggered { .. } => 37,
            Event::Trade(_) => 61,
            Event::Cancel { .. } => 37,
            Event::Amend { .. } => 55,
        }
    }

    /// Encodes one event in the observer binary format.
    ///
    /// Every record starts with a one-byte event tag followed by a little-endian
    /// `u128` timestamp. New-order, trade, and cancel payloads then contain their
    /// fields in declaration order. Amend records use presence bytes followed by
    /// fixed-width price and quantity fields, so their records are fixed-size too.
    /// A 4-byte FNV-1a checksum over the record bytes closes each record.
    fn encode_into(&self, output: &mut [u8]) -> usize {
        let len = {
            let mut writer = BinaryWriter::new(output);
            match self.event {
                Event::New(order) => {
                    writer.u8(1);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(order.id);
                    writer.u8(match order.side {
                        crate::Side::Buy => 0,
                        crate::Side::Sell => 1,
                    });
                    writer.i64(order.price.get());
                    writer.u64(order.quantity.get());
                }
                Event::NewStop(order) => {
                    writer.u8(5);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(order.id);
                    writer.u8(match order.side {
                        crate::Side::Buy => 0,
                        crate::Side::Sell => 1,
                    });
                    writer.i64(order.stop_price.get());
                    writer.i64(order.limit_price.get());
                    writer.u64(order.quantity.get());
                }
                Event::StopTriggered { order_id } => {
                    writer.u8(6);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(order_id);
                }
                Event::Trade(trade) => {
                    writer.u8(2);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(trade.maker_id);
                    writer.u64(trade.taker_id);
                    writer.i64(trade.price.get());
                    writer.u64(trade.quantity.get());
                }
                Event::Cancel { order_id } => {
                    writer.u8(3);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(order_id);
                }
                Event::Amend {
                    order_id,
                    new_price,
                    new_quantity,
                } => {
                    writer.u8(4);
                    writer.u64(self.sequence);
                    writer.u128(self.time);
                    writer.u64(order_id);
                    writer.u8(u8::from(new_price.is_some()));
                    writer.i64(new_price.map_or(0, Price::get));
                    writer.u8(u8::from(new_quantity.is_some()));
                    writer.u64(new_quantity.map_or(0, Quantity::get));
                }
            }
            writer.len()
        };
        let checksum = record_checksum(&output[..len]);
        output[len..len + 4].copy_from_slice(&checksum.to_le_bytes());
        len + 4
    }
}

struct BinaryWriter<'a> {
    output: &'a mut [u8],
    offset: usize,
}

impl<'a> BinaryWriter<'a> {
    fn new(output: &'a mut [u8]) -> Self {
        Self { output, offset: 0 }
    }

    fn len(&self) -> usize {
        self.offset
    }

    fn bytes(&mut self, bytes: &[u8]) {
        let end = self.offset + bytes.len();
        self.output[self.offset..end].copy_from_slice(bytes);
        self.offset = end;
    }

    fn u8(&mut self, value: u8) {
        self.bytes(&[value]);
    }

    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }

    fn u128(&mut self, value: u128) {
        self.bytes(&value.to_le_bytes());
    }

    fn i64(&mut self, value: i64) {
        self.bytes(&value.to_le_bytes());
    }
}

impl Display for TimedEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {:?}", self.time, self.event)
    }
}

// Send so an OrderBook can move to a dedicated matching thread
pub trait Observer: Send {
    fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn Error>>;

    /// Drain events queued before this call and flush the sink, without
    /// closing the observer: it stays usable after a successful flush.
    /// The first failure wins; built-in observers are fail-stop after
    /// one, so later `log`/`flush`/`finish` report that same error.
    /// The default suits synchronous observers with nothing queued;
    /// observers with a queue must override it with a real barrier.
    fn flush(&mut self) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    /// Close the observer, drain queued events and report write/flush failures.
    /// Built-in observers support repeated calls. Drop is best-effort only.
    fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}

pub struct ConsoleLogger {
    worker: Worker<TimedEvent>,
}

impl ConsoleLogger {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Default for ConsoleLogger {
    fn default() -> Self {
        Self {
            worker: Worker::with_state(
                (),
                move |_, event| writeln!(io::stdout().lock(), "[ConsoleLogger] {event}"),
                |_| io::stdout().lock().flush(),
            ),
        }
    }
}

impl Observer for ConsoleLogger {
    fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn Error>> {
        self.worker.send(*event)?;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Box<dyn Error>> {
        self.worker.flush()?;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        self.worker.shutdown()?;
        Ok(())
    }
}

// TODO maybe upgrade to multicast eventually for more complicated observers?
pub struct MultiObserver<const NUM_OBSERVERS: usize> {
    observers: [Box<dyn Observer>; NUM_OBSERVERS],
    // First failure; fail-stop so a later log cannot reach only
    // the children that are still healthy.
    failure: Option<String>,
}

impl<const NUM: usize> MultiObserver<NUM> {
    pub fn new(observers: [Box<dyn Observer>; NUM]) -> Self {
        Self {
            observers,
            failure: None,
        }
    }

    fn record(&mut self, error: Box<dyn Error>) -> Box<dyn Error> {
        self.failure.get_or_insert_with(|| error.to_string());
        error
    }
}

impl<const NUM: usize> Observer for MultiObserver<NUM> {
    fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn Error>> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone().into());
        }
        // Deliver to every child even if one fails, so healthy
        // children stay complete up to the failure; then fail-stop.
        let mut first_error = None;
        for observer in &mut self.observers {
            if let Err(error) = observer.log(event) {
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(self.record(error)),
            None => Ok(()),
        }
    }

    fn flush(&mut self) -> Result<(), Box<dyn Error>> {
        // Flush every child even if one fails, so healthy queues
        // still drain; the first failure wins.
        let mut first_error = None;
        for observer in &mut self.observers {
            if let Err(error) = observer.flush() {
                first_error.get_or_insert(error);
            }
        }
        match (self.failure.clone(), first_error) {
            (Some(failure), _) => Err(failure.into()),
            (None, Some(error)) => Err(self.record(error)),
            (None, None) => Ok(()),
        }
    }

    fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        let mut first_error = None;
        for observer in &mut self.observers {
            if let Err(error) = observer.finish() {
                first_error.get_or_insert(error);
            }
        }
        match (self.failure.clone(), first_error) {
            (Some(failure), _) => Err(failure.into()),
            (None, Some(error)) => Err(self.record(error)),
            (None, None) => Ok(()),
        }
    }
}

pub trait FileObserver: Observer {}

pub struct BufferedFileObserver {
    worker: Worker<TimedEvent>,
}

struct BufferedFileState {
    writer: BufWriter<File>,
    header_written: bool,
}

impl BufferedFileObserver {
    pub const DEFAULT_BUFFER_SIZE: usize = 8 * 1024;
    pub fn with_capacity(file: File, buffer_size: usize) -> Self {
        let state = BufferedFileState {
            writer: BufWriter::with_capacity(buffer_size, file),
            header_written: false,
        };
        let mut output = [0; TimedEvent::MAX_BINARY_LEN];
        let worker = Worker::with_state(
            state,
            move |state, event: TimedEvent| {
                if !state.header_written {
                    state.writer.write_all(&log_header())?;
                    state.header_written = true;
                }
                let len = event.encode_into(&mut output);
                state.writer.write_all(&output[..len])
            },
            |state| state.writer.flush(),
        );

        Self { worker }
    }

    pub fn new(file: File) -> Self {
        Self::with_capacity(file, Self::DEFAULT_BUFFER_SIZE)
    }
}

impl Observer for BufferedFileObserver {
    fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn Error>> {
        self.worker.send(*event)?;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Box<dyn Error>> {
        self.worker.flush()?;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        self.worker.shutdown()?;
        Ok(())
    }
}

impl FileObserver for BufferedFileObserver {}
//Will be append only, so we can memory map chunk by chunk
pub struct MemoryMappedFileObserver {
    worker: Worker<TimedEvent>,
    file: File,
    // needed to truncate the file correctly at the end
    total_file_size: Arc<AtomicUsize>,
}

struct MemoryMappedFileObserverState {
    mmap: MmapMut,
    file: File,
    offset: usize,
    total_file_size: Arc<AtomicUsize>,
}

impl Observer for MemoryMappedFileObserver {
    fn log(&mut self, event: &TimedEvent) -> Result<(), Box<dyn Error>> {
        self.worker.send(*event)?;
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Box<dyn Error>> {
        // No truncation here: the file stays at grown capacity and
        // later events keep appending; finish truncates to the
        // logical length the flush hook publishes.
        self.worker.flush()?;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), Box<dyn Error>> {
        // always truncate to the logical length, even if the worker
        // errored; the first error wins
        let shutdown = self.worker.shutdown();
        let truncate = self.file.set_len(
            self.total_file_size
                .load(std::sync::atomic::Ordering::Acquire) as u64,
        );
        shutdown?;
        truncate?;
        Ok(())
    }
}

impl FileObserver for MemoryMappedFileObserver {}
impl MemoryMappedFileObserverState {
    fn ensure_capacity(&mut self, required_size: usize) -> io::Result<()> {
        if required_size <= self.mmap.len() {
            return Ok(());
        }

        let new_size = required_size.max(
            self.mmap
                .len()
                .checked_add(self.mmap.len() / 2)
                .ok_or_else(|| {
                    std::io::Error::other("memory-mapped log grew beyond addressable capacity")
                })?,
        );
        self.file.set_len(new_size as u64)?;
        self.mmap = unsafe { MmapOptions::new().len(new_size).map_mut(&self.file)? };
        Ok(())
    }
}

impl Drop for MemoryMappedFileObserver {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

impl MemoryMappedFileObserver {
    /// Overwrites the file. The caller must ensure no other handle or process
    /// modifies or truncates it until this observer is dropped.
    pub fn new(file: File, initial_size: usize) -> Result<Self, Box<dyn Error>> {
        if initial_size == 0 {
            return Err("memory-mapped file observer requires a non-zero initial size".into());
        }
        file.set_len(initial_size as u64)?;
        // SAFETY: the caller must not modify or truncate the backing file while
        // this observer owns it; the worker exclusively owns the mapping.
        let mmap = unsafe { MmapOptions::default().len(initial_size).map_mut(&file) }?;

        let total_file_size = Arc::new(AtomicUsize::new(0));
        let state = MemoryMappedFileObserverState {
            mmap,
            file: file.try_clone()?,
            offset: 0,
            total_file_size: Arc::clone(&total_file_size),
        };

        let worker = Worker::with_state(
            state,
            |st, event: TimedEvent| {
                let len = event.binary_len();
                let header = if st.offset == 0 { LOG_HEADER_LEN } else { 0 };
                let required_size = st
                    .offset
                    .checked_add(header)
                    .and_then(|offset| offset.checked_add(len))
                    .ok_or_else(|| io::Error::other("memory-mapped log size overflow"))?;
                st.ensure_capacity(required_size)?;
                if header > 0 {
                    st.mmap[st.offset..st.offset + LOG_HEADER_LEN].copy_from_slice(&log_header());
                }
                event.encode_into(&mut st.mmap[st.offset + header..required_size]);
                st.offset = required_size;
                Ok(())
            },
            |st| {
                // record the logical length before flushing, so a flush
                // failure still truncates to it instead of zero
                st.total_file_size
                    .store(st.offset, std::sync::atomic::Ordering::Release);
                st.mmap.flush()
            },
        );
        Ok(Self {
            worker,
            file,
            total_file_size,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Side, StopLimitOrder};
    use std::fs::{self, OpenOptions};

    fn temp_path(label: &str) -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "replay-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    #[test]
    fn file_observers_write_identical_complete_streams() {
        let buffered_path = temp_path("buffered");
        let mmap_path = temp_path("mmap");
        let mut buffered =
            BufferedFileObserver::with_capacity(File::create(&buffered_path).unwrap(), 17);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&mmap_path)
            .unwrap();
        let mut mmap = MemoryMappedFileObserver::new(file, 1).unwrap();
        let price = Price::new(123).unwrap();
        let events = [
            Event::New(LimitOrder {
                id: 1,
                side: Side::Buy,
                price,
                quantity: Quantity::new(7).unwrap(),
            }),
            Event::New(LimitOrder {
                id: 2,
                side: Side::Sell,
                price,
                quantity: Quantity::new(3).unwrap(),
            }),
            Event::Trade(Trade {
                maker_id: 1,
                taker_id: 2,
                price,
                quantity: Quantity::new(3).unwrap(),
            }),
            Event::NewStop(StopLimitOrder {
                id: 3,
                side: Side::Buy,
                stop_price: price,
                limit_price: price,
                quantity: Quantity::new(2).unwrap(),
            }),
            Event::StopTriggered { order_id: 3 },
            Event::Cancel { order_id: 1 },
            Event::Amend {
                order_id: 2,
                new_price: None,
                new_quantity: None,
            },
            Event::Amend {
                order_id: 2,
                new_price: Some(price),
                new_quantity: Some(Quantity::new(4).unwrap()),
            },
        ];
        let mut expected = log_header().to_vec();
        let mut sequence = 0;
        for time in 0..1000 {
            for event in events {
                let event = TimedEvent {
                    event,
                    sequence,
                    time,
                };
                sequence += 1;
                buffered.log(&event).unwrap();
                mmap.log(&event).unwrap();
                let mut output = [0; TimedEvent::MAX_BINARY_LEN];
                let len = event.encode_into(&mut output);
                assert_eq!(len, event.binary_len());
                expected.extend_from_slice(&output[..len]);
            }
        }
        buffered.finish().unwrap();
        mmap.finish().unwrap();
        buffered.finish().unwrap();
        mmap.finish().unwrap();
        assert!(buffered.log(&Event::Cancel { order_id: 9 }.into()).is_err());
        assert!(mmap.log(&Event::Cancel { order_id: 9 }.into()).is_err());
        assert_eq!(fs::read(&buffered_path).unwrap(), expected);
        assert_eq!(fs::read(&mmap_path).unwrap(), expected);
        drop(buffered);
        drop(mmap);
        fs::remove_file(buffered_path).unwrap();
        fs::remove_file(mmap_path).unwrap();
    }

    #[test]
    fn binary_records_have_stable_tags_and_little_endian_fields() {
        let event = TimedEvent {
            time: 5,
            sequence: 3,
            event: Event::New(LimitOrder {
                id: 9,
                side: Side::Sell,
                price: Price::new(123).unwrap(),
                quantity: Quantity::new(7).unwrap(),
            }),
        };
        let mut output = [0; TimedEvent::MAX_BINARY_LEN];
        assert_eq!(event.encode_into(&mut output), 54);
        let mut expected = vec![1];
        expected.extend_from_slice(&3_u64.to_le_bytes());
        expected.extend_from_slice(&5_u128.to_le_bytes());
        expected.extend_from_slice(&9_u64.to_le_bytes());
        expected.push(1);
        expected.extend_from_slice(&123_i64.to_le_bytes());
        expected.extend_from_slice(&7_u64.to_le_bytes());
        expected.extend_from_slice(&record_checksum(&expected).to_le_bytes());
        assert_eq!(&output[..54], expected);
    }

    #[test]
    fn buffered_observer_reports_flush_errors() {
        let path = temp_path("readonly");
        File::create(&path).unwrap();
        let mut observer = BufferedFileObserver::new(File::open(&path).unwrap());
        observer.log(&Event::Cancel { order_id: 1 }.into()).unwrap();
        assert!(observer.finish().is_err());
        drop(observer);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn empty_observers_produce_empty_files() {
        let path = temp_path("empty");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let mut observer = MemoryMappedFileObserver::new(file, 64).unwrap();
        observer.finish().unwrap();
        assert!(fs::read(&path).unwrap().is_empty());
        drop(observer);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn memory_mapped_observer_grows_the_backing_file() {
        let path = std::env::temp_dir().join(format!(
            "replay-mmap-observer-{}-{}.log",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();

        {
            let mut observer = MemoryMappedFileObserver::new(file, 16).unwrap();
            let event: TimedEvent = Event::New(LimitOrder {
                id: 1,
                side: Side::Buy,
                price: Price::new(100).unwrap(),
                quantity: Quantity::new(1).unwrap(),
            })
            .into();
            observer.log(&event).unwrap();
        }

        let contents = fs::read(&path).unwrap();
        assert_eq!(contents.len(), 60);
        assert_eq!(&contents[..4], LOG_MAGIC);
        assert!(fs::metadata(&path).unwrap().len() > 16);
        fs::remove_file(path).unwrap();
    }

    // an observer whose worker fails, over a file grown past the
    // logical length, as ensure_capacity leaves it mid-stream
    fn failing_mmap_observer(
        label: &str,
        worker: Worker<TimedEvent>,
    ) -> (std::path::PathBuf, MemoryMappedFileObserver) {
        let path = temp_path(label);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.set_len(4096).unwrap();
        let observer = MemoryMappedFileObserver {
            worker,
            file,
            total_file_size: Arc::new(AtomicUsize::new(60)),
        };
        (path, observer)
    }

    #[test]
    fn mmap_finish_truncates_after_worker_error() {
        let worker = Worker::with_state(
            (),
            |_, _: TimedEvent| Err(io::Error::other("write failed")),
            |_| Ok(()),
        );
        let (path, mut observer) = failing_mmap_observer("mmap-worker-error", worker);
        observer.log(&Event::Cancel { order_id: 1 }.into()).unwrap();
        let error = observer.finish().unwrap_err();
        assert_eq!(error.to_string(), "write failed");
        assert_eq!(fs::metadata(&path).unwrap().len(), 60);
        // repeated finish and Drop retry the cached failure but stay truncated
        assert!(observer.finish().is_err());
        drop(observer);
        assert_eq!(fs::metadata(&path).unwrap().len(), 60);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn mmap_finish_truncates_after_flush_error() {
        let worker = Worker::with_state(
            (),
            |_, _: TimedEvent| Ok(()),
            |_| Err(io::Error::other("flush failed")),
        );
        let (path, mut observer) = failing_mmap_observer("mmap-flush-error", worker);
        let error = observer.finish().unwrap_err();
        assert_eq!(error.to_string(), "flush failed");
        assert_eq!(fs::metadata(&path).unwrap().len(), 60);
        drop(observer);
        assert_eq!(fs::metadata(&path).unwrap().len(), 60);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn mmap_drop_truncates_after_worker_error() {
        let worker = Worker::with_state(
            (),
            |_, _: TimedEvent| Ok(()),
            |_| Err(io::Error::other("flush failed")),
        );
        let (path, observer) = failing_mmap_observer("mmap-drop-error", worker);
        drop(observer);
        assert_eq!(fs::metadata(&path).unwrap().len(), 60);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn mmap_finish_reports_truncate_error_only_when_alone() {
        // read-only handle makes set_len fail
        let path = temp_path("mmap-truncate-error");
        File::create(&path).unwrap().set_len(4096).unwrap();
        let mut observer = MemoryMappedFileObserver {
            worker: Worker::with_state((), |_, _: TimedEvent| Ok(()), |_| Ok(())),
            file: File::open(&path).unwrap(),
            total_file_size: Arc::new(AtomicUsize::new(60)),
        };
        assert!(observer.finish().is_err());
        drop(observer);

        // a worker error still wins over the truncate error
        let mut observer = MemoryMappedFileObserver {
            worker: Worker::with_state(
                (),
                |_, _: TimedEvent| Ok(()),
                |_| Err(io::Error::other("flush failed")),
            ),
            file: File::open(&path).unwrap(),
            total_file_size: Arc::new(AtomicUsize::new(60)),
        };
        assert_eq!(observer.finish().unwrap_err().to_string(), "flush failed");
        drop(observer);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn file_observers_flush_mid_stream_and_continue() {
        let buffered_path = temp_path("buffered-flush");
        let mmap_path = temp_path("mmap-flush");
        let mut buffered = BufferedFileObserver::new(File::create(&buffered_path).unwrap());
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&mmap_path)
            .unwrap();
        let mut mmap = MemoryMappedFileObserver::new(file, 4096).unwrap();
        let event = |sequence| TimedEvent {
            event: Event::New(LimitOrder {
                id: sequence + 1,
                side: Side::Buy,
                price: Price::new(100).unwrap(),
                quantity: Quantity::new(1).unwrap(),
            }),
            sequence,
            time: 5,
        };

        // Flushing before any event is a no-op barrier.
        buffered.flush().unwrap();
        mmap.flush().unwrap();
        assert!(fs::read(&buffered_path).unwrap().is_empty());

        buffered.log(&event(0)).unwrap();
        mmap.log(&event(0)).unwrap();
        buffered.flush().unwrap();
        mmap.flush().unwrap();
        // Buffered bytes reached the file; mmap flushed without
        // truncating its grown capacity away.
        let buffered_bytes = fs::read(&buffered_path).unwrap();
        assert_eq!(buffered_bytes.len(), LOG_HEADER_LEN + 54);
        let mmap_bytes = fs::read(&mmap_path).unwrap();
        assert_eq!(mmap_bytes.len(), 4096);
        assert_eq!(&mmap_bytes[..buffered_bytes.len()], buffered_bytes);

        // Both stay usable after a successful flush.
        buffered.log(&event(1)).unwrap();
        mmap.log(&event(1)).unwrap();
        buffered.flush().unwrap();
        mmap.flush().unwrap();
        let buffered_bytes = fs::read(&buffered_path).unwrap();
        assert_eq!(buffered_bytes.len(), LOG_HEADER_LEN + 2 * 54);
        assert_eq!(
            &fs::read(&mmap_path).unwrap()[..buffered_bytes.len()],
            buffered_bytes
        );

        buffered.finish().unwrap();
        mmap.finish().unwrap();
        assert_eq!(fs::read(&mmap_path).unwrap(), buffered_bytes);
        // Flush after finish reports the drained outcome.
        buffered.flush().unwrap();
        mmap.flush().unwrap();
        drop(buffered);
        drop(mmap);
        fs::remove_file(buffered_path).unwrap();
        fs::remove_file(mmap_path).unwrap();
    }

    #[test]
    fn buffered_flush_error_mid_session_is_fail_stop() {
        let path = temp_path("readonly-flush");
        File::create(&path).unwrap();
        let mut observer = BufferedFileObserver::new(File::open(&path).unwrap());
        observer.log(&Event::Cancel { order_id: 1 }.into()).unwrap();
        let error = observer.flush().unwrap_err().to_string();
        assert_eq!(
            observer
                .log(&Event::Cancel { order_id: 2 }.into())
                .unwrap_err()
                .to_string(),
            error
        );
        assert_eq!(observer.flush().unwrap_err().to_string(), error);
        assert_eq!(observer.finish().unwrap_err().to_string(), error);
        drop(observer);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn multi_flush_drains_every_child_and_first_error_wins() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counter {
            logs: Arc<AtomicUsize>,
            flushes: Arc<AtomicUsize>,
            finishes: Arc<AtomicUsize>,
        }
        impl Observer for Counter {
            fn log(&mut self, _: &TimedEvent) -> Result<(), Box<dyn Error>> {
                self.logs.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            fn flush(&mut self) -> Result<(), Box<dyn Error>> {
                self.flushes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            fn finish(&mut self) -> Result<(), Box<dyn Error>> {
                self.finishes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }
        struct FailingFlush(&'static str);
        impl Observer for FailingFlush {
            fn log(&mut self, _: &TimedEvent) -> Result<(), Box<dyn Error>> {
                Ok(())
            }
            fn flush(&mut self) -> Result<(), Box<dyn Error>> {
                Err(io::Error::other(self.0).into())
            }
            fn finish(&mut self) -> Result<(), Box<dyn Error>> {
                Err(io::Error::other("finish failed").into())
            }
        }

        let logs = Arc::new(AtomicUsize::new(0));
        let flushes = Arc::new(AtomicUsize::new(0));
        let finishes = Arc::new(AtomicUsize::new(0));
        let mut multi = MultiObserver::new([
            Box::new(FailingFlush("first flush failed")) as Box<dyn Observer>,
            Box::new(Counter {
                logs: Arc::clone(&logs),
                flushes: Arc::clone(&flushes),
                finishes: Arc::clone(&finishes),
            }),
            Box::new(FailingFlush("second flush failed")),
        ]);
        multi.log(&Event::Cancel { order_id: 1 }.into()).unwrap();
        assert_eq!(multi.flush().unwrap_err().to_string(), "first flush failed");
        // The healthy child drained despite the earlier failure.
        assert_eq!(flushes.load(Ordering::Relaxed), 1);
        // Fail-stop: no partial fan-out after the failure.
        assert_eq!(
            multi
                .log(&Event::Cancel { order_id: 2 }.into())
                .unwrap_err()
                .to_string(),
            "first flush failed"
        );
        assert_eq!(logs.load(Ordering::Relaxed), 1);
        assert_eq!(multi.flush().unwrap_err().to_string(), "first flush failed");
        assert_eq!(
            multi.finish().unwrap_err().to_string(),
            "first flush failed"
        );
        assert_eq!(finishes.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn multi_log_failure_is_latched_and_fail_stop() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Counts {
            logs: AtomicUsize,
            flushes: AtomicUsize,
            finishes: AtomicUsize,
        }
        struct Counter(Arc<Counts>);
        impl Observer for Counter {
            fn log(&mut self, _: &TimedEvent) -> Result<(), Box<dyn Error>> {
                self.0.logs.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            fn flush(&mut self) -> Result<(), Box<dyn Error>> {
                self.0.flushes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            fn finish(&mut self) -> Result<(), Box<dyn Error>> {
                self.0.finishes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }
        struct FailingLog {
            message: &'static str,
            attempts: Arc<AtomicUsize>,
        }
        impl Observer for FailingLog {
            fn log(&mut self, _: &TimedEvent) -> Result<(), Box<dyn Error>> {
                self.attempts.fetch_add(1, Ordering::Relaxed);
                Err(io::Error::other(self.message).into())
            }
        }

        let before = Arc::new(Counts::default());
        let after = Arc::new(Counts::default());
        let first_attempts = Arc::new(AtomicUsize::new(0));
        let second_attempts = Arc::new(AtomicUsize::new(0));
        let mut multi = MultiObserver::new([
            Box::new(Counter(Arc::clone(&before))) as Box<dyn Observer>,
            Box::new(FailingLog {
                message: "first log failed",
                attempts: Arc::clone(&first_attempts),
            }),
            Box::new(FailingLog {
                message: "second log failed",
                attempts: Arc::clone(&second_attempts),
            }),
            Box::new(Counter(Arc::clone(&after))),
        ]);

        // Every child is attempted; the first failure wins and the
        // healthy children each receive the event exactly once.
        assert_eq!(
            multi
                .log(&Event::Cancel { order_id: 1 }.into())
                .unwrap_err()
                .to_string(),
            "first log failed"
        );
        assert_eq!(before.logs.load(Ordering::Relaxed), 1);
        assert_eq!(after.logs.load(Ordering::Relaxed), 1);
        assert_eq!(first_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(second_attempts.load(Ordering::Relaxed), 1);

        // Fail-stop: later logs report the latched error without
        // re-delivering to any child.
        assert_eq!(
            multi
                .log(&Event::Cancel { order_id: 2 }.into())
                .unwrap_err()
                .to_string(),
            "first log failed"
        );
        assert_eq!(before.logs.load(Ordering::Relaxed), 1);
        assert_eq!(after.logs.load(Ordering::Relaxed), 1);
        assert_eq!(first_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(second_attempts.load(Ordering::Relaxed), 1);

        // Flush/finish still drain and close healthy children, but
        // report the latched log failure.
        assert_eq!(multi.flush().unwrap_err().to_string(), "first log failed");
        assert_eq!(before.flushes.load(Ordering::Relaxed), 1);
        assert_eq!(after.flushes.load(Ordering::Relaxed), 1);
        assert_eq!(multi.finish().unwrap_err().to_string(), "first log failed");
        assert_eq!(before.finishes.load(Ordering::Relaxed), 1);
        assert_eq!(after.finishes.load(Ordering::Relaxed), 1);
    }
}
