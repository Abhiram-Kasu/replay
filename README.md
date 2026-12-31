# replay

A single-instrument Rust limit order book with deterministic price-time matching,
asynchronous observers, verified event-log replay, and Criterion benchmarks.
Prices use integer ticks; quantities use integer lots. The memory-mapped observer
uses **memmap2**.

[Explore the demo source](https://syrup.abhiram-kasu.workers.dev/r/replay).

```bash
cargo run -- /tmp/replay-demo
```

The demo submits two asks and a crossing buy, checks FIFO fills and cancellation,
and confirms an empty final book. It sends the same six events to console,
buffered-file, and memory-mapped observers, drains the workers, and verifies that
the binary files match (303 bytes). It overwrites `buffered_writer.log` and
`mmap_file_log.log` in the chosen directory; without an argument, it uses `.`.

## Matching rules

- Highest bid / lowest ask executes first; equal prices execute in arrival order.
- Fills execute at the resting maker's price. Partial fills retain queue priority;
  unfilled incoming quantity rests at its limit price.
- Prices and quantities are validated newtypes over `NonZero<i64>` ticks and
  `NonZero<u64>` lots, so non-positive prices and zero quantities are
  unrepresentable. Aggregate level quantities use `u128` to avoid overflow.
- Order IDs cannot be reused, even after execution or cancellation. Invalid
  prices/quantities fail at construction and do not reserve an ID.
- Cancelling a resting order removes its remaining quantity. Unknown, cancelled,
  and fully executed IDs return `UnknownOrderId`.

`BTreeMap` chooses price levels, `VecDeque` preserves FIFO, and a separate order
index supports cancellation. Matching is single-threaded; observer workers never
mutate the book. Identical command order gives identical trades and book state.
Wall-clock event timestamps are metadata and differ between runs.

## Observers

```text
submit / cancel → matching engine → New / Trade / Cancel
                                       ↓ MultiObserver
                         console | buffered file | mmap file
```

Each observer has one worker and an unbounded FIFO channel. The matching thread
queues a copy of the event; each worker owns its writer. A submit publishes `New`
followed by one `Trade` for each fill. Cancel publishes only on success. File
observers share the [binary layout](docs/design.md).

Call `book.flush()?` mid-session to drain queued events and flush observer sinks
without closing them; the book stays usable after a successful flush, and an
asynchronous write error surfaces there instead of at the end. Call
`book.finish()?` to close the observers and check final write/flush errors. Drop
performs best-effort cleanup. A detected observer error stops subsequent commands;
it does not roll back an already applied command. This is a simulation logging pipeline,
not a durable transactional journal. See [failure handling and limits](docs/design.md).

## Validation and measurement

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets -- -D warnings
cargo bench --bench observers
cargo bench --bench matching
cargo bench --bench replay
```

Tests include price/FIFO rules, partial fills, cancellation, validation, large
quantities, 32,000 seeded operations against a flat-list reference model, binary
writer parity through repeated mmap growth, and injected write/flush failures.
CI runs checks and benchmark smoke tests on Linux and macOS.

The observer benchmark compares 10,000 crossing pairs with no observer, buffered
output, and mmap output. Matching benchmarks cover 10,000 resting orders,
cancellations, and sweeps over 100 levels. The replay benchmark measures
verified log recovery (decode, re-execution, and trade checking) in
records/sec. See [methodology and measured results](docs/benchmarks.md).
On macOS, `./scripts/profile_mmap.sh` records the mmap workload in Instruments.

## Scope

The implemented features are the deterministic matching engine, the benchmarked
observer pipeline, and verified event-log replay over the versioned binary log.
Amend is reserved in the binary format but has no engine operation. There are no
instruments, trading sessions, fees, latency model, venue protocols, or production
durability guarantees.
