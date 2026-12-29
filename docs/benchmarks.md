# Benchmark methodology

```bash
cargo bench --bench observers
cargo bench --bench matching
cargo bench --bench replay
# Compile and exercise each workload once, without collecting timings:
cargo bench --bench observers --bench matching --bench replay -- --test
```

Criterion 0.5 uses release optimization, 100 samples, a 3-second warm-up, and a
5-second target measurement period (extended when needed for sample collection).
Reports live in `target/criterion`. The reported intervals describe benchmark
batch timing estimates, not per-order p50/p99 latency.

## Observer pipeline

Each iteration submits 10,000 deterministic crossing pairs: one sell and one buy
at 100 ticks, one lot each, with unique IDs. It produces 20,000 New events and
10,000 Trades (1,570,006 binary bytes). The no-observer case is the matching
baseline. Throughput is **crossing pairs per second**, each with one execution;
orders/sec is twice that value, and event records/sec is three times that value.

File creation/opening and deletion are outside the timed region. Every iteration
uses a unique temporary file and `BatchSize::PerIteration`, avoiding shared-path
truncation and limiting the number of open files. Observer construction, channel
operations, timestamping, encoding, matching, worker completion, flush, mmap final
truncation, and book destruction are timed. Buffered output uses an 8 KiB buffer;
mmap starts at 1 MiB and grows because the output exceeds that capacity.

These results measure completion of the asynchronous pipeline, not just enqueue
speed. The buffered path has no fsync guarantee, so comparisons do not imply
equivalent physical-disk durability. OS caching, storage, thread scheduling, and
machine load materially affect results. Console output is exercised by the demo
but excluded from timings because terminal performance dominates it.

## Matching engine

All workloads run without observers. Rest inserts 10,000 unit orders across 100
bid levels (prices 100–199 ticks) and includes book destruction. Cancel starts
with that book prepared outside timing and cancels IDs in arrival order, then
destroys the empty book. Sweeps start with 10,000 resting makers across 100 levels,
then submit one crossing 10,000-lot taker, generating 10,000 fills. Sweep timing
includes book destruction; Criterion drops the returned fill vector outside the
timed region. These batch workloads are not individual order latency measurements.

## Replay / recovery

Log generation happens once, outside the timed region; each iteration replays
the in-memory bytes, including decode, re-execution, output verification, and
destruction of the rebuilt book. Both workloads log 30,000 records, so
throughput is records/sec. Crossing pairs submit 10,000 sell/buy pairs at 100
ticks (20,000 New records, 10,000 Trades, book ends empty). Rest/cancel rests
15,000 unit bids across 100 levels, then cancels them in arrival order (15,000
New and 15,000 Cancel records, no trades).

## Representative run

Measured on 2026-11-11, Apple M3 Pro, 18 GiB RAM, macOS 27.0.1, rustc 1.95.0
(59807616e), default release profile, using:

```bash
cargo bench --bench observers --bench matching
```

The table below reports Criterion point estimates and 95% confidence intervals
for one batch. Compare runs on the same machine and session. These are local
measurements, not throughput guarantees or evidence that mmap is faster.

| Workload | Time / batch | 95% interval |
| --- | ---: | ---: |
| Crossing pairs, no observer | 1.419 ms | 1.413–1.424 ms |
| Crossing pairs, buffered file | 3.178 ms | 3.159–3.197 ms |
| Crossing pairs, mmap file | 4.316 ms | 4.282–4.366 ms |
| Rest 10,000 orders | 0.985 ms | 0.973–0.997 ms |
| Cancel 10,000 orders | 0.366 ms | 0.365–0.367 ms |
| Sweep 10,000 asks | 0.779 ms | 0.773–0.785 ms |
| Sweep 10,000 bids | 1.000 ms | 0.990–1.011 ms |

In this run, buffered output took about 2.24× the no-observer batch time;
mmap output took about 3.04×. Mmap was slower than buffered output for this
workload. The extra costs include timestamping, queueing, encoding, and completion,
not just the underlying file writes.

For Instruments on macOS, run `./scripts/profile_mmap.sh`. The script passes
`--bench memory_mapped_file` to the Criterion executable so it collects the full
workload. Disable “Separate by Thread” to aggregate short-lived workers and inspect
Self Weight rather than the inclusive `panic::catch_unwind` wrapper.
