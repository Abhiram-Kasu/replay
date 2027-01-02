# Matching and logging design

The engine uses signed integer price ticks validated as strictly positive at
submission. No floating-point arithmetic participates in matching. Incoming orders
walk the best opposite price and fill its queue front. A partially filled maker
remains at the front. A fully filled maker is removed from both the order index
and the price queue; empty levels disappear. A cancelled order is removed from its
queue without changing the priority of its peers.

Price lookup is O(log L) for L levels. Order lookup uses a BTreeMap, O(log N).
Cancellation also scans the level queue, O(K) for K orders at that price. Best
bid/ask quantities are summed on request in O(K), using u128. The seen-ID set grows
with every accepted order throughout the session. These are deliberate reference
engine choices; benchmark evidence should drive changes.

## Binary log format (version 1)

All integers are little endian. Every file starts with a 6-byte header: magic
`RPLY` then `version: u16` (currently 1). Files without the header are legacy
unversioned logs and are rejected by the decoder, as are other versions. A
file with only the header, or an empty file, decodes to zero records. There
is no padding, record count, or checksum.

Every record starts with `tag: u8`, then an engine sequence number (`u64`,
starting at 0 and incrementing by one per published event), then a UNIX
wall-clock timestamp in nanoseconds (`u128`). Record sizes include this
25-byte prefix.

| Tag | Event | Payload in wire order | Total bytes |
| --- | --- | --- | ---: |
| 1 | New | id u64, side u8 (0 buy / 1 sell), price i64, quantity u64 | 50 |
| 2 | Trade | maker_id u64, taker_id u64, price i64, quantity u64 | 57 |
| 3 | Cancel | order_id u64 | 33 |
| 4 | Amend (reserved) | order_id u64, has_price u8, price i64, has_quantity u8, quantity u64 | 51 |

Amend presence bytes are 0 or 1. Absent values occupy their full field width and
are encoded as zero. The engine does not emit Amend. Console output is readable
text; file output is binary.

## Ownership, completion, and errors

Events are timestamped on the engine thread before dispatch. MultiObserver sends
the identical TimedEvent to each child. Each channel preserves publication order;
wall-clock timestamps are neither a monotonic clock nor a unique ordering key.
Workers have exclusive ownership of BufWriter or MmapMut; there is no mmap lock
on the matching path. The mapping grows by 1.5x, or enough for the next record.

`Observer::log` acknowledges enqueueing, not persistence. `Observer::flush` is a
barrier on the same FIFO channel: every event queued before it is processed and
the sink flushed (buffered writer to the OS, mmap map flush without truncating
the grown file, console to stdout) before it returns, and the observer stays
usable after success. `OrderBook::flush` exposes that barrier mid-session.
`Observer::finish` closes the channel, drains the queue, joins the worker, and
reports its first write/flush error. Finalization is attempted even after a
write or flush error, and the first failure wins: after one, built-in observers
are fail-stop and later log/flush/finish calls report that error, as do later
book commands. MultiObserver logs to, flushes, and finishes every child even
if one fails, latching the first failure so later events are not partially
fanned out. Successful mmap completion flushes the
map, publishes its logical size once, and truncates the backing file after the
mapping is dropped. Repeated completion calls are supported; logging after
completion returns an error. Drop joins workers but cannot report errors.

`OrderBook::finish` consumes the book and completes its observer. An error detected
while publishing is returned as `BookError::ObserverFailure`; subsequent commands
return that failure. A failed command may already have modified the book. Other
observers in a fan-out may already have received an event when one fails.
Do not retry the command as though it was rejected before execution.

The buffered writer flushes userspace buffers to the OS. Mmap calls map flush;
neither path provides a transactional, crash-consistent journal or a common
fsync-level durability guarantee. On failure, files may be incomplete, and failed
mmap output may retain unused capacity. Channels are unbounded, so a slow observer
can consume growing memory. Exclusive access to mmap files is required: another
process/handle must not modify or truncate a mapped backing file.

## Verified replay

The version 1 format supports verified replay (`src/replay.rs`). The decoder
is fallible: it rejects legacy files, unsupported versions, truncated records,
unknown tags, invalid sides and prices, and sequence gaps. Replay re-executes
the logged commands (New, Cancel) against a fresh book; logged trades are
outputs, checked against the trades replay produces rather than re-applied.
The rebuilt book is compared with the live book through `OrderBook::digest`,
an FNV-1a hash over resting orders in canonical order (bids then asks, each
in ascending price and FIFO queue order). `replay::verify` performs the whole
check and reports a digest mismatch as an error.

Amend priority rules should be implemented and replay-tested after this
contract. These extensions are intentionally separate from the current resume
claims.
