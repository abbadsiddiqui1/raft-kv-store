# Load Test Results

Measured with `scripts/load_test.py` (pure Python stdlib, no dependencies)
against a real 3-node cluster running on localhost — 3 separate JVM
processes, real gRPC calls, real fsyncs to disk, not simulated.

```
python3 scripts/load_test.py --leader localhost:8091 --follower localhost:8090 \
    --writes 500 --reads 3000 --concurrency 20
```

## Results

| Operation | Concurrency | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|---|
| **Write** (through leader, full Raft consensus) | 1 | 42.1 ops/sec | 24.9 ms | 26.1 ms | 26.8 ms |
| **Write** (through leader, full Raft consensus) | 10 | 73.1 ops/sec | 135.4 ms | 153.3 ms | 157.4 ms |
| **Write** (through leader, full Raft consensus) | 20 | 78.3 ops/sec | 255.1 ms | 264.8 ms | 291.6 ms |
| **Read** (leader, local map lookup) | 20 | 5596.7 ops/sec | 3.2 ms | 6.4 ms | 8.5 ms |
| **Read** (follower, local map lookup) | 20 | 5313.4 ops/sec | 3.5 ms | 6.6 ms | 8.4 ms |

## Analysis

**Reads are ~70x faster than writes, and that gap is expected, not a bug.**
A read never touches Raft at all — `KvController.get()` reads straight from
the local `ConcurrentHashMap`, so it's essentially free (single-digit
milliseconds, dominated by HTTP/JVM overhead more than any real work).
A write goes through the entire consensus pipeline: append to the leader's
durable log (1 fsync), replicate to both followers over gRPC, each
follower appends to its own durable log (1 more fsync each), the leader
waits for majority acknowledgment, then persists the new `commitIndex`
(1 more fsync) before finally applying the entry and responding to the
client. That's 3+ fsyncs and 2 network round trips minimum, on the
critical path of every single write — which is exactly the cost of Raft's
actual safety guarantee (a write survives losing any minority of the
cluster), not incidental overhead.

**Read throughput and latency are nearly identical on the leader vs. a
follower**, which makes sense given both just do the same local map lookup
— this is the concrete evidence behind the "reads aren't linearizable, but
they're cheap and fast from any node" tradeoff documented in
`CONSISTENCY.md`.

**Write throughput plateaus around ~75-80 ops/sec regardless of added
client concurrency, while per-request latency keeps growing** (24.9ms →
135.4ms → 255.1ms p50 as concurrency goes 1 → 10 → 20). That pattern — flat
throughput, growing latency — is the signature of a serialization
bottleneck, not a saturated resource. The cause here is architectural, not
incidental: every `propose()` call and every RPC response handler in
`RaftNode` runs inside a single `synchronized(this)` block, so all writes
are fully serialized through one lock regardless of how many clients are
sending them concurrently. Extra concurrent writers past that point just
queue up waiting for the lock rather than making real progress in
parallel — which is exactly why added concurrency shows up entirely as
extra *latency*, not extra *throughput*.

This was a deliberate simplicity-over-performance tradeoff from the start
(see `RaftNode`'s class Javadoc: "rather than inventing a custom threading
model, every read/write of currentTerm, votedFor, role, the log, and
commitIndex is guarded by the same lock") — correct and easy to reason
about, at the cost of not exploiting available concurrency. A production
system would look at batching multiple pending writes into a single
`AppendEntries` round trip, and/or narrowing the lock's scope so that
independent writes' network I/O can overlap even though the final commit
decision still needs to be serialized. Explicitly out of scope here since
Milestone 6 is about *measuring and understanding* performance
characteristics, not optimizing them — but worth naming precisely, since
"where's the bottleneck and why" is exactly what a systems interviewer
would ask next.

## Reproducing this

```bash
# terminal 1-3: start a 3-node cluster (see README's "Running a 3-node cluster" section)
python3 scripts/load_test.py --leader localhost:<leader-port> --follower localhost:<follower-port>
```
