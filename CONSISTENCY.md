# Consistency Guarantees

This document describes exactly what raft-kv-store does and does not
guarantee, and what was actually verified (by test and by live demo) rather
than just assumed.

## What IS guaranteed

**A write acknowledged as successful to the client will survive any single
node failure, including the leader's.** Once `PUT`/`DELETE` returns success,
the write has been durably stored (fsynced to disk) on a majority of the
cluster. Since any future leader must itself be elected by a majority, and
any two majorities of the same cluster must overlap by at least one node,
every future leader is guaranteed to include at least one node that has
that write. This is the actual mathematical guarantee Raft provides — not
"probably survives," but "provably survives any minority failure."

**A write that was never acknowledged (timed out, or the leader died before
reaching a majority) may be silently lost — and that's correct, not a bug.**
The client sees this as a failure (`503`/timeout), never as a false success.
Verified directly: in `RaftPartitionTest` and live in Docker, a write
attempted against an isolated leader correctly returns failure and never
appears on any node, ever, even after the cluster heals.

**Split-brain is prevented.** If the network partitions such that the
current leader is cut off from a majority, that leader cannot commit new
writes — it can never reach the majority quorum required, so
`maybeAdvanceCommitIndex` can never succeed for it. It may continue to
*believe* it's the leader (it has no way to learn otherwise while cut off),
but that belief is harmless: an unreachable "leader" that can't commit
anything is functionally equivalent to a leader that's down. Verified live
in Docker: physically disconnected a leader's container from the network
with `docker network disconnect` (not just killed it — it kept running),
confirmed it correctly rejected writes with `{"error":"failed to replicate
to a majority within timeout"}`, confirmed the surviving majority elected a
new leader and kept accepting writes without it, then reconnected the old
leader and confirmed it stepped down and reconciled to the new leader's
history — including correctly never acquiring the write it had rejected
while isolated.

**A crashed-and-restarted node recovers safely, in two stages.** First, on
construction, it replays only log entries up to its own last known-durable
`commitIndex` (persisted separately in `CommitIndexStore` — see that class's
Javadoc for why just replaying the whole log on restart would be unsafe).
Second, once it reconnects, normal replication catches it up on anything it
missed while it was down. Verified in `RaftReplicationTest` and live: killed
a follower, wrote more data while it was down, restarted it, and confirmed
it recovered its exact pre-crash state from disk *before* even reconnecting,
then caught up on the rest afterward.

## What is NOT guaranteed (deliberate scope decisions, not oversights)

**Reads are not linearizable.** `GET` reads directly from whichever node you
hit, without confirming that node has applied every entry a client might
expect it to have seen. The leader is always maximally fresh; a follower
that's a few milliseconds behind on replication can serve a very slightly
stale read. Real linearizable reads need a read-index or lease mechanism
(the leader confirming its own leadership with a majority before answering
a read) — out of scope here to stay focused on the core consensus/
replication mechanics that this project exists to demonstrate.

**Recovery time after a healed partition is not bounded by the heartbeat
interval alone.** This was an actual finding from the live Docker
partition demo, not a theoretical concern: when a node has been
unreachable for a while, gRPC's client channel enters an increasing
**exponential backoff** before retrying a failed connection (observed gaps
between retry attempts growing roughly 1s → 2s → 4s → 7s → 13s → 28s → 44s
→ 70s in the actual logs). So while Raft's *safety* properties hold
immediately once connectivity is restored, the *time* for a node to
actually notice and reconcile can be longer than the ~500ms heartbeat
interval would suggest — bounded by gRPC's channel-level retry schedule,
not by the Raft protocol itself. This is a client-library operational
characteristic, not a correctness gap: no data was ever at risk during that
window, only how quickly the stale node's local view corrected itself.

**No log compaction / snapshotting.** The log grows forever; a
long-running cluster with heavy write volume would eventually accumulate
an unbounded log file per node. Real systems periodically snapshot the
state machine and discard the log entries that produced it. Explicitly
scoped out as a stretch goal (see `PLAN.md`), not required for the core
consensus/replication story this project demonstrates.

**No dynamic cluster membership changes.** The peer list is fixed at
startup via config. Adding/removing nodes from a live cluster safely (without
briefly allowing two disjoint majorities to exist) needs a specific joint-
consensus protocol Raft defines separately — also explicitly scoped out as
a stretch goal.

## How this was verified

Every claim above was checked at least two ways: an automated test
(`RaftElectionTest`, `RaftReplicationTest`, `RaftPartitionTest`,
`RaftLogTest` — 16 tests total, `mvn test`) and a live, physically real
demonstration (separate OS processes and/or separate Docker containers,
with real `kill -9` / `docker kill` / `docker network disconnect` — see
`README.md` for the exact commands). Nothing here is claimed on the basis
of "the algorithm should do this" without having actually watched it happen.
