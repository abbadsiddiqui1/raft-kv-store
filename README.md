# raft-kv-store

A distributed key-value store in Java 21, with a from-scratch implementation of
the Raft consensus protocol (leader election, log replication, crash recovery)
and a gRPC/Protobuf transport layer for inter-node RPCs.

**Status: work in progress.** See `PLAN.md` for the full design and
week-by-week milestone breakdown.

## Current state (Milestone 3)

- [x] Single-node KV store (`GET/PUT/DELETE /kv/{key}`) via Spring Boot REST
- [x] Protobuf schema for the Raft `RequestVote`/`AppendEntries` RPCs
- [x] Multi-node leader election over real gRPC calls: randomized election
      timeouts, majority voting, heartbeats, and automatic failover when the
      leader dies — verified with 3 real separate processes on localhost
      *and* 3 real separate Docker containers (killed the leader's container
      outright and watched the survivors elect a new one within seconds)
- [x] Real log replication: client writes are appended to the leader's
      durable log, shipped to followers via `AppendEntries`, and only
      applied to the KV state machine once a **majority** of the cluster has
      durably stored them. A follower whose log conflicts with the leader's
      gets the conflicting tail truncated and replaced. Vote-granting now
      also enforces the real "candidate's log must be at least as
      up-to-date as mine" safety rule (trivial before Milestone 3, since
      there was no real log to compare yet).
- [x] Crash recovery is now two-layered and durable-log-driven rather than
      state-machine-driven: `commitIndex` is itself persisted, so a
      restarted node safely replays only entries it knows were actually
      committed (never a possibly-uncommitted tail) — then catches up on
      whatever it missed while it was down via normal replication once it
      reconnects. (Milestone 1's simpler `WriteAheadLog`, which gave the KV
      store its own single-node durability, was removed once the Raft log
      became the single real source of truth — keeping both would've meant
      two logs disagreeing about what "durable" means.)
- [ ] Deeper chaos testing (network partitions, not just process/container
      kills) (Milestone 5)
- [ ] Log compaction / snapshotting, dynamic membership changes (stretch,
      not required for the core project)

### A known, deliberate simplification: reads aren't linearizable

`GET` reads straight from whichever node you hit, without confirming that
node's data is fully caught up. The leader is always fresh, but a follower
that's a few milliseconds behind on replication can serve a very slightly
stale read. Real linearizable reads need a read-index or lease mechanism;
this project scopes that out to stay focused on the core consensus/
replication mechanics, and documents the tradeoff here rather than silently
leaving it as a bug.

## Running a single node locally

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@21   # Apple Silicon; /usr/local/... on Intel
mvn spring-boot:run
```

Then:
```bash
curl -X PUT localhost:8080/kv/foo -H 'Content-Type: application/json' -d '{"value":"bar"}'
curl localhost:8080/kv/foo
curl -X DELETE localhost:8080/kv/foo
curl localhost:8080/raft/status   # {"nodeId":"node1","role":"LEADER","term":1,...}
```

With no peers configured (the default), a single node just elects itself
leader immediately (no one to vote against) and every write commits
immediately (a "majority" of a 1-node cluster is just itself).

Writes only work against the current leader — hitting a follower returns
`409 {"error":"not leader","leaderId":"..."}` telling you who to retry
against instead.

## Running a 3-node cluster with Docker Compose

```bash
docker compose up -d      # builds + starts 3 containers: node0, node1, node2
curl localhost:8090/raft/status   # REST ports 8090/8091/8092 map to the 3 nodes
curl localhost:8091/raft/status
curl localhost:8092/raft/status
```

Write through the leader, read it back from a node you never wrote to
(proves real replication, not just local application):
```bash
curl -X PUT localhost:8092/kv/foo -H 'Content-Type: application/json' -d '{"value":"bar"}'  # if node2 is leader
curl localhost:8090/kv/foo   # a different node — should already have "bar"
```

Watch failover happen for real:
```bash
docker kill swe-node1-1   # or whichever container the status calls show as LEADER
sleep 5
curl localhost:8090/raft/status   # a new leader should be elected, term incremented
```

```bash
docker compose down       # tear the cluster down
```

## Running tests

```bash
mvn test
```

- `RaftElectionTest` — 3 real `RaftNode` instances (real gRPC servers on
  localhost, different ports) in-process, proving exactly one leader gets
  elected and that killing it causes a new one to be elected with a higher
  term.
- `RaftLogTest` — the durable log itself: append/reload across a simulated
  restart, and truncating a conflicting tail actually persists the discard.
- `RaftReplicationTest` — the real point of Milestone 3: a write accepted
  by the leader shows up on followers that were never written to directly,
  a write still succeeds with one follower down, proposing on a follower is
  rejected with the real leader's id, and a crashed-then-restarted follower
  first recovers exactly its previously-committed state from disk, then
  catches up on what it missed via replication once it reconnects.
