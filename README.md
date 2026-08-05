# raft-kv-store

A distributed key-value store in Java 21, with a from-scratch implementation of
the Raft consensus protocol (leader election, log replication, crash recovery)
and a gRPC/Protobuf transport layer for inter-node RPCs.

![Failover demo](docs/failover-demo.gif)

*A real 3-node cluster: write through the leader, read it back from a node
never written to directly (proving real replication), force-kill the
leader, watch the survivors elect a new one and confirm the data survived.
Recorded with `scripts/failover_demo.sh` — see
[docs/failover-demo.cast](docs/failover-demo.cast) for the higher-fidelity
[asciinema](https://asciinema.org) recording.*

**Status: work in progress.** See `PLAN.md` for the full design and
week-by-week milestone breakdown. See **[ARCHITECTURE.md](ARCHITECTURE.md)**
for diagrams of the cluster topology, internal components, and the write
path, and **[LOAD_TEST.md](LOAD_TEST.md)** for measured throughput/latency
numbers with analysis of where the overhead actually comes from.

## Current state (Milestone 6)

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
- [x] Client requests route to the leader (`409` + the real leader's id if
      you hit a follower), crash recovery is proven via integration tests
      and live kill/restart demos — Milestone 4's "v1 done" bar, reached as
      a side effect of how Milestones 2–3 were built rather than needing
      separate work.
- [x] **Network partition chaos testing** — the scenario a plain process
      kill doesn't cover: a leader that's still alive and still *believes*
      it's in charge, cut off from a majority that's moved on without it
      (the actual "split brain" danger Raft's quorum rule exists to
      prevent). Verified two ways: `RaftPartitionTest` (in-process, using a
      `blockPeer`/`unblockPeer` fault-injection hook), and live in Docker
      using a **real** OS-level `docker network disconnect` on the leader's
      container — confirmed the isolated leader correctly refuses to commit
      anything, the majority side elects a new leader and keeps working
      without it, and once reconnected the old leader steps down and
      reconciles to the new leader's history. See **[CONSISTENCY.md](CONSISTENCY.md)**
      for the full writeup, including a real operational finding from that
      live demo about gRPC's channel reconnection backoff affecting
      recovery *time* (not safety) after a healed partition.
- [x] **Load testing, architecture diagrams, and a recorded failover
      demo.** Measured real throughput/latency (`scripts/load_test.py`,
      pure stdlib, no dependencies) against a live 3-node cluster: reads
      hit ~5,600 ops/sec at ~3ms p50 (local map lookup, no consensus);
      writes hit ~75-80 ops/sec at 25-255ms depending on concurrency —
      full analysis, including *why* write throughput plateaus regardless
      of added concurrency (a single-lock serialization point, named
      precisely), in **[LOAD_TEST.md](LOAD_TEST.md)**. Diagrams (topology,
      internal components, write-path sequence) in
      **[ARCHITECTURE.md](ARCHITECTURE.md)**, rendered with Mermaid so
      they display natively on GitHub. The GIF above is a real recorded
      run of `scripts/failover_demo.sh`, not a mockup.
- [ ] Log compaction / snapshotting, dynamic membership changes (stretch,
      not required for the core project)

### Known, deliberate simplifications — see CONSISTENCY.md for the full list

The short version: reads aren't linearizable (a follower a few ms behind on
replication can serve a very slightly stale read — a documented tradeoff,
not an oversight), there's no log compaction (the log grows forever), and
cluster membership is fixed at startup (no adding/removing nodes live).
None of these affect the core safety guarantees; see
**[CONSISTENCY.md](CONSISTENCY.md)** for exactly what is and isn't
guaranteed, and how each guarantee was actually verified.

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

Watch failover happen for real (a hard kill — the container is just gone):
```bash
docker kill swe-node1-1   # or whichever container the status calls show as LEADER
sleep 5
curl localhost:8090/raft/status   # a new leader should be elected, term incremented
```

Watch a **network partition** instead (the container stays alive and still
thinks it's leader — the more dangerous, more realistic failure mode):
```bash
docker network disconnect swe_default swe-node1-1   # whichever container is LEADER
docker exec swe-node1-1 curl -s localhost:8080/raft/status   # still says LEADER — it can't know otherwise
docker exec swe-node1-1 curl -X PUT localhost:8080/kv/x -d '{"value":"y"}' -H 'Content-Type: application/json'
# ^ correctly fails: {"error":"failed to replicate to a majority within timeout"}
curl localhost:8090/raft/status   # a surviving node — should show a NEW leader elected

# heal it — the --alias flag matters, see CONSISTENCY.md/troubleshooting note below
docker network connect --alias node1 swe_default swe-node1-1
```

> **Note:** reconnecting with plain `docker network connect` (no `--alias`)
> drops the Compose-assigned hostname alias, so the rest of the cluster
> can't resolve that container's name anymore — always pass
> `--alias <service-name>` when reconnecting. This was discovered live
> while building this project; see `CONSISTENCY.md` for the full story,
> including what it revealed about gRPC's reconnection backoff.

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
- `RaftPartitionTest` — Milestone 5's chaos test: isolates the leader from
  the rest of the cluster (both directions, symmetrically, via a
  `blockPeer`/`unblockPeer` fault-injection hook), proving it can't commit
  anything while cut off, that the majority side elects a new leader and
  keeps making progress without it, and that everything reconciles onto one
  consistent history once the partition heals.

## Scripts

- `scripts/load_test.py` — throughput/latency benchmark against a live
  cluster. No dependencies beyond `python3` itself. See
  [LOAD_TEST.md](LOAD_TEST.md) for a full run's results and analysis.
  ```bash
  python3 scripts/load_test.py --leader localhost:<port> --follower localhost:<port>
  ```
- `scripts/failover_demo.sh` — the exact scripted sequence recorded into
  the GIF at the top of this README: start a 3-node cluster, write through
  the leader, read from a follower, force-kill the leader, confirm
  failover and that no data was lost.
  ```bash
  bash scripts/failover_demo.sh
  # to re-record it yourself:
  asciinema rec --command "bash scripts/failover_demo.sh" docs/failover-demo.cast --overwrite
  agg docs/failover-demo.cast docs/failover-demo.gif
  ```
