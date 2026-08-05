# raft-kv-store

A distributed key-value store in Java 21, with a from-scratch implementation of
the Raft consensus protocol (leader election, log replication, crash recovery)
and a gRPC/Protobuf transport layer for inter-node RPCs.

**Status: work in progress.** See `PLAN.md` for the full design and
week-by-week milestone breakdown.

## Current state (Milestone 2)

- [x] Single-node KV store (`GET/PUT/DELETE /kv/{key}`) via Spring Boot REST
- [x] Write-ahead log with fsync-on-write durability and crash-recovery replay
- [x] Protobuf schema defined for the Raft `RequestVote`/`AppendEntries` RPCs
- [x] Multi-node leader election over real gRPC calls: randomized election
      timeouts, majority voting, heartbeats, and automatic failover when the
      leader dies — verified with 3 real separate processes on localhost
      *and* 3 real separate Docker containers (killed the leader's container
      outright and watched the survivors elect a new one within seconds)
- [ ] Log replication — actually shipping KV writes to followers (Milestone 3)
- [ ] Deeper chaos testing (network partitions, not just process/container
      kills) (Milestone 5)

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
leader immediately since it has no one to vote against.

## Running a 3-node cluster with Docker Compose

```bash
docker compose up -d      # builds + starts 3 containers: node0, node1, node2
curl localhost:8090/raft/status   # REST ports 8090/8091/8092 map to the 3 nodes
curl localhost:8091/raft/status
curl localhost:8092/raft/status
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

`RaftElectionTest` spins up 3 real `RaftNode` instances (real gRPC servers on
localhost, different ports) in-process and proves: (1) exactly one leader
gets elected, and (2) killing the leader causes the survivors to elect a new
one with a higher term.
