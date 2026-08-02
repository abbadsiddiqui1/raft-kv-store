# raft-kv-store

A distributed key-value store in Java 21, with a from-scratch implementation of
the Raft consensus protocol (leader election, log replication, crash recovery)
and a gRPC/Protobuf transport layer for inter-node RPCs.

**Status: work in progress.** See `PLAN.md` for the full design and
week-by-week milestone breakdown.

## Current state (Milestone 1)

- [x] Single-node KV store (`GET/PUT/DELETE /kv/{key}`) via Spring Boot REST
- [x] Write-ahead log with fsync-on-write durability and crash-recovery replay
- [x] Protobuf schema defined for the Raft `RequestVote`/`AppendEntries` RPCs
- [ ] Multi-node leader election (Milestone 2)
- [ ] Log replication (Milestone 3)
- [ ] Chaos testing / failover (Milestone 5)

## Running locally

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@21   # Apple Silicon; /usr/local/... on Intel
mvn spring-boot:run
```

Then:
```bash
curl -X PUT localhost:8080/kv/foo -H 'Content-Type: application/json' -d '{"value":"bar"}'
curl localhost:8080/kv/foo
curl -X DELETE localhost:8080/kv/foo
```

## Running tests

```bash
mvn test
```
