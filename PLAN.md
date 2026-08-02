# SWE (Big Tech / Strong Tech) — `raft-kv-store`

## Overview

A distributed key-value store in **Java 21**, with a from-scratch implementation
of the **Raft consensus protocol** (leader election, log replication, crash
recovery) and a **gRPC/Protobuf** transport layer. This is the project for
Big Tech / "strong tech" SWE recruiting: those interviews explicitly probe
systems-design fundamentals — consensus, replication, CAP-theorem tradeoffs,
failure handling — and this project answers "what happens if the leader crashes
mid-write?" from real, working code instead of a whiteboard answer.

Target repo name when built: `raft-kv-store`.

## Tech Stack Decisions

- **Java 21** — matches existing comfort, no new language to learn while also
  learning Raft.
- **gRPC + Protobuf** for inter-node RPC, chosen over raw sockets. Raw sockets
  would burn roughly a week on framing/serialization/versioning with zero
  resume payoff over gRPC, which is a recruiter-recognizable keyword and has a
  small learning curve on top of existing Java experience.
- **Spring Boot REST** for the *client-facing* API only (`GET/PUT/DELETE
  /kv/{key}`) — the inter-node Raft RPCs are gRPC, the human/client-facing API
  is REST. Non-leader nodes redirect (or proxy) client writes to the leader.
- **Docker Compose** for a 5-node cluster — lets chaos tests kill/partition
  real containers instead of simulating failures in-process.
- No C++/Go/Rust assumed — Java only for v1.

## Architecture

```
                 ┌────────────┐   gRPC (RequestVote,      ┌────────────┐
   client ──REST─▶  Node A     │   AppendEntries)          │  Node B    │
                 │ (Leader)    │◀─────────────────────────▶│ (Follower) │
                 └─────┬──────┘                            └────────────┘
                       │                                          ▲
                       │ gRPC                                     │ gRPC
                       ▼                                          │
                 ┌────────────┐                             ┌────────────┐
                 │  Node C     │◀───────────────────────────▶│  Node D/E │
                 │ (Follower)  │                             │ (Follower) │
                 └────────────┘                             └────────────┘

Each node: [REST client API] → [Raft state machine] → [WAL] → [in-memory KV map]
```

- **Raft state machine per node:** Follower / Candidate / Leader states,
  randomized election timeouts (avoid split votes), `RequestVote` and
  `AppendEntries` RPCs, majority-based commit index advancement.
- **Write-ahead log (WAL):** every accepted entry is fsynced to disk before
  being applied, so a crashed node can replay its log on restart.
- **Client API:** REST `PUT/GET/DELETE` hits any node; non-leader nodes
  redirect (HTTP 307 or a `{"leader": "nodeX"}` body) to the current leader.

## Week-by-Week Milestones (6–8 weeks)

1. Single-node KV REST API + WAL persistence; define the Protobuf RPC schemas
   for `RequestVote`/`AppendEntries`.
2. Raft role/term state machine: election timeout + heartbeats. Get 3-node
   leader election working in Docker Compose (no log replication yet).
3. `AppendEntries` log replication: majority commit, apply committed entries
   to the KV state machine.
4. **v1 done (safe stopping point):** client requests route to the leader,
   crash recovery from WAL on restart, integration tests asserting failover
   actually happens.
5. Chaos tests: kill the leader mid-write (`docker stop`), partition the
   network (`docker network disconnect`), fix any safety bugs found, write an
   explicit "consistency guarantees" doc describing what's actually
   guaranteed.
6. Load testing (throughput, p99 latency for reads/writes), architecture
   diagram, a failover demo recording (GIF or asciinema).
7–8. Stretch only, not required for the resume claim: log compaction, dynamic
   cluster membership changes, or a live cluster-state dashboard.

**De-risking note:** full production-grade Raft (log compaction, dynamic
membership, linearizable reads) is a multi-week effort even for experienced
engineers. The hard v1 bar is leader election + log replication + automatic
failover working by week 4 — everything past that is stretch. If time runs
out before week 4, the documented fallback is "primary-backup replication with
heartbeat-based failover," which is still a legitimate, explainable
distributed-systems project to put on a resume.

## Resume Bullets (Draft)

- Implemented a distributed key-value store in Java with a from-scratch Raft
  consensus protocol (leader election, log replication, WAL-based crash
  recovery), achieving automatic leader failover in under 2s across a 5-node
  Docker Compose cluster.
- Built a gRPC/Protobuf replication layer validated by a chaos-testing harness
  that kills leaders and partitions nodes mid-write, asserting CAP-theorem
  safety properties.
- Load-tested the cluster, benchmarking leader vs. follower read latency and
  quantifying failover downtime.

## Why This Works

Systems-design interviews at this tier explicitly probe consensus,
replication, and CAP tradeoffs. This project lets the candidate answer "what
happens if the leader crashes mid-write?" with real, working code and
first-hand chaos-test results, differentiating from applicants whose only
projects are CRUD apps.

## Key Risks & Mitigations

- **Raft correctness bugs** (subtle, easy to get wrong): follow the Raft
  paper's Figure 2 rules strictly; test edge cases explicitly; be honest in
  the README about what is *not* implemented (e.g. no linearizable reads if
  that's cut).
- **Scope creep:** hard v1 gate at week 4 — stretch items are clearly stretch,
  not required for the resume claim.
- **Flaky distributed tests:** deterministic chaos scripts with generous
  timeouts rather than tight race-condition-prone assertions.
- **gRPC setup friction:** budget week 1 for it; keep a documented
  JSON-over-TCP escape hatch in case gRPC tooling eats too much time.
