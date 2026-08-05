# Architecture

## Cluster topology

Client-facing traffic is REST/HTTP; every node also talks to every other
node over gRPC for the actual Raft consensus protocol. These are
deliberately separate: clients never need to know or care about gRPC, and
the consensus wire format never needs to be human-readable-JSON-friendly.

```mermaid
flowchart TB
    Client([Client])
    Client -- "writes MUST go here:\nPUT/DELETE /kv/{key}" --> N1
    Client -. "reads can go anywhere:\nGET /kv/{key}" .-> N0
    Client -. "reads can go anywhere" .-> N2

    subgraph cluster["3-node cluster — gRPC mesh for Raft consensus"]
        N1["node1 — LEADER"]
        N0["node0 — follower"]
        N2["node2 — follower"]
        N1 <-. "RequestVote /\nAppendEntries" .-> N0
        N1 <-. "RequestVote /\nAppendEntries" .-> N2
        N0 <-. "RequestVote /\nAppendEntries" .-> N2
    end

    style N1 fill:#d4edda,stroke:#28a745,stroke-width:2px
```

## Inside a single node

```mermaid
flowchart TB
    subgraph node["one RaftNode process"]
        REST["KvController\n(REST API)"]
        Status["RaftStatusController\n(/raft/status)"]
        RN["RaftNode\n(role/term state machine,\nelection timer, replication)"]
        Log["RaftLog\n(durable, indexed,\ntruncatable log)"]
        Commit["CommitIndexStore\n(durable commitIndex)"]
        KV["KeyValueStore\n(in-memory map,\napply-only)"]
        GrpcSrv["gRPC server\n(RaftGrpcService)"]
        GrpcClients["gRPC client stubs\n(one per peer)"]
    end

    Peers(("other nodes"))

    REST -- "propose(command)" --> RN
    REST -- "get(key) — direct,\nbypasses Raft" --> KV
    Status --> RN

    RN --> Log
    RN --> Commit
    RN -- "applyCommand()\non commit" --> KV
    RN --> GrpcClients
    GrpcSrv -- "handleRequestVote/\nhandleAppendEntries" --> RN

    GrpcClients <--> Peers
    Peers <--> GrpcSrv
```

## Write path (the interesting part)

This is what actually happens for one `PUT /kv/foo`, and why write latency
is dominated by consensus overhead — see `LOAD_TEST.md` for the measured
numbers this produces.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (RaftNode)
    participant LL as Leader's RaftLog (disk)
    participant F1 as Follower 1
    participant F2 as Follower 2

    C->>L: PUT /kv/foo {value: "bar"}
    L->>LL: append(entry) — fsync
    par replicate to followers
        L->>F1: AppendEntries(entry)
        F1->>F1: append to own log — fsync
        F1-->>L: success
    and
        L->>F2: AppendEntries(entry)
        F2->>F2: append to own log — fsync
        F2-->>L: success
    end
    Note over L: majority now has it (2 of 3)<br/>commitIndex advances
    L->>L: persist commitIndex — fsync
    L->>L: apply to KeyValueStore
    L-->>C: 200 OK
```

If the leader dies at any point before "majority now has it," the client's
request simply times out (`503`) — the write never gets acknowledged, and
it's safe for it to be lost, because it was never confirmed to survive a
failure in the first place. If the leader dies *after* that point, the
write is guaranteed to survive on whichever node becomes the next leader,
because that next leader must itself have been elected by a majority, and
any two majorities of the same cluster always overlap by at least one node.
See `CONSISTENCY.md` for the full guarantees, verified by test and by live
chaos demos, not just asserted.

## Why gRPC/Protobuf for node-to-node, but REST/JSON for clients

Two different audiences, two different needs. Client-facing: humans and
arbitrary HTTP tooling (`curl`, browsers, any language) need to talk to
this API with zero setup — REST/JSON is the obvious, zero-friction choice.
Node-to-node: only this codebase's own nodes ever speak this protocol, so
there's no interoperability requirement pulling toward JSON, and Protobuf's
compact binary encoding plus gRPC's built-in streaming/deadlines/connection
management are a better fit for a high-frequency internal RPC (heartbeats
fire every 500ms per peer) than repeatedly parsing JSON over plain HTTP
would be.
