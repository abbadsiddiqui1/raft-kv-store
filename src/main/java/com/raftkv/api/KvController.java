package com.raftkv.api;

import com.raftkv.raft.CommandCodec;
import com.raftkv.raft.RaftNode;
import com.raftkv.raft.RaftNodeConfig;
import com.raftkv.store.KeyValueStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Client-facing REST API. Reads are served directly from this node's local
 * KeyValueStore — cheap, but only guaranteed fresh on the leader; a follower
 * that hasn't yet received/applied the latest committed entries can serve a
 * slightly stale read (documented tradeoff, not an oversight — true
 * linearizable reads would need a read-index/lease mechanism, out of scope
 * for this project). Writes must go through Raft consensus: only the
 * current leader accepts them, and a write isn't acknowledged to the client
 * until a majority of the cluster has durably stored it.
 */
@RestController
@RequestMapping("/kv")
public class KvController {

    private final KeyValueStore store;
    private final RaftNodeConfig raftNodeConfig;

    public KvController(KeyValueStore store, RaftNodeConfig raftNodeConfig) {
        this.store = store;
        this.raftNodeConfig = raftNodeConfig;
    }

    @GetMapping("/{key}")
    public ResponseEntity<?> get(@PathVariable String key) {
        return store.get(key)
                .map(value -> ResponseEntity.ok(Map.of("key", key, "value", value)))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).build());
    }

    @PutMapping("/{key}")
    public ResponseEntity<?> put(@PathVariable String key, @RequestBody Map<String, String> body) {
        String value = body.get("value");
        if (value == null) {
            return ResponseEntity.badRequest().body(Map.of("error", "\"value\" is required"));
        }
        RaftNode.ProposeResult result = raftNodeConfig.node().propose(CommandCodec.encodeSet(key, value));
        return toResponse(result, () -> ResponseEntity.ok(Map.of("key", key, "value", value)));
    }

    @DeleteMapping("/{key}")
    public ResponseEntity<?> delete(@PathVariable String key) {
        RaftNode.ProposeResult result = raftNodeConfig.node().propose(CommandCodec.encodeDelete(key));
        return toResponse(result, () -> ResponseEntity.noContent().build());
    }

    private ResponseEntity<?> toResponse(RaftNode.ProposeResult result, java.util.function.Supplier<ResponseEntity<?>> onSuccess) {
        if (!result.isLeader()) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("error", "not leader", "leaderId", result.leaderId() == null ? "" : result.leaderId()));
        }
        if (!result.success()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "failed to replicate to a majority within timeout"));
        }
        return onSuccess.get();
    }
}
