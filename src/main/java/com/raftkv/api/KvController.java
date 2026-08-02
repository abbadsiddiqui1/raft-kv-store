package com.raftkv.api;

import com.raftkv.store.KeyValueStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.Map;

/**
 * Client-facing REST API. Milestone 1: talks directly to the local
 * KeyValueStore. Once Raft is wired in, non-leader nodes will redirect
 * writes to the current leader instead of applying them locally.
 */
@RestController
@RequestMapping("/kv")
public class KvController {

    private final KeyValueStore store;

    public KvController(KeyValueStore store) {
        this.store = store;
    }

    @GetMapping("/{key}")
    public ResponseEntity<?> get(@PathVariable String key) {
        return store.get(key)
                .map(value -> ResponseEntity.ok(Map.of("key", key, "value", value)))
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND).build());
    }

    @PutMapping("/{key}")
    public ResponseEntity<?> put(@PathVariable String key, @RequestBody Map<String, String> body) throws IOException {
        String value = body.get("value");
        if (value == null) {
            return ResponseEntity.badRequest().body(Map.of("error", "\"value\" is required"));
        }
        store.set(key, value);
        return ResponseEntity.ok(Map.of("key", key, "value", value));
    }

    @DeleteMapping("/{key}")
    public ResponseEntity<?> delete(@PathVariable String key) throws IOException {
        store.delete(key);
        return ResponseEntity.noContent().build();
    }
}
