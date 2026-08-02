package com.raftkv.store;

import com.raftkv.wal.WriteAheadLog;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory KV state machine, backed by a write-ahead log for crash recovery.
 * Milestone 1 scope: single node, no replication yet — every write goes
 * straight to the WAL and the map. Once Raft is wired in (milestone 3), writes
 * will only reach here after being committed via the replicated log.
 */
@Component
public class KeyValueStore {

    private final ConcurrentHashMap<String, String> data = new ConcurrentHashMap<>();
    private final WriteAheadLog wal;

    public KeyValueStore(@Value("${raftkv.data-dir:./data}") String dataDir,
                          @Value("${raftkv.node-id:node}") String nodeId) throws IOException {
        this.wal = new WriteAheadLog(Path.of(dataDir, nodeId + ".wal"));
    }

    @PostConstruct
    void replayOnStartup() throws IOException {
        wal.replay(data::put, data::remove);
    }

    public Optional<String> get(String key) {
        return Optional.ofNullable(data.get(key));
    }

    public synchronized void set(String key, String value) throws IOException {
        wal.appendSet(key, value);
        data.put(key, value);
    }

    public synchronized void delete(String key) throws IOException {
        wal.appendDelete(key);
        data.remove(key);
    }

    public int size() {
        return data.size();
    }

    @PreDestroy
    void shutdown() throws IOException {
        wal.close();
    }
}
