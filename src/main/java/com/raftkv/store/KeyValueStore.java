package com.raftkv.store;

import com.raftkv.raft.CommandCodec;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The in-memory KV state machine. As of Milestone 3, this class has no
 * durability of its own — durability now comes entirely from RaftNode's
 * replicated log (RaftLog + CommitIndexStore). This class's only job is to
 * apply already-committed commands to an in-memory map, either as they
 * commit live or when RaftNode replays its persisted log on startup.
 *
 * (Milestone 1 gave this class its own WriteAheadLog for single-node
 * durability, which made sense before there was any replication. Once
 * Raft's log became the real source of truth, keeping a second WAL here
 * would just be two logs disagreeing about what "durable" means — so it
 * was removed rather than kept as unused/duplicate machinery.)
 */
@Component
public class KeyValueStore {

    private final ConcurrentHashMap<String, String> data = new ConcurrentHashMap<>();

    public Optional<String> get(String key) {
        return Optional.ofNullable(data.get(key));
    }

    public void applySet(String key, String value) {
        data.put(key, value);
    }

    public void applyDelete(String key) {
        data.remove(key);
    }

    /** Parses a command from the Raft log (see CommandCodec) and applies it. */
    public void applyCommand(String command) {
        CommandCodec.Command decoded = CommandCodec.decode(command);
        switch (decoded.op()) {
            case "SET" -> applySet(decoded.key(), decoded.value());
            case "DEL" -> applyDelete(decoded.key());
            default -> throw new IllegalArgumentException("Unknown command: " + command);
        }
    }

    public int size() {
        return data.size();
    }
}
