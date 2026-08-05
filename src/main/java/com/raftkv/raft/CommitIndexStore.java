package com.raftkv.raft;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Durably tracks commitIndex (the highest log entry known to be safely
 * committed). Why this needs its own file: on restart we can't safely just
 * re-apply a node's WHOLE log to the state machine — a follower's log can
 * contain entries near the end that were appended but never actually
 * confirmed by a majority before a crash (e.g. the old leader died before
 * finishing replication). If we blindly applied those, and a new leader
 * later overwrites that uncommitted tail with different entries, our state
 * machine would already have applied operations that never really happened.
 * Persisting commitIndex lets us safely replay only entries 1..commitIndex
 * on startup, which is exactly the set that was actually confirmed durable.
 */
public class CommitIndexStore {

    private final Path path;

    public CommitIndexStore(Path path) throws IOException {
        this.path = path;
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
    }

    public long load() throws IOException {
        if (!Files.exists(path)) return 0;
        String s = Files.readString(path).trim();
        return s.isEmpty() ? 0 : Long.parseLong(s);
    }

    public void save(long commitIndex) throws IOException {
        Files.writeString(path, Long.toString(commitIndex),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
            ch.force(true);
        }
    }
}
