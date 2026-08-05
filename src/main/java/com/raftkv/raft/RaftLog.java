package com.raftkv.raft;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;

/**
 * The durable, replicated log every Raft node keeps. Entries are 1-indexed
 * (index 0 means "before the log starts", term 0). Unlike Milestone 1's
 * simple append-only WriteAheadLog, this needs two things that log didn't:
 * random access by index (to compare logs during AppendEntries) and
 * truncation (to discard entries that turn out to be wrong when a follower's
 * log conflicts with the leader's).
 */
public class RaftLog {

    private final List<RaftLogEntry> entries = new ArrayList<>(); // entries.get(0) is index 1
    private final Path path;

    public RaftLog(Path path) throws IOException {
        this.path = path;
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        load();
    }

    private void load() throws IOException {
        if (!Files.exists(path)) return;
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] parts = line.split(" ", 3);
            long term = Long.parseLong(parts[0]);
            long index = Long.parseLong(parts[1]);
            String command = new String(Base64.getDecoder().decode(parts[2]), StandardCharsets.UTF_8);
            entries.add(new RaftLogEntry(term, index, command));
        }
    }

    public synchronized long lastIndex() {
        return entries.size();
    }

    public synchronized long lastTerm() {
        return entries.isEmpty() ? 0 : entries.get(entries.size() - 1).term();
    }

    /** 1-indexed. Returns empty if index is 0, negative, or past the end of the log. */
    public synchronized Optional<RaftLogEntry> get(long index) {
        if (index < 1 || index > entries.size()) return Optional.empty();
        return Optional.of(entries.get((int) (index - 1)));
    }

    /** The term of the entry at `index`, or 0 if index is 0 (the "before the log" sentinel). */
    public synchronized long termAt(long index) {
        if (index == 0) return 0;
        return get(index).map(RaftLogEntry::term).orElse(-1L);
    }

    public synchronized List<RaftLogEntry> entriesFrom(long index) {
        if (index > entries.size()) return List.of();
        int start = (int) Math.max(0, index - 1);
        return List.copyOf(entries.subList(start, entries.size()));
    }

    public synchronized void append(RaftLogEntry entry) throws IOException {
        entries.add(entry);
        String line = entry.term() + " " + entry.index() + " " + encode(entry.command()) + "\n";
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.WRITE)) {
            ch.write(java.nio.ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)));
            ch.force(true);
        }
    }

    /** Discards every entry from `index` onward — used when a follower's log conflicts with the leader's. */
    public synchronized void truncateFrom(long index) throws IOException {
        if (index < 1) {
            entries.clear();
        } else if (index <= entries.size()) {
            entries.subList((int) (index - 1), entries.size()).clear();
        }
        rewriteFile();
    }

    private void rewriteFile() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (RaftLogEntry e : entries) {
            sb.append(e.term()).append(' ').append(e.index()).append(' ').append(encode(e.command())).append('\n');
        }
        Files.writeString(path, sb.toString(), StandardCharsets.UTF_8);
        try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
            ch.force(true);
        }
    }

    private static String encode(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }
}
