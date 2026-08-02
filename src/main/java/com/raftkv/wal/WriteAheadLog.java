package com.raftkv.wal;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Append-only log of KV operations. Every accepted write is fsynced to disk
 * before being applied to the in-memory store, so a crashed node can replay
 * its log on restart and end up in the same state it was in before the crash.
 *
 * Line format: "SET <base64(key)> <base64(value)>" or "DEL <base64(key)>" —
 * values are base64-encoded so keys/values containing spaces or newlines
 * can't corrupt the line-oriented format.
 */
public class WriteAheadLog implements AutoCloseable {

    private final Path path;
    private final RandomAccessFile file;
    private final FileChannel channel;

    public WriteAheadLog(Path path) throws IOException {
        this.path = path;
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        this.file = new RandomAccessFile(path.toFile(), "rw");
        this.channel = file.getChannel();
        this.channel.position(this.file.length());
    }

    public synchronized void appendSet(String key, String value) throws IOException {
        writeLine("SET " + encode(key) + " " + encode(value));
    }

    public synchronized void appendDelete(String key) throws IOException {
        writeLine("DEL " + encode(key));
    }

    private void writeLine(String line) throws IOException {
        byte[] bytes = (line + "\n").getBytes(StandardCharsets.UTF_8);
        file.write(bytes);
        channel.force(true); // fsync — durability before returning to the caller
    }

    /** Replays every entry in the log, in order, against the given store. */
    public void replay(java.util.function.BiConsumer<String, String> onSet,
                        java.util.function.Consumer<String> onDelete) throws IOException {
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        for (String line : lines) {
            if (line.isBlank()) continue;
            String[] parts = line.split(" ", 3);
            switch (parts[0]) {
                case "SET" -> onSet.accept(decode(parts[1]), decode(parts[2]));
                case "DEL" -> onDelete.accept(decode(parts[1]));
                default -> throw new IOException("Corrupt WAL line: " + line);
            }
        }
    }

    private static String encode(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        channel.close();
        file.close();
    }
}
