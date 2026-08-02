package com.raftkv.wal;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class WriteAheadLogTest {

    @Test
    void replaysSetsAndDeletesInOrder(@org.junit.jupiter.api.io.TempDir Path tmp) throws IOException {
        Path logFile = tmp.resolve("node1.wal");

        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.appendSet("a", "1");
            wal.appendSet("b", "2");
            wal.appendSet("a", "updated");
            wal.appendDelete("b");
        }

        Map<String, String> replayed = new LinkedHashMap<>();
        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.replay(replayed::put, replayed::remove);
        }

        assertThat(replayed).containsExactly(Map.entry("a", "updated"));
    }

    @Test
    void handlesKeysAndValuesWithSpacesAndNewlines(@org.junit.jupiter.api.io.TempDir Path tmp) throws IOException {
        Path logFile = tmp.resolve("node1.wal");
        String trickyKey = "key with spaces";
        String trickyValue = "value\nwith\nnewlines and spaces";

        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.appendSet(trickyKey, trickyValue);
        }

        Map<String, String> replayed = new LinkedHashMap<>();
        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.replay(replayed::put, replayed::remove);
        }

        assertThat(replayed).containsEntry(trickyKey, trickyValue);
    }

    @Test
    void survivesReopenAcrossMultipleAppendSessions(@org.junit.jupiter.api.io.TempDir Path tmp) throws IOException {
        Path logFile = tmp.resolve("node1.wal");

        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.appendSet("x", "1");
        }
        // simulate process restart: reopen and append more
        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.appendSet("y", "2");
        }

        Map<String, String> replayed = new LinkedHashMap<>();
        try (WriteAheadLog wal = new WriteAheadLog(logFile)) {
            wal.replay(replayed::put, replayed::remove);
        }

        assertThat(replayed).containsExactly(Map.entry("x", "1"), Map.entry("y", "2"));
    }
}
