package com.raftkv.raft;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class RaftLogTest {

    @Test
    void appendedEntriesAreRetrievableByIndex(@TempDir Path tmp) throws IOException {
        RaftLog log = new RaftLog(tmp.resolve("node1.raftlog"));

        log.append(new RaftLogEntry(1, 1, "SET a 1"));
        log.append(new RaftLogEntry(1, 2, "SET b 2"));

        assertThat(log.lastIndex()).isEqualTo(2);
        assertThat(log.lastTerm()).isEqualTo(1);
        assertThat(log.get(1)).contains(new RaftLogEntry(1, 1, "SET a 1"));
        assertThat(log.get(2)).contains(new RaftLogEntry(1, 2, "SET b 2"));
        assertThat(log.get(3)).isEmpty();
    }

    @Test
    void survivesReopenAcrossProcessRestart(@TempDir Path tmp) throws IOException {
        Path path = tmp.resolve("node1.raftlog");

        RaftLog original = new RaftLog(path);
        original.append(new RaftLogEntry(1, 1, "SET a 1"));
        original.append(new RaftLogEntry(2, 2, "SET b 2"));

        RaftLog reopened = new RaftLog(path); // simulates a fresh process reading the same file
        assertThat(reopened.lastIndex()).isEqualTo(2);
        assertThat(reopened.get(2)).contains(new RaftLogEntry(2, 2, "SET b 2"));
    }

    @Test
    void truncateFromDiscardsConflictingTailAndPersistsTheDiscard(@TempDir Path tmp) throws IOException {
        Path path = tmp.resolve("node1.raftlog");
        RaftLog log = new RaftLog(path);
        log.append(new RaftLogEntry(1, 1, "SET a 1"));
        log.append(new RaftLogEntry(1, 2, "SET b 2"));
        log.append(new RaftLogEntry(1, 3, "SET c 3")); // this term-1 entry turns out to be wrong

        log.truncateFrom(3);
        log.append(new RaftLogEntry(2, 3, "SET c 999")); // replaced by a term-2 leader's version

        assertThat(log.lastIndex()).isEqualTo(3);
        assertThat(log.get(3)).contains(new RaftLogEntry(2, 3, "SET c 999"));

        // The truncation must be durable too, not just an in-memory change.
        RaftLog reopened = new RaftLog(path);
        assertThat(reopened.lastIndex()).isEqualTo(3);
        assertThat(reopened.get(3)).contains(new RaftLogEntry(2, 3, "SET c 999"));
    }

    @Test
    void entriesFromReturnsCorrectSublist(@TempDir Path tmp) throws IOException {
        RaftLog log = new RaftLog(tmp.resolve("node1.raftlog"));
        log.append(new RaftLogEntry(1, 1, "a"));
        log.append(new RaftLogEntry(1, 2, "b"));
        log.append(new RaftLogEntry(1, 3, "c"));

        assertThat(log.entriesFrom(2)).extracting(RaftLogEntry::command).containsExactly("b", "c");
        assertThat(log.entriesFrom(4)).isEmpty();
    }

    @Test
    void termAtReturnsZeroForIndexZeroSentinel(@TempDir Path tmp) throws IOException {
        RaftLog log = new RaftLog(tmp.resolve("node1.raftlog"));
        assertThat(log.termAt(0)).isEqualTo(0);
    }
}
