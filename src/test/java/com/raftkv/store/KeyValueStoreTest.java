package com.raftkv.store;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class KeyValueStoreTest {

    @Test
    void setAndGetRoundTrip(@TempDir Path tmp) throws IOException {
        KeyValueStore store = new KeyValueStore(tmp.toString(), "node1");
        store.set("k", "v");

        assertThat(store.get("k")).contains("v");
    }

    @Test
    void deleteRemovesKey(@TempDir Path tmp) throws IOException {
        KeyValueStore store = new KeyValueStore(tmp.toString(), "node1");
        store.set("k", "v");
        store.delete("k");

        assertThat(store.get("k")).isEmpty();
    }

    @Test
    void getMissingKeyReturnsEmpty(@TempDir Path tmp) throws IOException {
        KeyValueStore store = new KeyValueStore(tmp.toString(), "node1");

        assertThat(store.get("missing")).isEmpty();
    }

    /**
     * This is the crash-recovery guarantee milestone 1 requires: a new
     * KeyValueStore instance pointed at the same data dir (simulating a
     * process restart after a crash) must replay the WAL and end up in the
     * same state as before the "crash".
     */
    @Test
    void recoversStateFromWalAfterSimulatedCrash(@TempDir Path tmp) throws IOException {
        KeyValueStore before = new KeyValueStore(tmp.toString(), "node1");
        before.set("a", "1");
        before.set("b", "2");
        before.set("a", "1-updated");
        before.delete("b");
        // no explicit shutdown() call — simulates an unclean crash; the WAL
        // was still fsynced on every write, so nothing should be lost.

        KeyValueStore afterRestart = new KeyValueStore(tmp.toString(), "node1");
        afterRestart.replayOnStartup();

        assertThat(afterRestart.get("a")).contains("1-updated");
        assertThat(afterRestart.get("b")).isEmpty();
        assertThat(afterRestart.size()).isEqualTo(1);
    }
}
