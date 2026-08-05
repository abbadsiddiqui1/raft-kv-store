package com.raftkv.store;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KeyValueStoreTest {

    @Test
    void applySetThenGetRoundTrip() {
        KeyValueStore store = new KeyValueStore();
        store.applySet("k", "v");

        assertThat(store.get("k")).contains("v");
    }

    @Test
    void applyDeleteRemovesKey() {
        KeyValueStore store = new KeyValueStore();
        store.applySet("k", "v");
        store.applyDelete("k");

        assertThat(store.get("k")).isEmpty();
    }

    @Test
    void getMissingKeyReturnsEmpty() {
        KeyValueStore store = new KeyValueStore();

        assertThat(store.get("missing")).isEmpty();
    }

    @Test
    void applyCommandParsesSetAndDelete() {
        KeyValueStore store = new KeyValueStore();

        store.applyCommand(com.raftkv.raft.CommandCodec.encodeSet("a", "1"));
        assertThat(store.get("a")).contains("1");

        store.applyCommand(com.raftkv.raft.CommandCodec.encodeDelete("a"));
        assertThat(store.get("a")).isEmpty();
    }
}
