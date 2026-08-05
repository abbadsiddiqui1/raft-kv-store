package com.raftkv.raft;

import com.raftkv.store.KeyValueStore;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Shared helper for spinning up an in-process multi-node Raft cluster in tests. */
final class RaftClusterTestSupport {

    private RaftClusterTestSupport() {}

    record TestNode(RaftNode raft, KeyValueStore store) {}

    static List<TestNode> startCluster(int size, int basePort, Path dataDir,
                                        long minTimeoutMs, long maxTimeoutMs, long heartbeatMs) throws IOException {
        List<PeerAddress> allPeers = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            allPeers.add(new PeerAddress("node" + i, "localhost", basePort + i));
        }

        List<TestNode> started = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            String selfId = "node" + i;
            List<PeerAddress> peersForThisNode = allPeers.stream()
                    .filter(p -> !p.id().equals(selfId))
                    .toList();
            KeyValueStore store = new KeyValueStore();
            RaftNode node = new RaftNode(selfId, basePort + i, peersForThisNode,
                    minTimeoutMs, maxTimeoutMs, heartbeatMs, dataDir, store);
            node.start();
            started.add(new TestNode(node, store));
        }
        return started;
    }

    /** Rebuilds the peer list a node with id `excludeId` would have had in a cluster of `size` nodes starting at `basePort`. */
    static List<PeerAddress> peersExcept(int size, int basePort, String excludeId) {
        List<PeerAddress> peers = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            String id = "node" + i;
            if (!id.equals(excludeId)) peers.add(new PeerAddress(id, "localhost", basePort + i));
        }
        return peers;
    }

    static void awaitTrue(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).as("condition became true within %dms", timeoutMs).isTrue();
    }
}
