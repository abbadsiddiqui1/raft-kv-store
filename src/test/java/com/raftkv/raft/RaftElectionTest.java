package com.raftkv.raft;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs 3 real RaftNode instances in one JVM, each with its own gRPC server on
 * localhost, and proves leader election actually happens over real network
 * calls (not simulated). Timeouts are set short so the test runs in a couple
 * of seconds; the real app uses longer, human-watchable timeouts (see
 * application.properties).
 */
class RaftElectionTest {

    private static final int BASE_PORT = 19100;
    private static final long MIN_TIMEOUT_MS = 200;
    private static final long MAX_TIMEOUT_MS = 400;
    private static final long HEARTBEAT_MS = 50;

    private List<RaftNode> nodes = List.of();

    private List<RaftNode> startCluster(int size) throws IOException {
        List<PeerAddress> allPeers = new java.util.ArrayList<>();
        for (int i = 0; i < size; i++) {
            allPeers.add(new PeerAddress("node" + i, "localhost", BASE_PORT + i));
        }

        List<RaftNode> started = new java.util.ArrayList<>();
        for (int i = 0; i < size; i++) {
            String selfId = "node" + i;
            List<PeerAddress> peersForThisNode = allPeers.stream()
                    .filter(p -> !p.id().equals(selfId))
                    .toList();
            RaftNode node = new RaftNode(selfId, BASE_PORT + i, peersForThisNode,
                    MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
            node.start();
            started.add(node);
        }
        this.nodes = started;
        return started;
    }

    @AfterEach
    void tearDown() {
        nodes.forEach(RaftNode::stop);
    }

    private static void awaitTrue(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).as("condition became true within %dms", timeoutMs).isTrue();
    }

    @Test
    void threeNodeClusterElectsExactlyOneLeader() throws Exception {
        List<RaftNode> cluster = startCluster(3);

        awaitTrue(() -> cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).count() == 1, 5000);

        long leaderCount = cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).count();
        long followerCount = cluster.stream().filter(n -> n.getRole() == RaftRole.FOLLOWER).count();
        assertThat(leaderCount).isEqualTo(1);
        assertThat(followerCount).isEqualTo(2);

        // All nodes should agree on who the leader is and what term it is.
        RaftNode leader = cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
        awaitTrue(() -> cluster.stream().allMatch(n -> leader.getSelfId().equals(n.getCurrentLeaderId())), 3000);
        assertThat(cluster).allSatisfy(n -> assertThat(n.getCurrentTerm()).isEqualTo(leader.getCurrentTerm()));
    }

    @Test
    void clusterElectsNewLeaderAfterOldLeaderCrashes() throws Exception {
        List<RaftNode> cluster = startCluster(3);

        awaitTrue(() -> cluster.stream().anyMatch(n -> n.getRole() == RaftRole.LEADER), 5000);
        RaftNode originalLeader = cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
        long originalTerm = originalLeader.getCurrentTerm();

        originalLeader.stop(); // simulate the leader crashing
        List<RaftNode> survivors = cluster.stream().filter(n -> n != originalLeader).toList();

        awaitTrue(() -> survivors.stream().filter(n -> n.getRole() == RaftRole.LEADER).count() == 1, 5000);

        RaftNode newLeader = survivors.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
        assertThat(newLeader.getSelfId()).isNotEqualTo(originalLeader.getSelfId());
        assertThat(newLeader.getCurrentTerm()).isGreaterThan(originalTerm);
    }
}
