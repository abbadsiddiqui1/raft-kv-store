package com.raftkv.raft;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static com.raftkv.raft.RaftClusterTestSupport.awaitTrue;
import static com.raftkv.raft.RaftClusterTestSupport.startCluster;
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

    private List<RaftClusterTestSupport.TestNode> nodes = List.of();

    @AfterEach
    void tearDown() {
        nodes.forEach(n -> n.raft().stop());
    }

    @Test
    void threeNodeClusterElectsExactlyOneLeader(@TempDir Path tempDir) throws Exception {
        nodes = startCluster(3, BASE_PORT, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(RaftClusterTestSupport.TestNode::raft).toList();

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
    void clusterElectsNewLeaderAfterOldLeaderCrashes(@TempDir Path tempDir) throws Exception {
        nodes = startCluster(3, BASE_PORT + 10, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(RaftClusterTestSupport.TestNode::raft).toList();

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
