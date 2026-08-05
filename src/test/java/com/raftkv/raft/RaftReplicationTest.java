package com.raftkv.raft;

import com.raftkv.store.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static com.raftkv.raft.RaftClusterTestSupport.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves Milestone 3's actual point: a write accepted by the leader really
 * does get copied to the other nodes (not just applied locally), only a
 * majority is required (not all nodes), and a node that crashes and comes
 * back correctly recovers its state — first from its own persisted log, then
 * by catching up on whatever it missed via replication.
 */
class RaftReplicationTest {

    private static final long MIN_TIMEOUT_MS = 200;
    private static final long MAX_TIMEOUT_MS = 400;
    private static final long HEARTBEAT_MS = 50;

    private List<TestNode> nodes = List.of();
    private RaftNode extraNode; // for the restart test, which replaces one cluster node

    @AfterEach
    void tearDown() {
        nodes.forEach(n -> n.raft().stop());
        if (extraNode != null) extraNode.stop();
    }

    private RaftNode findLeader(List<RaftNode> cluster) throws InterruptedException {
        awaitTrue(() -> cluster.stream().anyMatch(n -> n.getRole() == RaftRole.LEADER), 5000);
        return cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
    }

    @Test
    void writeAcceptedByLeaderReplicatesToFollowers(@TempDir Path tempDir) throws Exception {
        int basePort = 19200;
        nodes = startCluster(3, basePort, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(TestNode::raft).toList();
        RaftNode leader = findLeader(cluster);

        RaftNode.ProposeResult result = leader.propose(CommandCodec.encodeSet("foo", "bar"));

        assertThat(result.success()).isTrue();
        assertThat(result.isLeader()).isTrue();

        // Every node's own state machine should end up with the value —
        // not just the leader's.
        for (TestNode n : nodes) {
            awaitTrue(() -> n.store().get("foo").isPresent(), 2000);
            assertThat(n.store().get("foo")).contains("bar");
        }
    }

    @Test
    void proposingOnAFollowerIsRejectedWithTheRealLeaderId(@TempDir Path tempDir) throws Exception {
        int basePort = 19210;
        nodes = startCluster(3, basePort, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(TestNode::raft).toList();
        RaftNode leader = findLeader(cluster);

        RaftNode follower = cluster.stream().filter(n -> n != leader).findFirst().orElseThrow();
        // The follower is already correctly not-LEADER as soon as the
        // election finishes, but it may not have received its first
        // heartbeat yet — wait until it actually knows who the leader is,
        // otherwise this can flakily race ahead of that first heartbeat.
        awaitTrue(() -> follower.getCurrentLeaderId() != null, 2000);

        RaftNode.ProposeResult result = follower.propose(CommandCodec.encodeSet("foo", "bar"));

        assertThat(result.isLeader()).isFalse();
        assertThat(result.leaderId()).isEqualTo(leader.getSelfId());
    }

    @Test
    void writeStillSucceedsWithOneFollowerDown(@TempDir Path tempDir) throws Exception {
        int basePort = 19220;
        nodes = startCluster(3, basePort, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(TestNode::raft).toList();
        RaftNode leader = findLeader(cluster);

        RaftNode aFollower = cluster.stream().filter(n -> n != leader).findFirst().orElseThrow();
        aFollower.stop(); // 2 of 3 nodes left — still a majority

        RaftNode.ProposeResult result = leader.propose(CommandCodec.encodeSet("foo", "bar"));

        assertThat(result.success()).isTrue();
    }

    @Test
    void restartedFollowerRecoversPersistedStateThenCatchesUpViaReplication(@TempDir Path tempDir) throws Exception {
        int basePort = 19230;
        nodes = startCluster(3, basePort, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(TestNode::raft).toList();
        RaftNode leader = findLeader(cluster);

        // Write #1 and wait until it's fully replicated everywhere.
        assertThat(leader.propose(CommandCodec.encodeSet("a", "1")).success()).isTrue();
        for (TestNode n : nodes) {
            awaitTrue(() -> n.store().get("a").isPresent(), 2000);
        }

        // Crash one follower.
        TestNode followerNode = nodes.stream().filter(n -> n.raft() != leader).findFirst().orElseThrow();
        String followerId = followerNode.raft().getSelfId();
        int followerPort = followerNode.raft().getGrpcPort();
        followerNode.raft().stop();

        // Write #2 while that follower is down. Leader + remaining follower
        // (2 of 3) is still a majority, so this must still succeed.
        assertThat(leader.propose(CommandCodec.encodeSet("b", "2")).success()).isTrue();

        // Restart the crashed follower as a fresh process would: new
        // RaftNode/KeyValueStore instances, pointed at the same data dir.
        KeyValueStore freshStore = new KeyValueStore();
        List<PeerAddress> followerPeers = peersExcept(3, basePort, followerId);
        extraNode = new RaftNode(followerId, followerPort, followerPeers,
                MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS, tempDir, freshStore);

        // Before even reconnecting to the cluster: "a" was committed and
        // persisted before the crash, so recovery-on-construction should
        // already have replayed it into the fresh state machine.
        assertThat(freshStore.get("a")).contains("1");
        // "b" was proposed after this node went down, so it can't be here yet.
        assertThat(freshStore.get("b")).isEmpty();

        extraNode.start();

        // Once reconnected, the leader's replication should catch this node
        // up on whatever it missed while it was down.
        awaitTrue(() -> freshStore.get("b").isPresent(), 3000);
        assertThat(freshStore.get("b")).contains("2");
    }
}
