package com.raftkv.raft;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static com.raftkv.raft.RaftClusterTestSupport.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Milestone 5's real point: a killed node is easy to reason about (it's just
 * gone). A NETWORK PARTITION is the dangerous case — the old leader is still
 * alive and still thinks it's in charge, cut off from a majority that has
 * since moved on without it. This is exactly the "split brain" scenario
 * Raft's majority-quorum rule exists to make safe. This test proves our
 * implementation actually is safe, not just that it looks safe.
 */
class RaftPartitionTest {

    private static final long MIN_TIMEOUT_MS = 200;
    private static final long MAX_TIMEOUT_MS = 400;
    private static final long HEARTBEAT_MS = 50;

    private List<TestNode> nodes = List.of();

    @AfterEach
    void tearDown() {
        nodes.forEach(n -> n.raft().stop());
    }

    @Test
    void isolatedLeaderCannotCommitWhileMajorityElectsAndProgressesWithoutIt(@TempDir Path tempDir) throws Exception {
        int basePort = 19300;
        nodes = startCluster(3, basePort, tempDir, MIN_TIMEOUT_MS, MAX_TIMEOUT_MS, HEARTBEAT_MS);
        List<RaftNode> cluster = nodes.stream().map(TestNode::raft).toList();

        awaitTrue(() -> cluster.stream().anyMatch(n -> n.getRole() == RaftRole.LEADER), 5000);
        RaftNode oldLeader = cluster.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
        long oldTerm = oldLeader.getCurrentTerm();
        List<RaftNode> majoritySide = cluster.stream().filter(n -> n != oldLeader).toList();
        assertThat(majoritySide).hasSize(2);

        // Sever the old leader from both followers, symmetrically (both
        // sides stop sending to each other) — a real network partition,
        // not a crash. All three nodes are still fully running.
        for (RaftNode follower : majoritySide) {
            oldLeader.blockPeer(follower.getSelfId());
            follower.blockPeer(oldLeader.getSelfId());
        }

        // The isolated old leader can never reach a majority alone (1 of 3),
        // so a write against it must fail — not hang forever, not silently
        // "succeed" and get lost.
        RaftNode.ProposeResult isolatedWrite = oldLeader.propose(CommandCodec.encodeSet("during-partition", "should-not-commit"));
        assertThat(isolatedWrite.success()).isFalse();

        // Meanwhile the majority side (2 of 3, still a real majority) must
        // notice the silence and elect a new leader with a higher term,
        // entirely without the old leader's participation.
        awaitTrue(() -> majoritySide.stream().filter(n -> n.getRole() == RaftRole.LEADER).count() == 1, 5000);
        RaftNode newLeader = majoritySide.stream().filter(n -> n.getRole() == RaftRole.LEADER).findFirst().orElseThrow();
        assertThat(newLeader.getCurrentTerm()).isGreaterThan(oldTerm);

        // The new, legitimate leader must still be able to make progress.
        RaftNode.ProposeResult majorityWrite = newLeader.propose(CommandCodec.encodeSet("during-partition-2", "committed-by-new-leader"));
        assertThat(majorityWrite.success()).isTrue();

        // The old leader, from its own isolated point of view, still
        // believes it's in charge — it has no way to know otherwise while
        // cut off. That's expected and safe: believing you're leader is
        // harmless as long as you can't actually commit anything, which we
        // already proved above.
        assertThat(oldLeader.getRole()).isEqualTo(RaftRole.LEADER);

        // Heal the partition.
        for (RaftNode follower : majoritySide) {
            oldLeader.unblockPeer(follower.getSelfId());
            follower.unblockPeer(oldLeader.getSelfId());
        }

        // The old leader should discover the higher term (via a rejected
        // heartbeat response) and step down on its own.
        awaitTrue(() -> oldLeader.getRole() == RaftRole.FOLLOWER, 3000);
        assertThat(oldLeader.getCurrentTerm()).isGreaterThanOrEqualTo(newLeader.getCurrentTerm());

        // And the whole cluster should converge on the new leader's
        // history — including the old leader, once it catches up.
        for (TestNode n : nodes) {
            awaitTrue(() -> n.store().get("during-partition-2").isPresent(), 3000);
            assertThat(n.store().get("during-partition-2")).contains("committed-by-new-leader");
        }
        // The write that was proposed while isolated and never committed
        // must never show up anywhere, on any node, ever.
        for (TestNode n : nodes) {
            assertThat(n.store().get("during-partition")).isEmpty();
        }
    }
}
