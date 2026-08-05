package com.raftkv.raft;

import com.raftkv.rpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A single Raft node's role/term state machine: election timeout, requesting
 * votes, becoming leader, and sending heartbeats. This is Milestone 2 —
 * log replication (actually shipping KV writes to followers) is Milestone 3,
 * so AppendEntries here only ever carries an empty entry list (a heartbeat).
 *
 * All state transitions happen inside `synchronized` blocks on `this`. Raft
 * is notoriously easy to get subtly wrong under concurrency, so rather than
 * inventing a custom threading model, every read/write of currentTerm,
 * votedFor, and role is guarded by the same lock.
 */
public class RaftNode {

    public record VoteResult(long term, boolean granted) {}
    public record AppendResult(long term, boolean success) {}

    private final String selfId;
    private final int grpcPort;
    private final List<PeerAddress> peers;
    private final long minElectionTimeoutMs;
    private final long maxElectionTimeoutMs;
    private final long heartbeatIntervalMs;

    // --- state guarded by `synchronized(this)` ---
    private volatile RaftRole role = RaftRole.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;
    private volatile String currentLeaderId = null;

    private Server grpcServer;
    private final Map<String, RaftConsensusGrpc.RaftConsensusBlockingStub> peerStubs = new ConcurrentHashMap<>();
    private final Map<String, ManagedChannel> peerChannels = new ConcurrentHashMap<>();

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            r -> daemonThread(r, "raft-scheduler-" ));
    private final ExecutorService rpcExecutor = Executors.newCachedThreadPool(
            r -> daemonThread(r, "raft-rpc-"));

    private ScheduledFuture<?> electionTimerTask;
    private ScheduledFuture<?> heartbeatTask;
    private final ThreadLocalRandom random = ThreadLocalRandom.current();

    public RaftNode(String selfId, int grpcPort, List<PeerAddress> peers,
                     long minElectionTimeoutMs, long maxElectionTimeoutMs, long heartbeatIntervalMs) {
        this.selfId = selfId;
        this.grpcPort = grpcPort;
        this.peers = peers;
        this.minElectionTimeoutMs = minElectionTimeoutMs;
        this.maxElectionTimeoutMs = maxElectionTimeoutMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    private static Thread daemonThread(Runnable r, String prefix) {
        Thread t = new Thread(r, prefix + System.identityHashCode(r));
        t.setDaemon(true);
        return t;
    }

    public void start() throws IOException {
        grpcServer = ServerBuilder.forPort(grpcPort)
                .addService(new RaftGrpcService(this))
                .build()
                .start();

        for (PeerAddress peer : peers) {
            ManagedChannel channel = ManagedChannelBuilder.forAddress(peer.host(), peer.port())
                    .usePlaintext()
                    .build();
            peerChannels.put(peer.id(), channel);
            peerStubs.put(peer.id(), RaftConsensusGrpc.newBlockingStub(channel));
        }

        resetElectionTimer();
    }

    /** Shuts everything down. Used both for real shutdown and to simulate a node crashing in tests. */
    public void stop() {
        if (electionTimerTask != null) electionTimerTask.cancel(true);
        if (heartbeatTask != null) heartbeatTask.cancel(true);
        scheduler.shutdownNow();
        rpcExecutor.shutdownNow();
        peerChannels.values().forEach(ManagedChannel::shutdownNow);
        if (grpcServer != null) grpcServer.shutdownNow();
    }

    public RaftRole getRole() { return role; }
    public synchronized long getCurrentTerm() { return currentTerm; }
    public String getCurrentLeaderId() { return currentLeaderId; }
    public String getSelfId() { return selfId; }

    // ---------------------------------------------------------------
    // Election timer
    // ---------------------------------------------------------------

    private synchronized void resetElectionTimer() {
        if (electionTimerTask != null) electionTimerTask.cancel(false);
        long delay = minElectionTimeoutMs + random.nextLong(maxElectionTimeoutMs - minElectionTimeoutMs + 1);
        electionTimerTask = scheduler.schedule(this::onElectionTimeout, delay, TimeUnit.MILLISECONDS);
    }

    private void onElectionTimeout() {
        if (role == RaftRole.LEADER) return; // leaders don't run an election timer
        startElection();
    }

    // ---------------------------------------------------------------
    // Candidate: starting an election
    // ---------------------------------------------------------------

    private void startElection() {
        long electionTerm;
        synchronized (this) {
            role = RaftRole.CANDIDATE;
            currentTerm += 1;
            votedFor = selfId;
            electionTerm = currentTerm;
        }
        resetElectionTimer(); // in case this election also times out with no winner

        int votesNeeded = (peers.size() + 1) / 2 + 1; // majority, including our own vote
        AtomicInteger votesGranted = new AtomicInteger(1);
        AtomicBoolean decided = new AtomicBoolean(false);

        for (PeerAddress peer : peers) {
            rpcExecutor.submit(() -> requestVoteFrom(peer, electionTerm, votesNeeded, votesGranted, decided));
        }
    }

    private void requestVoteFrom(PeerAddress peer, long electionTerm, int votesNeeded,
                                  AtomicInteger votesGranted, AtomicBoolean decided) {
        RequestVoteResponse response;
        try {
            response = peerStubs.get(peer.id())
                    .withDeadlineAfter(Math.max(200, heartbeatIntervalMs), TimeUnit.MILLISECONDS)
                    .requestVote(RequestVoteRequest.newBuilder()
                            .setTerm(electionTerm)
                            .setCandidateId(selfId)
                            .setLastLogIndex(0)
                            .setLastLogTerm(0)
                            .build());
        } catch (StatusRuntimeException unreachable) {
            return; // peer down or unreachable — simply doesn't count toward the majority
        }

        synchronized (this) {
            if (stepDownIfNewerTerm(response.getTerm())) return; // we discovered a newer term, election is over for us
            if (role != RaftRole.CANDIDATE || currentTerm != electionTerm) return; // stale response from an old election

            if (response.getVoteGranted() && votesGranted.incrementAndGet() >= votesNeeded
                    && decided.compareAndSet(false, true)) {
                becomeLeader();
            }
        }
    }

    // ---------------------------------------------------------------
    // Leader: becoming leader and sending heartbeats
    // ---------------------------------------------------------------

    /** Caller must hold the lock on `this`. */
    private void becomeLeader() {
        role = RaftRole.LEADER;
        currentLeaderId = selfId;
        if (electionTimerTask != null) electionTimerTask.cancel(false); // leaders don't need an election timeout
        heartbeatTask = scheduler.scheduleAtFixedRate(this::sendHeartbeats, 0, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeats() {
        if (role != RaftRole.LEADER) {
            if (heartbeatTask != null) heartbeatTask.cancel(false);
            return;
        }
        long term = getCurrentTerm();
        for (PeerAddress peer : peers) {
            rpcExecutor.submit(() -> sendHeartbeatTo(peer, term));
        }
    }

    private void sendHeartbeatTo(PeerAddress peer, long term) {
        AppendEntriesResponse response;
        try {
            response = peerStubs.get(peer.id())
                    .withDeadlineAfter(Math.max(200, heartbeatIntervalMs), TimeUnit.MILLISECONDS)
                    .appendEntries(AppendEntriesRequest.newBuilder()
                            .setTerm(term)
                            .setLeaderId(selfId)
                            .setPrevLogIndex(0)
                            .setPrevLogTerm(0)
                            .setLeaderCommit(0)
                            .build()); // no entries yet — Milestone 3 adds real log replication
        } catch (StatusRuntimeException unreachable) {
            return;
        }

        synchronized (this) {
            stepDownIfNewerTerm(response.getTerm());
        }
    }

    // ---------------------------------------------------------------
    // RPC handlers, called by RaftGrpcService when a peer contacts us
    // ---------------------------------------------------------------

    public synchronized VoteResult handleRequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
        stepDownIfNewerTerm(term);

        if (term < currentTerm) {
            return new VoteResult(currentTerm, false);
        }

        boolean canVote = votedFor == null || votedFor.equals(candidateId);
        // Milestone 2 has no real replicated log yet, so every candidate's log
        // is trivially "at least as up to date" as ours. Milestone 3 will add
        // the real lastLogIndex/lastLogTerm comparison here.
        if (canVote) {
            votedFor = candidateId;
            role = RaftRole.FOLLOWER;
            resetElectionTimer();
            return new VoteResult(currentTerm, true);
        }
        return new VoteResult(currentTerm, false);
    }

    public synchronized AppendResult handleAppendEntries(long term, String leaderId) {
        stepDownIfNewerTerm(term);

        if (term < currentTerm) {
            return new AppendResult(currentTerm, false);
        }

        role = RaftRole.FOLLOWER;
        currentLeaderId = leaderId;
        resetElectionTimer();
        return new AppendResult(currentTerm, true);
    }

    /** Caller must hold the lock. Returns true if we stepped down because of a newer term. */
    private boolean stepDownIfNewerTerm(long term) {
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            role = RaftRole.FOLLOWER;
            return true;
        }
        return false;
    }
}
