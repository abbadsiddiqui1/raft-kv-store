package com.raftkv.raft;

import com.raftkv.rpc.*;
import com.raftkv.store.KeyValueStore;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A single Raft node: role/term state machine (Milestone 2) plus real log
 * replication (Milestone 3) — client writes are appended to the leader's
 * log, shipped to followers via AppendEntries, and only actually applied to
 * the KV state machine once a majority of the cluster has durably stored
 * them ("committed"). This is the actual safety guarantee Raft provides:
 * a write acknowledged to the client can survive the leader crashing.
 *
 * All state transitions happen inside `synchronized` blocks on `this`. Raft
 * is notoriously easy to get subtly wrong under concurrency, so rather than
 * inventing a custom threading model, every read/write of currentTerm,
 * votedFor, role, the log, and commitIndex is guarded by the same lock.
 */
public class RaftNode {

    public record VoteResult(long term, boolean granted) {}
    public record AppendResult(long term, boolean success) {}
    public record ProposeResult(boolean success, boolean isLeader, String leaderId, long index) {}

    private static final long PROPOSE_TIMEOUT_MS = 3000;

    private final String selfId;
    private final int grpcPort;
    private final List<PeerAddress> peers;
    private final long minElectionTimeoutMs;
    private final long maxElectionTimeoutMs;
    private final long heartbeatIntervalMs;
    private final KeyValueStore stateMachine;

    // --- state guarded by `synchronized(this)` ---
    private volatile RaftRole role = RaftRole.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;
    private volatile String currentLeaderId = null;

    private final RaftLog log;
    private final CommitIndexStore commitIndexStore;
    private long commitIndex = 0;
    private long lastApplied = 0;

    // Leader-only bookkeeping (reset each time we become leader): for each
    // peer, the next log index we think it needs, and the highest index we
    // know it has actually stored.
    private final Map<String, Long> nextIndex = new ConcurrentHashMap<>();
    private final Map<String, Long> matchIndex = new ConcurrentHashMap<>();
    private final Map<Long, CompletableFuture<Void>> pendingProposals = new ConcurrentHashMap<>();

    private Server grpcServer;
    private final Map<String, RaftConsensusGrpc.RaftConsensusBlockingStub> peerStubs = new ConcurrentHashMap<>();
    private final Map<String, ManagedChannel> peerChannels = new ConcurrentHashMap<>();

    // Fault injection for tests: peers in this set are treated as
    // unreachable by every OUTGOING call this node makes, without even
    // attempting the network call. Simulating a partition symmetrically
    // (both sides block each other) needs no server-side changes — if
    // neither side's outgoing calls to the other ever go out, no message
    // crosses in either direction, exactly like a severed network link.
    private final java.util.Set<String> unreachablePeers = ConcurrentHashMap.newKeySet();

    public void blockPeer(String peerId) { unreachablePeers.add(peerId); }
    public void unblockPeer(String peerId) { unreachablePeers.remove(peerId); }

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            r -> daemonThread(r, "raft-scheduler-"));
    private final ExecutorService rpcExecutor = Executors.newCachedThreadPool(
            r -> daemonThread(r, "raft-rpc-"));

    private ScheduledFuture<?> electionTimerTask;
    private ScheduledFuture<?> heartbeatTask;
    private final ThreadLocalRandom random = ThreadLocalRandom.current();

    public RaftNode(String selfId, int grpcPort, List<PeerAddress> peers,
                     long minElectionTimeoutMs, long maxElectionTimeoutMs, long heartbeatIntervalMs,
                     Path dataDir, KeyValueStore stateMachine) throws IOException {
        this.selfId = selfId;
        this.grpcPort = grpcPort;
        this.peers = peers;
        this.minElectionTimeoutMs = minElectionTimeoutMs;
        this.maxElectionTimeoutMs = maxElectionTimeoutMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.stateMachine = stateMachine;

        this.log = new RaftLog(dataDir.resolve(selfId + ".raftlog"));
        this.commitIndexStore = new CommitIndexStore(dataDir.resolve(selfId + ".commit"));

        // Recover: replay only entries known to have been safely committed
        // before any crash (see CommitIndexStore's Javadoc for why we can't
        // just replay the whole log).
        this.commitIndex = commitIndexStore.load();
        for (long i = 1; i <= commitIndex; i++) {
            log.get(i).ifPresent(entry -> stateMachine.applyCommand(entry.command()));
        }
        this.lastApplied = commitIndex;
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
        // Stop accepting new inbound calls first — otherwise a call that's
        // already in flight can land after the scheduler below is shut down
        // and try to schedule a new election timer against a dead executor.
        if (grpcServer != null) grpcServer.shutdownNow();
        if (electionTimerTask != null) electionTimerTask.cancel(true);
        if (heartbeatTask != null) heartbeatTask.cancel(true);
        scheduler.shutdownNow();
        rpcExecutor.shutdownNow();
        peerChannels.values().forEach(ManagedChannel::shutdownNow);
    }

    public RaftRole getRole() { return role; }
    public synchronized long getCurrentTerm() { return currentTerm; }
    public String getCurrentLeaderId() { return currentLeaderId; }
    public String getSelfId() { return selfId; }
    public int getGrpcPort() { return grpcPort; }
    public synchronized long getCommitIndex() { return commitIndex; }
    public KeyValueStore getStateMachine() { return stateMachine; }

    // ---------------------------------------------------------------
    // Election timer
    // ---------------------------------------------------------------

    private synchronized void resetElectionTimer() {
        if (electionTimerTask != null) electionTimerTask.cancel(false);
        long delay = minElectionTimeoutMs + random.nextLong(maxElectionTimeoutMs - minElectionTimeoutMs + 1);
        try {
            electionTimerTask = scheduler.schedule(this::onElectionTimeout, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException alreadyShuttingDown) {
            // A gRPC call that was already in flight landed right as stop()
            // shut the scheduler down. Harmless — we're stopping anyway.
        }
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
        long lastLogIndex;
        long lastLogTerm;
        synchronized (this) {
            role = RaftRole.CANDIDATE;
            currentTerm += 1;
            votedFor = selfId;
            electionTerm = currentTerm;
            lastLogIndex = log.lastIndex();
            lastLogTerm = log.lastTerm();
        }
        resetElectionTimer(); // in case this election also times out with no winner

        int votesNeeded = (peers.size() + 1) / 2 + 1; // majority, including our own vote
        AtomicInteger votesGranted = new AtomicInteger(1);
        AtomicBoolean decided = new AtomicBoolean(false);

        for (PeerAddress peer : peers) {
            rpcExecutor.submit(() -> requestVoteFrom(peer, electionTerm, lastLogIndex, lastLogTerm, votesNeeded, votesGranted, decided));
        }
    }

    private void requestVoteFrom(PeerAddress peer, long electionTerm, long lastLogIndex, long lastLogTerm,
                                  int votesNeeded, AtomicInteger votesGranted, AtomicBoolean decided) {
        if (unreachablePeers.contains(peer.id())) return; // simulated partition — same as a real timeout

        RequestVoteResponse response;
        try {
            response = peerStubs.get(peer.id())
                    .withDeadlineAfter(Math.max(200, heartbeatIntervalMs), TimeUnit.MILLISECONDS)
                    .requestVote(RequestVoteRequest.newBuilder()
                            .setTerm(electionTerm)
                            .setCandidateId(selfId)
                            .setLastLogIndex(lastLogIndex)
                            .setLastLogTerm(lastLogTerm)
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
    // Leader: becoming leader and replicating (heartbeats double as
    // AppendEntries carrying real entries when a follower is behind)
    // ---------------------------------------------------------------

    /** Caller must hold the lock on `this`. */
    private void becomeLeader() {
        role = RaftRole.LEADER;
        currentLeaderId = selfId;
        if (electionTimerTask != null) electionTimerTask.cancel(false); // leaders don't need an election timeout

        long nextIdx = log.lastIndex() + 1;
        nextIndex.clear();
        matchIndex.clear();
        for (PeerAddress peer : peers) {
            nextIndex.put(peer.id(), nextIdx);
            matchIndex.put(peer.id(), 0L);
        }

        heartbeatTask = scheduler.scheduleAtFixedRate(this::replicateToAllPeers, 0, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void replicateToAllPeers() {
        if (role != RaftRole.LEADER) {
            if (heartbeatTask != null) heartbeatTask.cancel(false);
            return;
        }
        for (PeerAddress peer : peers) {
            rpcExecutor.submit(() -> replicateTo(peer));
        }
    }

    private void replicateTo(PeerAddress peer) {
        if (unreachablePeers.contains(peer.id())) return; // simulated partition — same as a real timeout

        long term;
        long prevLogIndex;
        long prevLogTerm;
        List<RaftLogEntry> entriesToSend;
        long leaderCommitSnapshot;

        synchronized (this) {
            if (role != RaftRole.LEADER) return;
            term = currentTerm;
            long peerNextIndex = nextIndex.getOrDefault(peer.id(), log.lastIndex() + 1);
            prevLogIndex = peerNextIndex - 1;
            prevLogTerm = log.termAt(prevLogIndex);
            entriesToSend = log.entriesFrom(peerNextIndex);
            leaderCommitSnapshot = commitIndex;
        }

        AppendEntriesRequest.Builder requestBuilder = AppendEntriesRequest.newBuilder()
                .setTerm(term)
                .setLeaderId(selfId)
                .setPrevLogIndex(prevLogIndex)
                .setPrevLogTerm(prevLogTerm)
                .setLeaderCommit(leaderCommitSnapshot);
        for (RaftLogEntry e : entriesToSend) {
            requestBuilder.addEntries(toProto(e));
        }

        AppendEntriesResponse response;
        try {
            response = peerStubs.get(peer.id())
                    .withDeadlineAfter(Math.max(200, heartbeatIntervalMs), TimeUnit.MILLISECONDS)
                    .appendEntries(requestBuilder.build());
        } catch (StatusRuntimeException unreachable) {
            return; // will retry on the next heartbeat tick
        }

        synchronized (this) {
            if (stepDownIfNewerTerm(response.getTerm())) return;
            if (role != RaftRole.LEADER || currentTerm != term) return; // stale

            if (response.getSuccess()) {
                if (!entriesToSend.isEmpty()) {
                    long newMatchIndex = entriesToSend.get(entriesToSend.size() - 1).index();
                    matchIndex.put(peer.id(), newMatchIndex);
                    nextIndex.put(peer.id(), newMatchIndex + 1);
                    maybeAdvanceCommitIndex();
                }
            } else {
                // Log mismatch — back off by one and retry on the next tick.
                // (A production Raft would use the conflictIndex/conflictTerm
                // hints already in the proto to skip back faster; for this
                // project's log sizes, one-at-a-time backoff converges fast
                // enough and is much simpler to reason about correctly.)
                long current = nextIndex.getOrDefault(peer.id(), log.lastIndex() + 1);
                nextIndex.put(peer.id(), Math.max(1, current - 1));
            }
        }
    }

    /** Caller must hold the lock. Advances commitIndex if a majority now has a same-term entry replicated. */
    private void maybeAdvanceCommitIndex() {
        for (long n = log.lastIndex(); n > commitIndex; n--) {
            if (log.termAt(n) != currentTerm) {
                // Never commit an entry from an earlier term purely by
                // replication count — that's the classic Raft safety pitfall.
                // It only becomes committed indirectly, once a later
                // current-term entry that comes after it gets committed.
                continue;
            }
            int replicatedCount = 1; // ourselves
            for (PeerAddress peer : peers) {
                if (matchIndex.getOrDefault(peer.id(), 0L) >= n) replicatedCount++;
            }
            int majority = (peers.size() + 1) / 2 + 1;
            if (replicatedCount >= majority) {
                commitIndex = n;
                applyCommittedEntries();
                break;
            }
        }
    }

    /** Caller must hold the lock. Applies newly committed entries and wakes up any waiting client requests. */
    private void applyCommittedEntries() {
        try {
            commitIndexStore.save(commitIndex);
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist commitIndex", e);
        }
        while (lastApplied < commitIndex) {
            lastApplied++;
            long index = lastApplied;
            log.get(index).ifPresent(entry -> stateMachine.applyCommand(entry.command()));
            CompletableFuture<Void> future = pendingProposals.remove(index);
            if (future != null) future.complete(null);
        }
    }

    // ---------------------------------------------------------------
    // Client-facing: propose a write. Only the leader can accept one.
    // ---------------------------------------------------------------

    public ProposeResult propose(String command) {
        long index;
        CompletableFuture<Void> future;
        synchronized (this) {
            if (role != RaftRole.LEADER) {
                return new ProposeResult(false, false, currentLeaderId, -1);
            }
            index = log.lastIndex() + 1;
            try {
                log.append(new RaftLogEntry(currentTerm, index, command));
            } catch (IOException e) {
                return new ProposeResult(false, true, selfId, -1);
            }
            future = new CompletableFuture<>();
            pendingProposals.put(index, future);
            maybeAdvanceCommitIndex(); // handles the no-peers case: commits immediately against just ourselves
        }

        for (PeerAddress peer : peers) {
            rpcExecutor.submit(() -> replicateTo(peer));
        }

        try {
            future.get(PROPOSE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            return new ProposeResult(true, true, selfId, index);
        } catch (TimeoutException | InterruptedException | ExecutionException e) {
            return new ProposeResult(false, true, selfId, index);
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

        boolean candidateLogUpToDate = (lastLogTerm > log.lastTerm())
                || (lastLogTerm == log.lastTerm() && lastLogIndex >= log.lastIndex());
        boolean canVote = (votedFor == null || votedFor.equals(candidateId)) && candidateLogUpToDate;

        if (canVote) {
            votedFor = candidateId;
            role = RaftRole.FOLLOWER;
            resetElectionTimer();
            return new VoteResult(currentTerm, true);
        }
        return new VoteResult(currentTerm, false);
    }

    public synchronized AppendResult handleAppendEntries(long term, String leaderId, long prevLogIndex,
                                                           long prevLogTerm, List<RaftLogEntry> entries, long leaderCommit) {
        stepDownIfNewerTerm(term);

        if (term < currentTerm) {
            return new AppendResult(currentTerm, false);
        }

        role = RaftRole.FOLLOWER;
        currentLeaderId = leaderId;
        resetElectionTimer();

        if (prevLogIndex > 0) {
            var prev = log.get(prevLogIndex);
            if (prev.isEmpty() || prev.get().term() != prevLogTerm) {
                return new AppendResult(currentTerm, false); // leader will back off nextIndex and retry
            }
        }

        try {
            for (RaftLogEntry entry : entries) {
                var existing = log.get(entry.index());
                if (existing.isPresent() && existing.get().term() != entry.term()) {
                    log.truncateFrom(entry.index()); // conflicting entry — it and everything after is wrong
                    existing = Optional.empty();
                }
                if (existing.isEmpty()) {
                    log.append(entry);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to persist replicated log entries", e);
        }

        if (leaderCommit > commitIndex) {
            commitIndex = Math.min(leaderCommit, log.lastIndex());
            applyCommittedEntries();
        }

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

    private static LogEntry toProto(RaftLogEntry e) {
        return LogEntry.newBuilder().setTerm(e.term()).setIndex(e.index()).setCommand(e.command()).build();
    }

    static RaftLogEntry fromProto(LogEntry e) {
        return new RaftLogEntry(e.getTerm(), e.getIndex(), e.getCommand());
    }
}
