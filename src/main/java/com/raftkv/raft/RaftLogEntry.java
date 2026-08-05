package com.raftkv.raft;

/**
 * One entry in the replicated log: "in term X, the Xth-ish operation was
 * `command`". The term lets nodes tell which of two conflicting entries at
 * the same index is newer/correct (see RaftLog.truncateFrom).
 */
public record RaftLogEntry(long term, long index, String command) {}
