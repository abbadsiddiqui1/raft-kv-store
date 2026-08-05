package com.raftkv.raft;

/**
 * The three states a Raft node can be in at any moment. Every node starts as
 * a FOLLOWER; if it stops hearing from a leader it becomes a CANDIDATE and
 * asks for votes; if it wins a majority it becomes the LEADER.
 */
public enum RaftRole {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
