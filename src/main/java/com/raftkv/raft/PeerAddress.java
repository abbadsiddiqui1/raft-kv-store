package com.raftkv.raft;

/** One other node in the cluster, identified by id and reachable at host:port. */
public record PeerAddress(String id, String host, int port) {

    /** Parses "id@host:port", e.g. "node2@localhost:9092". */
    public static PeerAddress parse(String spec) {
        String[] idAndAddr = spec.split("@", 2);
        String id = idAndAddr[0];
        String[] hostAndPort = idAndAddr[1].split(":", 2);
        return new PeerAddress(id, hostAndPort[0], Integer.parseInt(hostAndPort[1]));
    }
}
