package com.raftkv.raft;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

/**
 * Reads Raft cluster config from application.properties and wires up the
 * RaftNode as a Spring-managed singleton for the running application.
 * (RaftNode itself has no Spring dependency, so tests construct it directly
 * — see RaftElectionTest — without needing a full Spring context.)
 */
@Component
public class RaftNodeConfig {

    private final RaftNode node;

    public RaftNodeConfig(
            @Value("${raftkv.node-id}") String nodeId,
            @Value("${raftkv.grpc-port}") int grpcPort,
            @Value("${raftkv.peers:}") String peersSpec,
            @Value("${raftkv.election-timeout-min-ms:1500}") long minTimeoutMs,
            @Value("${raftkv.election-timeout-max-ms:3000}") long maxTimeoutMs,
            @Value("${raftkv.heartbeat-interval-ms:500}") long heartbeatMs) {

        List<PeerAddress> peers = peersSpec.isBlank()
                ? List.of()
                : Arrays.stream(peersSpec.split(",")).map(PeerAddress::parse).toList();

        this.node = new RaftNode(nodeId, grpcPort, peers, minTimeoutMs, maxTimeoutMs, heartbeatMs);
    }

    @PostConstruct
    void start() throws IOException {
        node.start();
    }

    @PreDestroy
    void stop() {
        node.stop();
    }

    public RaftNode node() {
        return node;
    }
}
