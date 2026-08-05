package com.raftkv.api;

import com.raftkv.raft.RaftNodeConfig;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Lets you watch leader election happen in real time via `curl localhost:PORT/raft/status`. */
@RestController
@RequestMapping("/raft")
public class RaftStatusController {

    private final RaftNodeConfig raftNodeConfig;

    public RaftStatusController(RaftNodeConfig raftNodeConfig) {
        this.raftNodeConfig = raftNodeConfig;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        var node = raftNodeConfig.node();
        return Map.of(
                "nodeId", node.getSelfId(),
                "role", node.getRole().name(),
                "term", node.getCurrentTerm(),
                "currentLeaderId", node.getCurrentLeaderId() == null ? "" : node.getCurrentLeaderId()
        );
    }
}
