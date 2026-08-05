package com.raftkv.raft;

import com.raftkv.rpc.*;
import io.grpc.stub.StreamObserver;

/**
 * Translates incoming gRPC calls from peer nodes into calls on this node's
 * RaftNode state machine, and converts the plain-Java results back into
 * Protobuf response messages.
 */
public class RaftGrpcService extends RaftConsensusGrpc.RaftConsensusImplBase {

    private final RaftNode node;

    public RaftGrpcService(RaftNode node) {
        this.node = node;
    }

    @Override
    public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responseObserver) {
        RaftNode.VoteResult result = node.handleRequestVote(
                request.getTerm(), request.getCandidateId(), request.getLastLogIndex(), request.getLastLogTerm());

        responseObserver.onNext(RequestVoteResponse.newBuilder()
                .setTerm(result.term())
                .setVoteGranted(result.granted())
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> responseObserver) {
        java.util.List<RaftLogEntry> entries = request.getEntriesList().stream()
                .map(RaftNode::fromProto)
                .toList();

        RaftNode.AppendResult result = node.handleAppendEntries(
                request.getTerm(), request.getLeaderId(), request.getPrevLogIndex(),
                request.getPrevLogTerm(), entries, request.getLeaderCommit());

        responseObserver.onNext(AppendEntriesResponse.newBuilder()
                .setTerm(result.term())
                .setSuccess(result.success())
                .build());
        responseObserver.onCompleted();
    }
}
