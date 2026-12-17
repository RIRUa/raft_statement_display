// Package peerclient は usecase.PeerClient と usecase.ClusterProbe の Connect 実装。
package peerclient

import (
	"context"
	"net/http"
	"sync"

	"connectrpc.com/connect"

	"github.com/RIRUa/raft_statement_display/app/internal/adapter/protoconv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	raftv1 "github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1"
	"github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1/raftv1connect"
)

type Client struct {
	http *http.Client
	// peers は address ごとの raftv1connect.RaftServiceClient。
	peers sync.Map
}

func New() *Client {
	// HTTP/1.1 を使う。期限切れのたびに接続が捨てられるため、Pod の作り直しで
	// IP が変わっても、死んだ接続を使い続けずに名前解決からやり直せる。
	return &Client{http: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 4}}}
}

func (c *Client) peer(address string) raftv1connect.RaftServiceClient {
	if p, ok := c.peers.Load(address); ok {
		return p.(raftv1connect.RaftServiceClient)
	}
	p, _ := c.peers.LoadOrStore(address, raftv1connect.NewRaftServiceClient(c.http, address))
	return p.(raftv1connect.RaftServiceClient)
}

// HasLog は usecase.ClusterProbe の実装。
func (c *Client) HasLog(ctx context.Context, address string) (bool, error) {
	resp, err := raftv1connect.NewObserverServiceClient(c.http, address).
		GetStatus(ctx, connect.NewRequest(&raftv1.GetStatusRequest{}))
	if err != nil {
		return false, err
	}
	return resp.Msg.GetStatus().GetLastLogIndex() > 0, nil
}

func (c *Client) RequestVote(ctx context.Context, address string, req raft.VoteRequest) (raft.VoteResponse, error) {
	resp, err := c.peer(address).RequestVote(ctx, connect.NewRequest(protoconv.VoteRequestToProto(req)))
	if err != nil {
		return raft.VoteResponse{}, err
	}
	return raft.VoteResponse{Term: raft.Term(resp.Msg.GetTerm()), Granted: resp.Msg.GetVoteGranted()}, nil
}

func (c *Client) AppendEntries(ctx context.Context, address string, req raft.AppendRequest) (raft.AppendResponse, error) {
	resp, err := c.peer(address).AppendEntries(ctx, connect.NewRequest(protoconv.AppendRequestToProto(req)))
	if err != nil {
		return raft.AppendResponse{}, err
	}
	return raft.AppendResponse{
		Term: raft.Term(resp.Msg.GetTerm()), Success: resp.Msg.GetSuccess(),
		ConflictIndex: raft.Index(resp.Msg.GetConflictIndex()),
	}, nil
}
