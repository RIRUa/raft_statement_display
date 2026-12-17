// Package handler は Connect の RPC を usecase に橋渡しする。
package handler

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"connectrpc.com/connect"

	"github.com/RIRUa/raft_statement_display/app/internal/adapter/protoconv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	raftv1 "github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1"
	"github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1/raftv1connect"
	"github.com/RIRUa/raft_statement_display/app/internal/usecase"
)

const maxMessageBytes = 32 << 20

// New は全サービスとヘルスチェックを束ねた http.Handler を返す。
func New(node *usecase.Node, store *usecase.KV, observer *usecase.Observer) http.Handler {
	mux := http.NewServeMux()
	opts := connect.WithReadMaxBytes(maxMessageBytes)
	mux.Handle(raftv1connect.NewRaftServiceHandler(&raftHandler{node: node}, opts))
	mux.Handle(raftv1connect.NewKvServiceHandler(&kvHandler{kv: store}, opts))
	mux.Handle(raftv1connect.NewObserverServiceHandler(&observerHandler{observer: observer}, opts))
	mux.Handle(raftv1connect.NewClusterServiceHandler(&clusterHandler{node: node}, opts))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		// 合意ループが応答するかだけを見る。Leader の有無を条件にすると、
		// 選挙中に全 Pod が外れたり再起動されたりしてしまう。
		if _, err := observer.Status(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		}
	})
	return mux
}

type raftHandler struct{ node *usecase.Node }

func (h *raftHandler) RequestVote(ctx context.Context, req *connect.Request[raftv1.RequestVoteRequest]) (*connect.Response[raftv1.RequestVoteResponse], error) {
	resp, err := h.node.RequestVote(ctx, protoconv.VoteRequestFromProto(req.Msg))
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.RequestVoteResponse{Term: uint64(resp.Term), VoteGranted: resp.Granted}), nil
}

func (h *raftHandler) AppendEntries(ctx context.Context, req *connect.Request[raftv1.AppendEntriesRequest]) (*connect.Response[raftv1.AppendEntriesResponse], error) {
	in, err := protoconv.AppendRequestFromProto(req.Msg)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	resp, err := h.node.AppendEntries(ctx, in)
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.AppendEntriesResponse{
		Term: uint64(resp.Term), Success: resp.Success, ConflictIndex: uint64(resp.ConflictIndex),
	}), nil
}

type clusterHandler struct{ node *usecase.Node }

func (h *clusterHandler) AddMember(ctx context.Context, req *connect.Request[raftv1.AddMemberRequest]) (*connect.Response[raftv1.AddMemberResponse], error) {
	u, err := url.Parse(req.Msg.GetAddress())
	if err != nil || u.Scheme != "http" || u.Host == "" || req.Msg.GetId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id と http://host:port 形式の address が必要"))
	}
	if err := h.node.AddMember(ctx, raft.NodeID(req.Msg.GetId()), req.Msg.GetAddress()); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.AddMemberResponse{}), nil
}

func (h *clusterHandler) RemoveMember(ctx context.Context, req *connect.Request[raftv1.RemoveMemberRequest]) (*connect.Response[raftv1.RemoveMemberResponse], error) {
	if err := h.node.RemoveMember(ctx, raft.NodeID(req.Msg.GetId())); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.RemoveMemberResponse{}), nil
}

type kvHandler struct{ kv *usecase.KV }

func (h *kvHandler) Put(ctx context.Context, req *connect.Request[raftv1.PutRequest]) (*connect.Response[raftv1.PutResponse], error) {
	index, err := h.kv.Execute(ctx, kv.Command{Op: kv.OpPut, Key: req.Msg.GetKey(), Value: req.Msg.GetValue()})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.PutResponse{Index: uint64(index)}), nil
}

func (h *kvHandler) Delete(ctx context.Context, req *connect.Request[raftv1.DeleteRequest]) (*connect.Response[raftv1.DeleteResponse], error) {
	index, err := h.kv.Execute(ctx, kv.Command{Op: kv.OpDelete, Key: req.Msg.GetKey()})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.DeleteResponse{Index: uint64(index)}), nil
}

func (h *kvHandler) Get(ctx context.Context, req *connect.Request[raftv1.GetRequest]) (*connect.Response[raftv1.GetResponse], error) {
	value, found, err := h.kv.Get(ctx, req.Msg.GetKey())
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.GetResponse{Found: found, Value: value}), nil
}

type observerHandler struct{ observer *usecase.Observer }

func (h *observerHandler) GetStatus(ctx context.Context, _ *connect.Request[raftv1.GetStatusRequest]) (*connect.Response[raftv1.GetStatusResponse], error) {
	s, err := h.observer.Status(ctx)
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.GetStatusResponse{Status: protoconv.StatusToProto(s)}), nil
}

func (h *observerHandler) Watch(ctx context.Context, _ *connect.Request[raftv1.WatchRequest], stream *connect.ServerStream[raftv1.WatchResponse]) error {
	return toConnectError(h.observer.Watch(ctx, func(n usecase.Notification) error {
		return stream.Send(protoconv.NotificationToProto(n))
	}))
}

func (h *observerHandler) SetFault(ctx context.Context, req *connect.Request[raftv1.SetFaultRequest]) (*connect.Response[raftv1.SetFaultResponse], error) {
	if err := h.observer.SetFault(ctx, protoconv.FaultFromProto(req.Msg.GetFault())); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&raftv1.SetFaultResponse{}), nil
}

func toConnectError(err error) error {
	if err == nil {
		return nil
	}
	if nl, ok := errors.AsType[*usecase.NotLeaderError](err); ok {
		ce := connect.NewError(connect.CodeFailedPrecondition, err)
		if d, e := connect.NewErrorDetail(&raftv1.NotLeaderDetail{LeaderId: string(nl.LeaderID)}); e == nil {
			ce.AddDetail(d)
		}
		return ce
	}
	code := connect.CodeInternal
	switch {
	case errors.Is(err, context.Canceled):
		code = connect.CodeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		code = connect.CodeDeadlineExceeded
	case errors.Is(err, usecase.ErrLeadershipLost), errors.Is(err, raft.ErrConfigChangeInProgress):
		code = connect.CodeAborted
	case errors.Is(err, usecase.ErrNodeStopped), errors.Is(err, raft.ErrUnreachable):
		code = connect.CodeUnavailable
	case errors.Is(err, usecase.ErrFaultDisabled):
		code = connect.CodePermissionDenied
	case errors.Is(err, kv.ErrInvalidCommand):
		code = connect.CodeInvalidArgument
	case errors.Is(err, raft.ErrMemberExists):
		code = connect.CodeAlreadyExists
	case errors.Is(err, raft.ErrMemberNotFound):
		code = connect.CodeNotFound
	case errors.Is(err, raft.ErrTooFewVoters):
		code = connect.CodeFailedPrecondition
	}
	return connect.NewError(code, err)
}
