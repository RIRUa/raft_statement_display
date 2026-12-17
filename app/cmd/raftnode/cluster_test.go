package main

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/RIRUa/raft_statement_display/app/internal/adapter/handler"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/peerclient"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/protoconv"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/wal"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	raftv1 "github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1"
	"github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1/raftv1connect"
	"github.com/RIRUa/raft_statement_display/app/internal/usecase"
)

type cluster struct {
	t    *testing.T
	ids  []raft.NodeID
	boot []raft.Member
	urls map[raft.NodeID]string
}

// startCluster は本物の HTTP と WAL で n ノードを起動し、先頭の bootstrap 台でクラスタを作る。
func startCluster(t *testing.T, n, bootstrap int) *cluster {
	c := &cluster{t: t, urls: map[raft.NodeID]string{}}
	handlers := map[raft.NodeID]*atomic.Pointer[http.Handler]{}
	for i := range n {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		h := &atomic.Pointer[http.Handler]{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if p := h.Load(); p != nil {
				(*p).ServeHTTP(w, r)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(srv.Close)
		c.ids, c.urls[id], handlers[id] = append(c.ids, id), srv.URL, h
		if i < bootstrap {
			c.boot = append(c.boot, raft.Member{ID: id, Address: srv.URL, Voter: true})
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel) // srv.Close より先に実行される
	peers := peerclient.New()
	for _, id := range c.ids {
		w, err := wal.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		store, codec, hub := kv.NewStore(), protoconv.CommandCodec{}, usecase.NewHub()
		node, err := usecase.NewNode(ctx, raft.Config{
			ID: id, Bootstrap: c.boot, MinVoters: 2, HeartbeatInterval: 50 * time.Millisecond,
			ElectionTimeoutMin: 300 * time.Millisecond, ElectionTimeoutMax: 600 * time.Millisecond, Rand: rand.Int64N,
		}, usecase.NodeDeps{Storage: w, Peers: peers, Probe: peers, StateMachine: usecase.NewKVStateMachine(store, codec),
			Hub: hub, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := node.Run(ctx); err != nil {
				t.Error(err)
			}
		}()
		t.Cleanup(func() { cancel(); <-done; _ = w.Close() })
		h := handler.New(node, usecase.NewKV(node, store, codec), usecase.NewObserver(node, hub, true))
		handlers[id].Store(&h)
	}
	return c
}

func (c *cluster) kv(id raft.NodeID) raftv1connect.KvServiceClient {
	return raftv1connect.NewKvServiceClient(http.DefaultClient, c.urls[id])
}

func (c *cluster) observer(id raft.NodeID) raftv1connect.ObserverServiceClient {
	return raftv1connect.NewObserverServiceClient(http.DefaultClient, c.urls[id])
}

func (c *cluster) waitLeader(ctx context.Context, except raft.NodeID) raft.NodeID {
	c.t.Helper()
	for ctx.Err() == nil {
		for _, id := range c.ids {
			r, err := c.observer(id).GetStatus(ctx, connect.NewRequest(&raftv1.GetStatusRequest{}))
			if err == nil && id != except && r.Msg.GetStatus().GetRole() == raftv1.Role_ROLE_LEADER {
				return id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("Leader が選ばれない")
	return ""
}

func TestFailoverKeepsCommittedWrites(t *testing.T) {
	c := startCluster(t, 3, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	old := c.waitLeader(ctx, "")
	if _, err := c.kv(old).Put(ctx, connect.NewRequest(&raftv1.PutRequest{Key: "k", Value: "v"})); err != nil {
		t.Fatal(err)
	}

	for _, id := range c.ids {
		if id == old {
			continue
		}
		_, err := c.kv(id).Get(ctx, connect.NewRequest(&raftv1.GetRequest{Key: "k"}))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("Follower への Get: err = %v, want FailedPrecondition", err)
		}
	}

	stream, err := c.observer(old).Watch(ctx, connect.NewRequest(&raftv1.WatchRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	if !stream.Receive() || stream.Msg().GetStatus().GetId() != string(old) {
		t.Fatalf("Watch の最初が状態ではない: %v %v", stream.Msg(), stream.Err())
	}

	if _, err := c.observer(old).SetFault(ctx, connect.NewRequest(&raftv1.SetFaultRequest{Fault: &raftv1.Fault{Stopped: true}})); err != nil {
		t.Fatal(err)
	}
	cur := c.waitLeader(ctx, old)
	got, err := c.kv(cur).Get(ctx, connect.NewRequest(&raftv1.GetRequest{Key: "k"}))
	if err != nil || got.Msg.GetValue() != "v" {
		t.Fatalf("フェイルオーバー後の Get = %v, %v", got, err)
	}
	if _, err := c.kv(cur).Put(ctx, connect.NewRequest(&raftv1.PutRequest{Key: ""})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("空キーの Put: err = %v, want InvalidArgument", err)
	}
}

func TestAddAndRemoveMember(t *testing.T) {
	c := startCluster(t, 4, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	leader := c.waitLeader(ctx, "")
	admin := raftv1connect.NewClusterServiceClient(http.DefaultClient, c.urls[leader])

	// Put の成功は、就任直後のエントリがコミット済みで構成変更が可能なことを意味する。
	if _, err := c.kv(leader).Put(ctx, connect.NewRequest(&raftv1.PutRequest{Key: "k", Value: "v"})); err != nil {
		t.Fatal(err)
	}
	add := connect.NewRequest(&raftv1.AddMemberRequest{Id: "n3", Address: c.urls["n3"]})
	if _, err := admin.AddMember(ctx, add); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.AddMember(ctx, add); connect.CodeOf(err) != connect.CodeAlreadyExists && connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("二重の追加: err = %v", err)
	}
	for {
		r, err := c.observer("n3").GetStatus(ctx, connect.NewRequest(&raftv1.GetStatusRequest{}))
		if err != nil {
			t.Fatal(err)
		}
		ms := r.Msg.GetStatus().GetMembers()
		if len(ms) == 4 && ms[3].GetVoter() && r.Msg.GetStatus().GetCommitIndex() >= 4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Leader 自身を外しても、確定した変更は成功として返る。
	if _, err := admin.RemoveMember(ctx, connect.NewRequest(&raftv1.RemoveMemberRequest{Id: string(leader)})); err != nil {
		t.Fatal(err)
	}
	next := c.waitLeader(ctx, leader)
	got, err := c.kv(next).Get(ctx, connect.NewRequest(&raftv1.GetRequest{Key: "k"}))
	if err != nil || got.Msg.GetValue() != "v" {
		t.Fatalf("Get = %v, %v", got, err)
	}
}
