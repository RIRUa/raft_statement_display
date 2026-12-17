package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

const statusInterval = 100 * time.Millisecond

type NodeDeps struct {
	Storage      LogStorage
	Peers        PeerClient
	Probe        ClusterProbe
	StateMachine StateMachine
	Hub          *Hub
	Logger       *slog.Logger
}

type outcome struct {
	index raft.Index
	err   error
}

type proposal struct {
	term raft.Term
	done chan outcome
}

type task struct {
	run  func()
	done chan struct{}
}

// Node は raft.Core を 1 つの goroutine（Run）で動かす。
// 全ての操作を Run に集めるため、Core や下のフィールドにロックは要らない。
type Node struct {
	cfg  raft.Config
	deps NodeDeps
	core *raft.Core

	tasks   chan task
	stopped chan struct{}

	proposals  map[raft.Index]proposal
	reads      map[uint64]chan error
	eventSeq   uint64
	lastStatus time.Time
}

func NewNode(ctx context.Context, cfg raft.Config, deps NodeDeps) (*Node, error) {
	hard, entries, err := deps.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("永続状態の読み込み: %w", err)
	}
	blank := hard == (raft.HardState{}) && len(entries) == 0
	if blank && clusterExists(ctx, cfg.ID, cfg.Bootstrap, deps.Probe) {
		deps.Logger.Info("既存のクラスタを検出したため、参加を待つ")
		cfg.Bootstrap = nil
	}
	core, err := raft.NewCore(cfg, hard, entries, time.Now())
	if err != nil {
		return nil, err
	}
	return &Node{
		cfg: cfg, deps: deps, core: core,
		tasks:     make(chan task),
		stopped:   make(chan struct{}),
		proposals: map[raft.Index]proposal{},
		reads:     map[uint64]chan error{},
	}, nil
}

// Run は ctx が終わるまで動く。永続化に失敗したら、安全性を守るためエラーで終了する。
func (n *Node) Run(ctx context.Context) error {
	defer close(n.stopped)
	ticker := time.NewTicker(min(n.cfg.HeartbeatInterval/5, 20*time.Millisecond))
	defer ticker.Stop()
	for {
		var done chan struct{}
		select {
		case <-ctx.Done():
			return nil
		case t := <-n.tasks:
			t.run()
			done = t.done
		case <-ticker.C:
			n.core.Tick(time.Now())
			n.publishStatus()
		}
		if err := n.execute(ctx, n.core.TakeEffects()); err != nil {
			return err
		}
		// 永続化まで終えてから呼び出し元に応答させる。
		if done != nil {
			close(done)
		}
	}
}

func (n *Node) execute(ctx context.Context, e raft.Effects) error {
	if !e.Update.IsEmpty() {
		if err := n.deps.Storage.Save(e.Update); err != nil {
			return fmt.Errorf("永続化: %w", err)
		}
	}
	for _, ent := range e.Committed {
		if ent.Type == raft.EntryCommand {
			if err := n.deps.StateMachine.Apply(ent.Data); err != nil {
				return fmt.Errorf("index %d の適用: %w", ent.Index, err)
			}
		}
		if p, ok := n.proposals[ent.Index]; ok {
			delete(n.proposals, ent.Index)
			o := outcome{index: ent.Index}
			if p.term != ent.Term {
				o.err = ErrLeadershipLost
			}
			p.done <- o
		}
	}
	for _, id := range e.ReadsReady {
		if ch, ok := n.reads[id]; ok {
			delete(n.reads, id)
			ch <- nil
		}
	}
	// 自身を外す変更のように、コミットと同時に退任することがある。
	// 確定した提案を失敗と伝えないよう、コミットの処理を先に済ませる。
	if e.LostLeadership {
		n.failWaiters(ErrLeadershipLost)
	}
	for _, m := range e.Messages {
		go n.send(ctx, m)
	}
	for _, ev := range e.Events {
		n.publishEvent(ev)
	}
	return nil
}

func (n *Node) failWaiters(err error) {
	for i, p := range n.proposals {
		p.done <- outcome{err: err}
		delete(n.proposals, i)
	}
	for id, ch := range n.reads {
		ch <- err
		delete(n.reads, id)
	}
}

func (n *Node) send(ctx context.Context, m raft.Message) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.ElectionTimeoutMin/2)
	defer cancel()
	var handle func(now time.Time)
	if m.Vote != nil {
		resp, err := n.deps.Peers.RequestVote(ctx, m.Address, *m.Vote)
		if err == nil {
			handle = func(now time.Time) { n.core.HandleVoteResponse(now, m, resp) }
		}
	} else {
		resp, err := n.deps.Peers.AppendEntries(ctx, m.Address, *m.Append)
		if err == nil {
			handle = func(now time.Time) { n.core.HandleAppendResponse(now, m, resp) }
		}
	}
	if handle == nil {
		handle = func(time.Time) { n.core.HandleSendFailure(m) }
	}
	// 終了時以外のエラーは起きない。終了時は結果を捨ててよい。
	_ = n.do(context.Background(), func() { handle(time.Now()) })
}

// do は f を Run の goroutine で実行し、生じた変更の永続化まで待つ。
func (n *Node) do(ctx context.Context, f func()) error {
	t := task{run: f, done: make(chan struct{})}
	select {
	case n.tasks <- t:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopped:
		return ErrNodeStopped
	}
	select {
	case <-t.done:
		return nil
	case <-n.stopped:
		return ErrNodeStopped
	}
}

// --- 他ノードからの RPC ---

func (n *Node) RequestVote(ctx context.Context, req raft.VoteRequest) (resp raft.VoteResponse, err error) {
	if e := n.do(ctx, func() { resp, err = n.core.HandleVoteRequest(time.Now(), req) }); e != nil {
		return raft.VoteResponse{}, e
	}
	return resp, err
}

func (n *Node) AppendEntries(ctx context.Context, req raft.AppendRequest) (resp raft.AppendResponse, err error) {
	if e := n.do(ctx, func() { resp, err = n.core.HandleAppendRequest(time.Now(), req) }); e != nil {
		return raft.AppendResponse{}, e
	}
	return resp, err
}

// --- クライアント操作 ---

// Propose は data がコミットされ、適用されるまで待つ。
// ctx の期限切れや ErrLeadershipLost の場合、後からコミットされる可能性が残る。
func (n *Node) Propose(ctx context.Context, data []byte) (raft.Index, error) {
	return n.propose(ctx, func(now time.Time) (raft.Index, raft.Term, error) {
		return n.core.Propose(now, data)
	})
}

func (n *Node) propose(ctx context.Context, start func(now time.Time) (raft.Index, raft.Term, error)) (raft.Index, error) {
	done := make(chan outcome, 1)
	var err error
	if e := n.do(ctx, func() {
		var index raft.Index
		var term raft.Term
		if index, term, err = start(time.Now()); err != nil {
			err = n.withLeaderHint(err)
			return
		}
		n.proposals[index] = proposal{term: term, done: done}
	}); e != nil {
		return 0, e
	}
	if err != nil {
		return 0, err
	}
	select {
	case o := <-done:
		return o.index, o.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.stopped:
		return 0, ErrNodeStopped
	}
}

// ReadBarrier が成功した後にステートマシンを読めば、呼び出し以前の書き込みが全て見える。
func (n *Node) ReadBarrier(ctx context.Context) error {
	done := make(chan error, 1)
	var id uint64
	var err error
	if e := n.do(ctx, func() {
		if id, err = n.core.RequestRead(time.Now()); err != nil {
			err = n.withLeaderHint(err)
			return
		}
		n.reads[id] = done
	}); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopped:
		return ErrNodeStopped
	}
}

func (n *Node) withLeaderHint(err error) error {
	if errors.Is(err, raft.ErrNotLeader) {
		return &NotLeaderError{LeaderID: n.core.LeaderID()}
	}
	return err
}

// --- 観測と障害注入 ---

func (n *Node) Status(ctx context.Context) (s raft.Status, err error) {
	err = n.do(ctx, func() { s = n.core.Status(time.Now()) })
	return s, err
}

func (n *Node) SetFault(ctx context.Context, f raft.Fault) error {
	return n.do(ctx, func() { n.core.SetFault(time.Now(), f) })
}

func (n *Node) publishStatus() {
	now := time.Now()
	if now.Sub(n.lastStatus) < statusInterval || !n.deps.Hub.hasSubscribers() {
		return
	}
	n.lastStatus = now
	s := n.core.Status(now)
	n.deps.Hub.publish(Notification{Status: &s})
}

func (n *Node) publishEvent(e raft.Event) {
	n.eventSeq++
	n.deps.Hub.publish(Notification{Event: &NodeEvent{
		Event: e, Seq: n.eventSeq, Time: time.Now(), NodeID: n.cfg.ID,
	}})
	switch e.Type {
	case raft.EventElectionStarted, raft.EventBecameLeader, raft.EventSteppedDown:
		n.deps.Logger.Info("役割が変化", "event", eventNames[e.Type], "term", e.Term, "peer", e.Peer)
	case raft.EventFaultChanged:
		n.deps.Logger.Warn("障害状態が変化", "term", e.Term)
	}
}

var eventNames = map[raft.EventType]string{
	raft.EventElectionStarted: "election_started",
	raft.EventBecameLeader:    "became_leader",
	raft.EventSteppedDown:     "stepped_down",
}
