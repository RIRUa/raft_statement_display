package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"
)

// sim は時計とネットワークを決定的に進めるシミュレータ。
type sim struct {
	t         *testing.T
	rng       *rand.Rand
	now       time.Time
	ids       []NodeID
	bootstrap []Member
	cut       map[[2]NodeID]bool
	cores     map[NodeID]*Core
	disk      map[NodeID]*disk
	queue     []func()
	lossRate  float64
	committed []Entry         // 全ノードで一致すべきコミット済みログ
	leaders   map[Term]NodeID // Election Safety の検査用
	reads     map[NodeID][]uint64
}

type disk struct {
	hard HardState
	log  []Entry
}

func newSim(t *testing.T, n int, seed int64) *sim {
	s := &sim{
		t: t, rng: rand.New(rand.NewSource(seed)), now: time.Unix(0, 0),
		cores: map[NodeID]*Core{}, disk: map[NodeID]*disk{},
		cut: map[[2]NodeID]bool{}, leaders: map[Term]NodeID{}, reads: map[NodeID][]uint64{},
	}
	for i := range n {
		s.bootstrap = append(s.bootstrap, Member{ID: NodeID(fmt.Sprintf("n%d", i)), Voter: true})
	}
	for _, m := range s.bootstrap {
		s.start(m.ID)
	}
	return s
}

func (s *sim) start(id NodeID) {
	s.ids = append(s.ids, id)
	s.disk[id] = &disk{}
	s.restart(id)
}

// restart は永続状態だけを残してノードを作り直す。
func (s *sim) restart(id NodeID) {
	d := s.disk[id]
	c, err := NewCore(Config{
		ID: id, Bootstrap: s.bootstrap, MinVoters: len(s.bootstrap)/2 + 1, HeartbeatInterval: 20 * time.Millisecond,
		ElectionTimeoutMin: 100 * time.Millisecond, ElectionTimeoutMax: 200 * time.Millisecond,
		Rand: s.rng.Int63n,
	}, d.hard, slices.Clone(d.log), s.now)
	if err != nil {
		s.t.Fatal(err)
	}
	s.cores[id] = c
}

func (s *sim) flush(id NodeID) {
	c, d := s.cores[id], s.disk[id]
	e := c.TakeEffects()
	if h := e.Update.HardState; h != nil {
		d.hard = *h
	}
	if from := e.Update.TruncateFrom; from > 0 {
		d.log = slices.Clone(d.log[:from-1])
	}
	d.log = append(d.log, e.Update.Entries...)
	s.reads[id] = append(s.reads[id], e.ReadsReady...)

	for _, ent := range e.Committed {
		if int(ent.Index) <= len(s.committed) {
			want := s.committed[ent.Index-1]
			if want.Term != ent.Term || string(want.Data) != string(ent.Data) {
				s.t.Fatalf("%s: コミット済みログが不一致 index=%d: %v != %v", id, ent.Index, ent, want)
			}
			continue
		}
		s.committed = append(s.committed, ent)
	}
	for _, ev := range e.Events {
		if ev.Type == EventBecameLeader {
			if prev, ok := s.leaders[ev.Term]; ok && prev != id {
				s.t.Fatalf("term %d に Leader が 2 人: %s, %s", ev.Term, prev, id)
			}
			s.leaders[ev.Term] = id
		}
	}
	for _, m := range e.Messages {
		s.queue = append(s.queue, func() { s.deliver(id, c, m) })
	}
}

func (s *sim) deliver(from NodeID, sender *Core, m Message) {
	if s.cores[from] != sender {
		return // 送信後に再起動した
	}
	defer s.flush(from)
	lost := func() bool { return s.cut[[2]NodeID{from, m.To}] || s.rng.Float64() < s.lossRate }
	if lost() {
		sender.HandleSendFailure(m)
		return
	}
	to := s.cores[m.To]
	if m.Vote != nil {
		resp, err := to.HandleVoteRequest(s.now, *m.Vote)
		s.flush(m.To)
		if err != nil || lost() {
			sender.HandleSendFailure(m)
			return
		}
		sender.HandleVoteResponse(s.now, m, resp)
		return
	}
	resp, err := to.HandleAppendRequest(s.now, *m.Append)
	s.flush(m.To)
	if err != nil || lost() {
		sender.HandleSendFailure(m)
		return
	}
	sender.HandleAppendResponse(s.now, m, resp)
}

func (s *sim) step() {
	s.now = s.now.Add(5 * time.Millisecond)
	for _, id := range s.ids {
		s.cores[id].Tick(s.now)
		s.flush(id)
	}
	batch := s.queue
	s.queue = nil
	s.rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	for _, f := range batch {
		// 一部を次回以降に遅らせ、順序の入れ替わりも起こす。
		if s.lossRate > 0 && s.rng.Float64() < 0.2 {
			s.queue = append(s.queue, f)
			continue
		}
		f()
	}
}

func (s *sim) run(d time.Duration) {
	for end := s.now.Add(d); s.now.Before(end); {
		s.step()
	}
}

func (s *sim) leader() NodeID {
	s.t.Helper()
	var best NodeID
	for _, id := range s.ids {
		c := s.cores[id]
		if c.role == Leader && (best == "" || c.hard.Term > s.cores[best].hard.Term) {
			best = id
		}
	}
	if best == "" {
		s.t.Fatal("Leader がいない")
	}
	return best
}

func (s *sim) propose(id NodeID, data string) Index {
	s.t.Helper()
	i, _, err := s.cores[id].Propose(s.now, []byte(data))
	if err != nil {
		s.t.Fatal(err)
	}
	s.flush(id)
	return i
}

func (s *sim) fault(id NodeID, f Fault) {
	s.t.Helper()
	s.cores[id].SetFault(s.now, f)
	s.flush(id)
}

func TestElectsSingleLeaderAndReplicates(t *testing.T) {
	s := newSim(t, 5, 1)
	s.run(time.Second)
	l := s.leader()
	i := s.propose(l, "a")
	s.run(200 * time.Millisecond)
	for _, id := range s.ids {
		c := s.cores[id]
		if c.commitIndex != i || c.leaderID != l {
			t.Errorf("%s: commit=%d leader=%s, want %d %s", id, c.commitIndex, c.leaderID, i, l)
		}
	}
}

func TestSingleNodeCluster(t *testing.T) {
	s := newSim(t, 1, 1)
	s.run(time.Second)
	s.propose("n0", "a")
	id, err := s.cores["n0"].RequestRead(s.now)
	s.flush("n0")
	if err != nil || !slices.Contains(s.reads["n0"], id) || len(s.committed) != 2 {
		t.Fatalf("err=%v reads=%v committed=%v", err, s.reads, s.committed)
	}
}

func TestIsolatedLeaderCannotCommitAndIsOverwritten(t *testing.T) {
	s := newSim(t, 5, 2)
	s.run(time.Second)
	old := s.leader()
	s.fault(old, Fault{Isolated: true})
	lost := s.propose(old, "lost")
	readID, err := s.cores[old].RequestRead(s.now)
	if err != nil {
		t.Fatal(err)
	}
	s.run(time.Second)

	if s.cores[old].commitIndex >= lost {
		t.Fatal("孤立した Leader がコミットした")
	}
	if slices.Contains(s.reads[old], readID) {
		t.Fatal("孤立した Leader が読み取りを許可した（古い値を返しうる）")
	}
	cur := s.leader()
	if cur == old {
		t.Fatal("新しい Leader が選ばれていない")
	}
	s.propose(cur, "kept")
	s.run(200 * time.Millisecond)

	s.fault(old, Fault{})
	s.run(time.Second)
	if got, want := len(s.disk[old].log), len(s.committed); got != want {
		t.Fatalf("復帰したノードのログ長 = %d, want %d", got, want)
	}
	for _, e := range s.committed {
		if string(e.Data) == "lost" {
			t.Fatal("未コミットのエントリが残った")
		}
	}
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	s := newSim(t, 5, 3)
	for _, id := range s.ids[:3] {
		s.fault(id, Fault{Stopped: true})
	}
	s.run(2 * time.Second)
	if len(s.leaders) != 0 {
		t.Fatalf("過半数なしで Leader が選ばれた: %v", s.leaders)
	}
	s.fault(s.ids[0], Fault{})
	s.run(2 * time.Second)
	s.leader()
}

var abc = []Member{{ID: "a", Voter: true}, {ID: "b", Voter: true}, {ID: "c", Voter: true}}

func TestVoteDeniedForStaleLog(t *testing.T) {
	now := time.Unix(0, 0)
	c, err := NewCore(Config{ID: "a", Bootstrap: abc, MinVoters: 2, HeartbeatInterval: 1,
		ElectionTimeoutMin: 2, ElectionTimeoutMax: 3, Rand: func(int64) int64 { return 0 }},
		HardState{Term: 2}, []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		req  VoteRequest
		want bool
	}{
		{"長いが term が古い", VoteRequest{Term: 3, CandidateID: "b", LastLogIndex: 9, LastLogTerm: 1}, false},
		{"同じ term で短い", VoteRequest{Term: 4, CandidateID: "b", LastLogIndex: 1, LastLogTerm: 2}, false},
		{"同等", VoteRequest{Term: 5, CandidateID: "b", LastLogIndex: 2, LastLogTerm: 2}, true},
		{"同じ term で二重投票", VoteRequest{Term: 5, CandidateID: "c", LastLogIndex: 9, LastLogTerm: 5}, false},
		{"同じ相手の再送", VoteRequest{Term: 5, CandidateID: "b", LastLogIndex: 2, LastLogTerm: 2}, true},
		{"古い term", VoteRequest{Term: 1, CandidateID: "b", LastLogIndex: 9, LastLogTerm: 9}, false},
	} {
		resp, err := c.HandleVoteRequest(now, tc.req)
		if err != nil || resp.Granted != tc.want {
			t.Errorf("%s: granted=%v err=%v, want %v", tc.name, resp.Granted, err, tc.want)
		}
	}
}

// 過去 term のエントリは、過半数にあっても自 term のコミットなしには確定しない（論文 Figure 8）。
func TestDoesNotCommitPreviousTermByCounting(t *testing.T) {
	now := time.Unix(0, 0)
	c, err := NewCore(Config{ID: "a", Bootstrap: abc, MinVoters: 2, HeartbeatInterval: 1,
		ElectionTimeoutMin: 2, ElectionTimeoutMax: 3, Rand: func(int64) int64 { return 0 }},
		HardState{Term: 2}, []Entry{{Index: 1, Term: 2}}, now)
	if err != nil {
		t.Fatal(err)
	}
	c.Tick(now.Add(5))
	c.HandleVoteResponse(now, Message{To: "b", Vote: &VoteRequest{Term: 3}}, VoteResponse{Term: 3, Granted: true})
	if c.role != Leader {
		t.Fatal("Leader になっていない")
	}
	old := Message{To: "b", Append: &AppendRequest{Term: 3, Entries: []Entry{{Index: 1, Term: 2}}}}
	c.HandleAppendResponse(now, old, AppendResponse{Term: 3, Success: true})
	if c.commitIndex != 0 {
		t.Fatalf("過去 term を数だけでコミットした: %d", c.commitIndex)
	}
	noop := Message{To: "b", Append: &AppendRequest{Term: 3, PrevLogIndex: 1, Entries: []Entry{{Index: 2, Term: 3}}}}
	c.HandleAppendResponse(now, noop, AppendResponse{Term: 3, Success: true})
	if c.commitIndex != 2 {
		t.Fatalf("commit = %d, want 2", c.commitIndex)
	}
}

func (s *sim) change(f func(*Core) (Index, Term, error)) {
	s.t.Helper()
	l := s.leader()
	if _, _, err := f(s.cores[l]); err != nil {
		s.t.Fatal(err)
	}
	s.flush(l)
}

func (s *sim) voters() int { return len(s.cores[s.leader()].voters()) }

func TestAddedNodeBecomesVoterAfterCatchingUp(t *testing.T) {
	s := newSim(t, 3, 4)
	s.run(time.Second)
	for i := range 600 { // 1 回の送信上限を超える量
		s.propose(s.leader(), fmt.Sprint(i))
	}
	s.start("new")
	s.run(time.Second)
	if c := s.cores["new"]; c.hard.Term != 0 {
		t.Fatal("参加前のノードが選挙を始めた")
	}
	s.change(func(c *Core) (Index, Term, error) { return c.AddMember(s.now, "new", "addr") })
	if s.voters() != 3 {
		t.Fatal("追いつく前に投票メンバーになった")
	}
	if _, _, err := s.cores[s.leader()].AddMember(s.now, "x", ""); !errors.Is(err, ErrConfigChangeInProgress) {
		t.Fatalf("同時に 2 つの構成変更を受け付けた: %v", err)
	}
	s.run(time.Second)
	if c := s.cores["new"]; s.voters() != 4 || !c.isVoter("new") || int(c.commitIndex) != len(s.committed) {
		t.Fatalf("voters=%d commit=%d/%d", s.voters(), c.commitIndex, len(s.committed))
	}
}

func TestDeadLearnerDoesNotAffectQuorum(t *testing.T) {
	s := newSim(t, 3, 5)
	s.run(time.Second)
	s.start("dead")
	s.fault("dead", Fault{Stopped: true})
	s.change(func(c *Core) (Index, Term, error) { return c.AddMember(s.now, "dead", "") })
	s.run(time.Second)
	i := s.propose(s.leader(), "a")
	s.run(200 * time.Millisecond)
	if s.voters() != 3 || s.cores[s.leader()].commitIndex != i {
		t.Fatal("応答しない Learner が昇格したか、コミットを妨げた")
	}
}

func TestRemovingLeaderHandsOver(t *testing.T) {
	s := newSim(t, 5, 6)
	s.run(time.Second)
	old := s.leader()
	s.change(func(c *Core) (Index, Term, error) { return c.RemoveMember(s.now, old) })
	s.run(time.Second)
	if s.leader() == old || s.cores[old].role == Leader || s.voters() != 4 {
		t.Fatalf("leader=%s old=%s voters=%d", s.leader(), old, s.voters())
	}
}

// 外されたことを知らないノードが選挙を始めても、健在な Leader は退任しない。
func TestRemovedNodeCannotDisrupt(t *testing.T) {
	s := newSim(t, 5, 7)
	s.run(time.Second)
	l := s.leader()
	victim := s.ids[0]
	if victim == l {
		victim = s.ids[1]
	}
	s.fault(victim, Fault{Isolated: true})
	s.change(func(c *Core) (Index, Term, error) { return c.RemoveMember(s.now, victim) })
	s.run(time.Second)
	s.fault(victim, Fault{})
	term := s.cores[l].hard.Term
	s.run(3 * time.Second)
	if s.cores[victim].hard.Term <= term {
		t.Fatal("前提が崩れている: 外されたノードが選挙を始めていない")
	}
	if s.leader() != l && s.cores[l].role != Leader || s.cores[l].hard.Term != term {
		t.Fatal("外されたノードが Leader を退任させた")
	}
}

func TestCannotShrinkBelowMinVoters(t *testing.T) {
	s := newSim(t, 3, 8)
	s.run(time.Second)
	s.change(func(c *Core) (Index, Term, error) { return c.RemoveMember(s.now, "n0") })
	s.run(time.Second)
	l := s.leader()
	if _, _, err := s.cores[l].RemoveMember(s.now, "n1"); !errors.Is(err, ErrTooFewVoters) {
		t.Fatalf("err = %v, want ErrTooFewVoters", err)
	}
}

// 損失・遅延・分断・再起動・構成変更を無作為に起こし、
// flush 内の安全性検査と最終的な収束を確かめる。
func TestChaos(t *testing.T) {
	changes := 0
	for seed := range int64(200) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s := newSim(t, 5, seed)
			s.start("n5")
			s.start("n6")
			s.lossRate = 0.1
			for i := range 2000 {
				s.step()
				id := s.ids[s.rng.Intn(len(s.ids))]
				peer := s.ids[s.rng.Intn(len(s.ids))]
				c := s.cores[id]
				if c.role == Leader {
					s.propose(id, fmt.Sprintf("%d", i))
					if s.rng.Float64() < 0.2 {
						var err error
						if c.findMember(peer) < 0 {
							_, _, err = c.AddMember(s.now, peer, "")
						} else {
							_, _, err = c.RemoveMember(s.now, peer)
						}
						if err == nil {
							changes++
						}
						s.flush(id)
					}
				}
				switch r := s.rng.Float64(); {
				case r < 0.01:
					s.restart(id)
				case r < 0.015:
					s.fault(id, Fault{Stopped: true})
				case r < 0.02:
					s.fault(id, Fault{Isolated: true})
				case r < 0.06:
					s.fault(id, Fault{})
				case r < 0.09:
					s.cut[[2]NodeID{id, peer}] = true
				case r < 0.10:
					clear(s.cut)
				}
			}
			if len(s.committed) < 20 || len(s.leaders) < 2 {
				t.Fatalf("障害が強すぎて検査になっていない: commit=%d leaders=%d", len(s.committed), len(s.leaders))
			}
			s.lossRate = 0
			clear(s.cut)
			for _, id := range s.ids {
				s.fault(id, Fault{})
			}
			s.run(3 * time.Second)
			want := s.propose(s.leader(), "final")
			s.run(time.Second)
			for _, m := range s.cores[s.leader()].members() {
				if got := s.cores[m.ID].commitIndex; got < want {
					t.Errorf("%s: commit = %d, want >= %d", m.ID, got, want)
				}
			}
		})
	}
	if changes < 200 {
		t.Errorf("構成変更が少なすぎる: %d", changes)
	}
}
