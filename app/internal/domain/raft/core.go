package raft

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	maxEntriesPerAppend = 256
	statusLogTail       = 16
)

type Config struct {
	ID NodeID
	// Bootstrap はクラスタを新規に作るときの構成。ログに EntryConfig が入るまで使う。
	// 既存クラスタに後から参加するノードでは、自身を含まないか、空にする。
	Bootstrap []Member
	// MinVoters は投票メンバー数の下限。
	MinVoters         int
	HeartbeatInterval time.Duration
	// 選挙タイムアウトは [ElectionTimeoutMin, ElectionTimeoutMax) の乱数。
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// Rand は [0, n) の乱数を返す。
	Rand func(n int64) int64
}

func (c Config) validate() error {
	seen := make(map[NodeID]bool, len(c.Bootstrap))
	for _, m := range c.Bootstrap {
		if m.ID == "" || seen[m.ID] {
			return fmt.Errorf("raft: Bootstrap に空または重複した ID がある: %q", m.ID)
		}
		seen[m.ID] = true
	}
	switch {
	case c.ID == "":
		return errors.New("raft: ID が必要")
	case c.MinVoters < 1:
		return errors.New("raft: MinVoters は 1 以上でなければならない")
	case c.HeartbeatInterval <= 0:
		return errors.New("raft: HeartbeatInterval は正でなければならない")
	case c.ElectionTimeoutMin <= c.HeartbeatInterval:
		return errors.New("raft: ElectionTimeoutMin は HeartbeatInterval より長くなければならない")
	case c.ElectionTimeoutMax <= c.ElectionTimeoutMin:
		return errors.New("raft: ElectionTimeoutMax は ElectionTimeoutMin より長くなければならない")
	case c.Rand == nil:
		return errors.New("raft: Rand が必要")
	}
	return nil
}

type progress struct {
	next, match Index
	// inflight の間は次を送らない（相手ごとに同時 1 リクエスト）。
	inflight bool
	// ackedRound は過半数の確認が取れた ReadIndex の世代。
	ackedRound uint64
	lastAck    time.Time
	// caughtUpSince はログが追いつき続けている開始時刻。遅れていればゼロ値。
	caughtUpSince time.Time
}

type configAt struct {
	index   Index
	members []Member
}

type pendingRead struct {
	round uint64
	index Index
}

// Core は 1 ノード分の Raft の状態機械。並行安全ではない。
type Core struct {
	cfg Config

	// 永続状態。log[0] は番兵で、log[i].Index == i が常に成り立つ。
	hard HardState
	log  []Entry
	// configs はログに現れた構成の履歴。末尾が有効で、configs[0] は Bootstrap。
	configs []configAt

	role        Role
	leaderID    NodeID
	commitIndex Index

	electionTimeout  time.Duration
	electionDeadline time.Time
	// leaderContact は最後に正当な Leader から連絡を受けた時刻。
	leaderContact time.Time

	votes map[NodeID]bool

	progress      map[NodeID]*progress
	nextHeartbeat time.Time
	termStart     Index
	round         uint64
	reads         []pendingRead

	fault   Fault
	effects Effects
}

func NewCore(cfg Config, hard HardState, entries []Entry, now time.Time) (*Core, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	c := &Core{
		cfg:     cfg,
		hard:    hard,
		log:     append([]Entry{{}}, entries...),
		configs: []configAt{{members: slices.Clone(cfg.Bootstrap)}},
	}
	for i, e := range c.log {
		if e.Index != Index(i) {
			return nil, fmt.Errorf("raft: ログが連続していない: 位置 %d に index %d", i, e.Index)
		}
		c.trackConfig(e)
	}
	c.resetElectionTimer(now)
	return c, nil
}

// TakeEffects は前回以降に溜まった作用を取り出す。
func (c *Core) TakeEffects() Effects {
	e := c.effects
	c.effects = Effects{}
	return e
}

// Tick は時間の経過を伝える。
func (c *Core) Tick(now time.Time) {
	switch {
	case c.fault.Stopped:
	case c.role == Leader:
		if !now.Before(c.nextHeartbeat) {
			c.broadcast(now)
		}
		c.promoteLearners(now)
	case c.isVoter(c.cfg.ID) && !now.Before(c.electionDeadline):
		c.startElection(now)
	}
}

// Propose はコマンドをログに追加する。コミットされたかは Effects.Committed で分かる。
func (c *Core) Propose(now time.Time, data []byte) (Index, Term, error) {
	if err := c.requireLeader(); err != nil {
		return 0, 0, err
	}
	index := c.appendAsLeader(Entry{Type: EntryCommand, Data: data})
	c.broadcast(now)
	c.advanceCommit()
	return index, c.hard.Term, nil
}

// AddMember はノードを Learner として加える。追いつけば Tick が投票メンバーに昇格させる。
func (c *Core) AddMember(now time.Time, id NodeID, address string) (Index, Term, error) {
	if err := c.requireConfigChangeable(); err != nil {
		return 0, 0, err
	}
	if c.findMember(id) >= 0 {
		return 0, 0, ErrMemberExists
	}
	members := append(slices.Clone(c.members()), Member{ID: id, Address: address})
	c.emit(Event{Type: EventMemberAdded, Peer: id})
	return c.changeConfig(now, members), c.hard.Term, nil
}

// RemoveMember はノードを外す。Leader 自身も外せ、その場合はコミット後に退任する。
func (c *Core) RemoveMember(now time.Time, id NodeID) (Index, Term, error) {
	if err := c.requireConfigChangeable(); err != nil {
		return 0, 0, err
	}
	i := c.findMember(id)
	if i < 0 {
		return 0, 0, ErrMemberNotFound
	}
	if c.members()[i].Voter && len(c.voters()) <= c.cfg.MinVoters {
		return 0, 0, ErrTooFewVoters
	}
	members := slices.Delete(slices.Clone(c.members()), i, i+1)
	c.emit(Event{Type: EventMemberRemoved, Peer: id})
	return c.changeConfig(now, members), c.hard.Term, nil
}

// requireConfigChangeable は、構成変更を始めても安全かを調べる。
// 一度に 1 台ずつ、かつ自 term のエントリをコミットした後に限ることで、
// 新旧どの構成の過半数同士も必ず 1 台以上重なる。
func (c *Core) requireConfigChangeable() error {
	if err := c.requireLeader(); err != nil {
		return err
	}
	if c.commitIndex < c.termStart || c.commitIndex < c.configs[len(c.configs)-1].index {
		return ErrConfigChangeInProgress
	}
	return nil
}

func (c *Core) changeConfig(now time.Time, members []Member) Index {
	index := c.appendAsLeader(Entry{Type: EntryConfig, Members: members})
	c.syncProgress()
	c.broadcast(now)
	c.advanceCommit()
	return index
}

// promoteLearners は、しばらく追いつき続けている Learner を 1 台だけ昇格させる。
func (c *Core) promoteLearners(now time.Time) {
	if c.requireConfigChangeable() != nil {
		return
	}
	for i, m := range c.members() {
		if m.Voter || m.ID == c.cfg.ID {
			continue
		}
		since := c.progress[m.ID].caughtUpSince
		if since.IsZero() || now.Sub(since) < c.cfg.ElectionTimeoutMin {
			continue
		}
		members := slices.Clone(c.members())
		members[i].Voter = true
		c.emit(Event{Type: EventMemberPromoted, Peer: m.ID})
		c.changeConfig(now, members)
		return
	}
}

// RequestRead は線形化可能な読み取りを予約する（Raft 博士論文 6.4 の ReadIndex）。
// 返した ID が Effects.ReadsReady に現れたら、ステートマシンを読んでよい。
func (c *Core) RequestRead(now time.Time) (uint64, error) {
	if err := c.requireLeader(); err != nil {
		return 0, err
	}
	c.round++
	// 就任直後は前 term のコミット位置を知らない可能性があるため、自 term の noop まで待つ。
	c.reads = append(c.reads, pendingRead{round: c.round, index: max(c.commitIndex, c.termStart)})
	c.broadcast(now)
	c.releaseReads()
	return c.round, nil
}

func (c *Core) requireLeader() error {
	if c.fault.Stopped {
		return ErrUnreachable
	}
	if c.role != Leader {
		return ErrNotLeader
	}
	return nil
}

// LeaderID は認識している Leader。不明なら空。
func (c *Core) LeaderID() NodeID { return c.leaderID }

func (c *Core) HandleVoteRequest(now time.Time, req VoteRequest) (VoteResponse, error) {
	if c.isCut() {
		return VoteResponse{}, ErrUnreachable
	}
	// Leader が健在なら term も上げずに拒否する（博士論文 4.2.3）。
	// 構成から外されたことを知らないノードが、選挙を繰り返して妨害するのを防ぐ。
	if c.hasActiveLeader(now) {
		c.emit(Event{Type: EventVoteDenied, Peer: req.CandidateID})
		return VoteResponse{Term: c.hard.Term}, nil
	}
	if req.Term > c.hard.Term {
		c.becomeFollower(now, req.Term, "")
	}
	granted := req.Term == c.hard.Term &&
		(c.hard.VotedFor == "" || c.hard.VotedFor == req.CandidateID) &&
		c.isUpToDate(req.LastLogIndex, req.LastLogTerm)
	if !granted {
		c.emit(Event{Type: EventVoteDenied, Peer: req.CandidateID})
		return VoteResponse{Term: c.hard.Term}, nil
	}
	if c.hard.VotedFor == "" {
		c.setHardState(HardState{Term: c.hard.Term, VotedFor: req.CandidateID})
	}
	c.resetElectionTimer(now)
	c.emit(Event{Type: EventVoteGranted, Peer: req.CandidateID})
	return VoteResponse{Term: c.hard.Term, Granted: true}, nil
}

func (c *Core) HandleAppendRequest(now time.Time, req AppendRequest) (AppendResponse, error) {
	if c.isCut() {
		return AppendResponse{}, ErrUnreachable
	}
	if req.Term < c.hard.Term {
		return AppendResponse{Term: c.hard.Term}, nil
	}
	c.becomeFollower(now, req.Term, req.LeaderID)
	c.leaderContact = now
	c.resetElectionTimer(now)

	if conflict, ok := c.matchPrev(req.PrevLogIndex, req.PrevLogTerm); !ok {
		return AppendResponse{Term: c.hard.Term, ConflictIndex: conflict}, nil
	}
	c.mergeEntries(req.Entries)

	// このリクエストで一致を確認できた範囲までしかコミットしてはならない。
	verified := req.PrevLogIndex + Index(len(req.Entries))
	c.commitTo(min(req.LeaderCommit, verified))
	return AppendResponse{Term: c.hard.Term, Success: true}, nil
}

func (c *Core) HandleVoteResponse(now time.Time, msg Message, resp VoteResponse) {
	if c.isCut() {
		return
	}
	if resp.Term > c.hard.Term {
		c.becomeFollower(now, resp.Term, "")
		return
	}
	if c.role != Candidate || msg.Vote.Term != c.hard.Term || !resp.Granted || c.votes[msg.To] {
		return
	}
	c.votes[msg.To] = true
	c.emit(Event{Type: EventVoteReceived, Peer: msg.To})
	c.tryBecomeLeader(now)
}

func (c *Core) HandleAppendResponse(now time.Time, msg Message, resp AppendResponse) {
	if c.isCut() {
		c.HandleSendFailure(msg)
		return
	}
	if resp.Term > c.hard.Term {
		c.becomeFollower(now, resp.Term, "")
		return
	}
	// 過去の term に送ったリクエストへの応答は、今の進捗とは無関係。
	if c.role != Leader || msg.Append.Term != c.hard.Term {
		return
	}
	p := c.progress[msg.To]
	if p == nil {
		return // 応答を待つ間に構成から外れた
	}
	p.inflight = false
	p.lastAck = now
	p.ackedRound = max(p.ackedRound, msg.round)
	if resp.Success {
		p.match = max(p.match, msg.Append.PrevLogIndex+Index(len(msg.Append.Entries)))
		p.next = p.match + 1
		if p.match < c.commitIndex {
			p.caughtUpSince = time.Time{}
		} else if p.caughtUpSince.IsZero() {
			p.caughtUpSince = now
		}
		c.advanceCommit()
		if c.role != Leader {
			return // 自身を外す構成がコミットされて退任した
		}
	} else {
		p.next = min(max(resp.ConflictIndex, p.match+1), c.lastIndex()+1)
	}
	c.releaseReads()

	behind := p.next <= c.lastIndex()
	readWaiting := len(c.reads) > 0 && p.ackedRound < c.round
	if !resp.Success || behind || readWaiting {
		c.sendAppend(msg.To)
	}
}

// HandleSendFailure は RPC が失敗したことを伝える。再送は次のハートビートに任せる。
func (c *Core) HandleSendFailure(msg Message) {
	if msg.Append != nil && c.role == Leader && msg.Append.Term == c.hard.Term {
		if p := c.progress[msg.To]; p != nil {
			p.inflight = false
			p.caughtUpSince = time.Time{}
		}
	}
}

// SetFault は障害状態を置き換える。停止すると、プロセスのクラッシュと同じく役割を失う。
func (c *Core) SetFault(now time.Time, f Fault) {
	wasStopped := c.fault.Stopped
	c.fault = f
	if f.Stopped && !wasStopped {
		c.dropRole()
		c.leaderID = ""
	}
	if !f.Stopped && wasStopped {
		c.resetElectionTimer(now)
	}
	c.emit(Event{Type: EventFaultChanged})
}

func (c *Core) Status(now time.Time) Status {
	s := Status{
		ID:           c.cfg.ID,
		Role:         c.role,
		Term:         c.hard.Term,
		VotedFor:     c.hard.VotedFor,
		LeaderID:     c.leaderID,
		CommitIndex:  c.commitIndex,
		LastLogIndex: c.lastIndex(),
		LogTail:      slices.Clone(c.log[max(1, len(c.log)-statusLogTail):]),
		Fault:        c.fault,
		Members:      slices.Clone(c.members()),
	}
	if c.role != Leader && !c.fault.Stopped && c.isVoter(c.cfg.ID) {
		s.ElectionTimeout = c.electionTimeout
		s.ElectionRemaining = max(0, c.electionDeadline.Sub(now))
	}
	for _, m := range c.members() {
		if c.role == Candidate && c.votes[m.ID] {
			s.Votes = append(s.Votes, m.ID)
		}
		if p := c.progress[m.ID]; p != nil {
			s.Peers = append(s.Peers, PeerProgress{ID: m.ID, Next: p.next, Match: p.match})
		}
	}
	return s
}

// --- 選挙 ---

func (c *Core) startElection(now time.Time) {
	c.role = Candidate
	c.leaderID = ""
	c.setHardState(HardState{Term: c.hard.Term + 1, VotedFor: c.cfg.ID})
	c.votes = map[NodeID]bool{c.cfg.ID: true}
	c.resetElectionTimer(now)
	c.emit(Event{Type: EventElectionStarted})

	for _, m := range c.voters() {
		if m.ID == c.cfg.ID {
			continue
		}
		if c.isCut() {
			c.emit(Event{Type: EventRPCDropped, Peer: m.ID})
			continue
		}
		c.emit(Event{Type: EventRequestVoteSent, Peer: m.ID})
		c.effects.Messages = append(c.effects.Messages, Message{To: m.ID, Address: m.Address, Vote: &VoteRequest{
			Term:         c.hard.Term,
			CandidateID:  c.cfg.ID,
			LastLogIndex: c.lastIndex(),
			LastLogTerm:  c.lastTerm(),
		}})
	}
	c.tryBecomeLeader(now)
}

func (c *Core) tryBecomeLeader(now time.Time) {
	granted := 0
	for _, m := range c.voters() {
		if c.votes[m.ID] {
			granted++
		}
	}
	if granted < c.quorum() {
		return
	}
	c.role = Leader
	c.leaderID = c.cfg.ID
	c.votes = nil
	c.progress = map[NodeID]*progress{}
	c.syncProgress()
	c.emit(Event{Type: EventBecameLeader})
	// 過去 term のエントリは数だけではコミットできない（論文 5.4.2）。
	// 自 term の noop をコミットすることで、それ以前もまとめて確定させる。
	// 最初の Leader は代わりに構成を書き、後から参加するノードにも伝わるようにする。
	first := Entry{Type: EntryNoop}
	if c.configs[len(c.configs)-1].index == 0 {
		first = Entry{Type: EntryConfig, Members: slices.Clone(c.members())}
	}
	c.termStart = c.appendAsLeader(first)
	c.broadcast(now)
	c.advanceCommit()
}

func (c *Core) becomeFollower(now time.Time, term Term, leader NodeID) {
	if term > c.hard.Term {
		c.setHardState(HardState{Term: term})
		c.leaderID = ""
	}
	if c.role != Follower {
		c.dropRole()
		c.resetElectionTimer(now)
		c.emit(Event{Type: EventSteppedDown, Peer: leader})
	}
	if leader != "" {
		c.leaderID = leader
	}
}

func (c *Core) dropRole() {
	if c.role == Leader {
		c.effects.LostLeadership = true
	}
	c.role = Follower
	c.votes = nil
	c.progress = nil
	c.reads = nil
}

// hasActiveLeader は、最短の選挙タイムアウト以内に Leader の健在を確認できたかを返す。
// 自身が Leader のときは、過半数から応答を得ているかで判定する。
func (c *Core) hasActiveLeader(now time.Time) bool {
	since := now.Add(-c.cfg.ElectionTimeoutMin)
	if c.role != Leader {
		return c.leaderID != "" && c.leaderContact.After(since)
	}
	return c.quorumValue(func(id NodeID) uint64 {
		if id == c.cfg.ID || c.progress[id].lastAck.After(since) {
			return 1
		}
		return 0
	}) == 1
}

// isUpToDate は相手のログが自分以上に新しいかを判定する（論文 5.4.1）。
func (c *Core) isUpToDate(index Index, term Term) bool {
	if term != c.lastTerm() {
		return term > c.lastTerm()
	}
	return index >= c.lastIndex()
}

func (c *Core) resetElectionTimer(now time.Time) {
	span := int64(c.cfg.ElectionTimeoutMax - c.cfg.ElectionTimeoutMin)
	c.electionTimeout = c.cfg.ElectionTimeoutMin + time.Duration(c.cfg.Rand(span))
	c.electionDeadline = now.Add(c.electionTimeout)
}

// --- ログ複製 ---

func (c *Core) appendAsLeader(e Entry) Index {
	e.Index, e.Term = c.lastIndex()+1, c.hard.Term
	c.log = append(c.log, e)
	c.trackConfig(e)
	c.effects.Update.Entries = append(c.effects.Update.Entries, e)
	return e.Index
}

func (c *Core) broadcast(now time.Time) {
	c.nextHeartbeat = now.Add(c.cfg.HeartbeatInterval)
	for _, m := range c.members() {
		if m.ID != c.cfg.ID {
			c.sendAppend(m.ID)
		}
	}
}

func (c *Core) sendAppend(to NodeID) {
	p := c.progress[to]
	if p.inflight {
		return
	}
	if c.isCut() {
		c.emit(Event{Type: EventRPCDropped, Peer: to})
		return
	}
	p.inflight = true
	prev := c.log[p.next-1]
	end := min(int(p.next)+maxEntriesPerAppend, len(c.log))
	entries := slices.Clone(c.log[p.next:end])
	c.effects.Messages = append(c.effects.Messages, Message{To: to, Address: c.members()[c.findMember(to)].Address, round: c.round, Append: &AppendRequest{
		Term:         c.hard.Term,
		LeaderID:     c.cfg.ID,
		PrevLogIndex: prev.Index,
		PrevLogTerm:  prev.Term,
		Entries:      entries,
		LeaderCommit: c.commitIndex,
	}})
	c.emit(Event{Type: EventAppendEntriesSent, Peer: to, EntryCount: len(entries)})
}

// matchPrev は直前のエントリが一致するか調べる。
// 不一致なら、矛盾した term の先頭（論文 5.3 の最適化）を返す。
func (c *Core) matchPrev(index Index, term Term) (conflict Index, ok bool) {
	if index > c.lastIndex() {
		return c.lastIndex() + 1, false
	}
	if c.log[index].Term == term {
		return 0, true
	}
	conflict = index
	for conflict > 1 && c.log[conflict-1].Term == c.log[index].Term {
		conflict--
	}
	return conflict, false
}

func (c *Core) mergeEntries(entries []Entry) {
	for i, e := range entries {
		if e.Index <= c.lastIndex() {
			if c.log[e.Index].Term == e.Term {
				// 遅れて届いた古いリクエストで新しいログを消さないよう、一致する分は触らない。
				continue
			}
			if e.Index <= c.commitIndex {
				panic(fmt.Sprintf("raft: コミット済みの index %d を上書きしようとした", e.Index))
			}
			c.log = slices.Clone(c.log[:e.Index])
			for c.configs[len(c.configs)-1].index >= e.Index {
				c.configs = c.configs[:len(c.configs)-1]
			}
			c.effects.Update.TruncateFrom = e.Index
			c.emit(Event{Type: EventLogTruncated, Index: e.Index})
		}
		c.log = append(c.log, entries[i:]...)
		for _, added := range entries[i:] {
			c.trackConfig(added)
		}
		c.effects.Update.Entries = append(c.effects.Update.Entries, entries[i:]...)
		return
	}
}

// advanceCommit は過半数に複製された自 term のエントリをコミットする。
func (c *Core) advanceCommit() {
	n := Index(c.quorumValue(func(id NodeID) uint64 {
		if id == c.cfg.ID {
			return uint64(c.lastIndex())
		}
		return uint64(c.progress[id].match)
	}))
	if n > c.commitIndex && c.log[n].Term == c.hard.Term {
		c.commitTo(n)
		c.releaseReads()
		// 自身を外す構成が確定したら役目は終わり（博士論文 4.2.2）。
		if c.findMember(c.cfg.ID) < 0 && c.configs[len(c.configs)-1].index <= n {
			c.dropRole()
			c.leaderID = ""
			c.emit(Event{Type: EventSteppedDown})
		}
	}
}

func (c *Core) commitTo(index Index) {
	if index <= c.commitIndex {
		return
	}
	c.effects.Committed = append(c.effects.Committed, c.log[c.commitIndex+1:index+1]...)
	c.commitIndex = index
	c.emit(Event{Type: EventCommitted, Index: index})
}

// releaseReads は、予約後も Leader だったと過半数に確認できた読み取りを解放する。
func (c *Core) releaseReads() {
	if len(c.reads) == 0 {
		return
	}
	confirmed := c.quorumValue(func(id NodeID) uint64 {
		if id == c.cfg.ID {
			return c.round
		}
		return c.progress[id].ackedRound
	})
	c.reads = slices.DeleteFunc(c.reads, func(r pendingRead) bool {
		ready := r.round <= confirmed && r.index <= c.commitIndex
		if ready {
			c.effects.ReadsReady = append(c.effects.ReadsReady, r.round)
		}
		return ready
	})
}

// --- 補助 ---

func (c *Core) setHardState(h HardState) {
	c.hard = h
	c.effects.Update.HardState = &h
}

func (c *Core) isCut() bool { return c.fault.Stopped || c.fault.Isolated }

// --- 構成 ---

func (c *Core) members() []Member { return c.configs[len(c.configs)-1].members }

func (c *Core) voters() []Member {
	return slices.DeleteFunc(slices.Clone(c.members()), func(m Member) bool { return !m.Voter })
}

func (c *Core) findMember(id NodeID) int {
	return slices.IndexFunc(c.members(), func(m Member) bool { return m.ID == id })
}

func (c *Core) isVoter(id NodeID) bool {
	i := c.findMember(id)
	return i >= 0 && c.members()[i].Voter
}

func (c *Core) quorum() int { return len(c.voters())/2 + 1 }

// quorumValue は、投票メンバーの過半数が到達している最大の値を返す。
func (c *Core) quorumValue(of func(NodeID) uint64) uint64 {
	var values []uint64
	for _, m := range c.voters() {
		values = append(values, of(m.ID))
	}
	slices.Sort(values)
	return values[len(values)-c.quorum()]
}

func (c *Core) trackConfig(e Entry) {
	if e.Type == EntryConfig {
		c.configs = append(c.configs, configAt{index: e.Index, members: e.Members})
	}
}

// syncProgress は進捗表を現在の構成に合わせる。
func (c *Core) syncProgress() {
	for id := range c.progress {
		if c.findMember(id) < 0 {
			delete(c.progress, id)
		}
	}
	for _, m := range c.members() {
		if m.ID != c.cfg.ID && c.progress[m.ID] == nil {
			c.progress[m.ID] = &progress{next: c.lastIndex() + 1}
		}
	}
}

// --- ログの端 ---

func (c *Core) lastIndex() Index { return Index(len(c.log) - 1) }
func (c *Core) lastTerm() Term   { return c.log[len(c.log)-1].Term }

func (c *Core) emit(e Event) {
	e.Term = c.hard.Term
	c.effects.Events = append(c.effects.Events, e)
}
