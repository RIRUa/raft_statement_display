// Package raft は Raft 合意アルゴリズムの純粋な実装。
//
// 時刻は引数で受け取り、I/O・goroutine・通信・protobuf を一切知らない。
// 外部への作用は Effects として返し、実行は usecase 層に任せる。
package raft

import (
	"errors"
	"time"
)

type (
	NodeID string
	Term   uint64
	// Index は 1 始まりのログ位置。0 は「エントリなし」。
	Index uint64
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type EntryType int

const (
	// EntryNoop は Leader 就任直後に書く空エントリ。
	EntryNoop EntryType = iota
	EntryCommand
	// EntryConfig はクラスタの構成。コミットを待たず、ログに入った時点で有効になる。
	EntryConfig
)

// Member はクラスタの 1 ノード。
type Member struct {
	ID      NodeID
	Address string
	// Voter が false なら Learner。複製は受けるが、選挙にも過半数にも数えない。
	Voter bool
}

type Entry struct {
	Index Index
	Term  Term
	Type  EntryType
	// Data は EntryCommand のコマンド。
	Data []byte
	// Members は EntryConfig の全メンバー。
	Members []Member
}

// HardState は RPC に応答する前に永続化すべき状態。
type HardState struct {
	Term     Term
	VotedFor NodeID
}

type VoteRequest struct {
	Term         Term
	CandidateID  NodeID
	LastLogIndex Index
	LastLogTerm  Term
}

type VoteResponse struct {
	Term    Term
	Granted bool
}

type AppendRequest struct {
	Term         Term
	LeaderID     NodeID
	PrevLogIndex Index
	PrevLogTerm  Term
	Entries      []Entry
	LeaderCommit Index
}

type AppendResponse struct {
	Term    Term
	Success bool
	// ConflictIndex は失敗時に Leader が次に送るべき位置。
	ConflictIndex Index
}

// Message は送信すべき RPC。Vote と Append のどちらか一方だけが非 nil。
type Message struct {
	To      NodeID
	Address string
	Vote    *VoteRequest
	Append  *AppendRequest
	// round は ReadIndex の判定に使う送信時点の世代。ネットワークには流れない。
	round uint64
}

// Fault は障害注入の状態。
type Fault struct {
	// Stopped の間は RPC にもタイマーにも反応しない。
	Stopped bool
	// Isolated の間は他ノードとの通信を双方向に遮断する。
	Isolated bool
}

type EventType int

const (
	EventElectionStarted EventType = iota + 1
	EventVoteGranted
	EventVoteDenied
	EventVoteReceived
	EventBecameLeader
	EventSteppedDown
	EventCommitted
	EventLogTruncated
	EventFaultChanged
	EventRequestVoteSent
	EventAppendEntriesSent
	EventRPCDropped
	EventMemberAdded
	EventMemberPromoted
	EventMemberRemoved
)

// Event は可視化のための出来事。合意の正しさには影響しない。
type Event struct {
	Type       EventType
	Term       Term
	Peer       NodeID
	Index      Index
	EntryCount int
}

// Update は 1 ステップで永続化すべき変更。TruncateFrom、Entries の順に適用する。
type Update struct {
	HardState *HardState
	// TruncateFrom が 0 でなければ、その位置以降を捨てる。
	TruncateFrom Index
	Entries      []Entry
}

func (u Update) IsEmpty() bool {
	return u.HardState == nil && u.TruncateFrom == 0 && len(u.Entries) == 0
}

// Effects は Core の操作で生じた作用。
// 呼び出し側は必ず Update の永続化を終えてから、残りの実行と RPC への応答を行う。
type Effects struct {
	Update Update
	// LostLeadership なら、待機中の提案と読み取りを失敗させる。
	LostLeadership bool
	Committed      []Entry
	// ReadsReady は Committed の適用後に実行してよい読み取りの ID。
	ReadsReady []uint64
	Messages   []Message
	Events     []Event
}

type PeerProgress struct {
	ID          NodeID
	Next, Match Index
}

// Status はある時点の状態の写し。
type Status struct {
	ID                NodeID
	Role              Role
	Term              Term
	VotedFor          NodeID
	LeaderID          NodeID
	CommitIndex       Index
	LastLogIndex      Index
	ElectionTimeout   time.Duration
	ElectionRemaining time.Duration
	Votes             []NodeID
	Peers             []PeerProgress
	LogTail           []Entry
	Fault             Fault
	Members           []Member
}

var (
	ErrNotLeader = errors.New("raft: このノードは Leader ではない")
	// ErrUnreachable は障害注入により通信できないことを表す。
	ErrUnreachable = errors.New("raft: 障害注入により到達できない")
	// ErrConfigChangeInProgress は、前の構成変更か就任直後のエントリが未コミットであることを表す。
	ErrConfigChangeInProgress = errors.New("raft: 前の構成変更が確定していない")
	ErrMemberExists           = errors.New("raft: 既に参加しているノード")
	ErrMemberNotFound         = errors.New("raft: 参加していないノード")
	ErrTooFewVoters           = errors.New("raft: 投票メンバーをこれ以上減らせない")
)
