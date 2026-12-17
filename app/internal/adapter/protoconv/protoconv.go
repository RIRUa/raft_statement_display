// Package protoconv は domain の型と protobuf の型を相互変換する。
package protoconv

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	raftv1 "github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1"
	"github.com/RIRUa/raft_statement_display/app/internal/usecase"
)

func EntryToProto(e raft.Entry) *raftv1.Entry {
	return &raftv1.Entry{
		Index: uint64(e.Index), Term: uint64(e.Term), Type: entryTypes[e.Type],
		Data: e.Data, Members: membersToProto(e.Members),
	}
}

var entryTypes = map[raft.EntryType]raftv1.EntryType{
	raft.EntryNoop:    raftv1.EntryType_ENTRY_TYPE_NOOP,
	raft.EntryCommand: raftv1.EntryType_ENTRY_TYPE_COMMAND,
	raft.EntryConfig:  raftv1.EntryType_ENTRY_TYPE_CONFIG,
}

func membersToProto(ms []raft.Member) []*raftv1.Member {
	var out []*raftv1.Member
	for _, m := range ms {
		out = append(out, &raftv1.Member{Id: string(m.ID), Address: m.Address, Voter: m.Voter})
	}
	return out
}

func EntryFromProto(e *raftv1.Entry) (raft.Entry, error) {
	var t raft.EntryType
	switch e.GetType() {
	case raftv1.EntryType_ENTRY_TYPE_NOOP:
		t = raft.EntryNoop
	case raftv1.EntryType_ENTRY_TYPE_COMMAND:
		t = raft.EntryCommand
	case raftv1.EntryType_ENTRY_TYPE_CONFIG:
		t = raft.EntryConfig
	default:
		return raft.Entry{}, fmt.Errorf("未知のエントリ種別: %v", e.GetType())
	}
	var members []raft.Member
	for _, m := range e.GetMembers() {
		members = append(members, raft.Member{ID: raft.NodeID(m.GetId()), Address: m.GetAddress(), Voter: m.GetVoter()})
	}
	return raft.Entry{
		Index: raft.Index(e.GetIndex()), Term: raft.Term(e.GetTerm()), Type: t,
		Data: e.GetData(), Members: members,
	}, nil
}

func VoteRequestToProto(r raft.VoteRequest) *raftv1.RequestVoteRequest {
	return &raftv1.RequestVoteRequest{
		Term: uint64(r.Term), CandidateId: string(r.CandidateID),
		LastLogIndex: uint64(r.LastLogIndex), LastLogTerm: uint64(r.LastLogTerm),
	}
}

func VoteRequestFromProto(r *raftv1.RequestVoteRequest) raft.VoteRequest {
	return raft.VoteRequest{
		Term: raft.Term(r.GetTerm()), CandidateID: raft.NodeID(r.GetCandidateId()),
		LastLogIndex: raft.Index(r.GetLastLogIndex()), LastLogTerm: raft.Term(r.GetLastLogTerm()),
	}
}

func AppendRequestToProto(r raft.AppendRequest) *raftv1.AppendEntriesRequest {
	entries := make([]*raftv1.Entry, len(r.Entries))
	for i, e := range r.Entries {
		entries[i] = EntryToProto(e)
	}
	return &raftv1.AppendEntriesRequest{
		Term: uint64(r.Term), LeaderId: string(r.LeaderID),
		PrevLogIndex: uint64(r.PrevLogIndex), PrevLogTerm: uint64(r.PrevLogTerm),
		Entries: entries, LeaderCommit: uint64(r.LeaderCommit),
	}
}

func AppendRequestFromProto(r *raftv1.AppendEntriesRequest) (raft.AppendRequest, error) {
	entries := make([]raft.Entry, len(r.GetEntries()))
	for i, pe := range r.GetEntries() {
		e, err := EntryFromProto(pe)
		if err != nil {
			return raft.AppendRequest{}, err
		}
		// Core は連番を前提に位置を計算するため、境界で保証する。
		if want := raft.Index(r.GetPrevLogIndex()) + raft.Index(i) + 1; e.Index != want {
			return raft.AppendRequest{}, fmt.Errorf("エントリが連続していない: index %d, want %d", e.Index, want)
		}
		entries[i] = e
	}
	return raft.AppendRequest{
		Term: raft.Term(r.GetTerm()), LeaderID: raft.NodeID(r.GetLeaderId()),
		PrevLogIndex: raft.Index(r.GetPrevLogIndex()), PrevLogTerm: raft.Term(r.GetPrevLogTerm()),
		Entries: entries, LeaderCommit: raft.Index(r.GetLeaderCommit()),
	}, nil
}

// CommandCodec は usecase.CommandCodec の protobuf 実装。
type CommandCodec struct{}

func (CommandCodec) Encode(c kv.Command) ([]byte, error) {
	m := &raftv1.Command{}
	switch c.Op {
	case kv.OpPut:
		m.Op = &raftv1.Command_Put{Put: &raftv1.PutRequest{Key: c.Key, Value: c.Value}}
	case kv.OpDelete:
		m.Op = &raftv1.Command_Delete{Delete: &raftv1.DeleteRequest{Key: c.Key}}
	default:
		return nil, fmt.Errorf("未知の操作: %d", c.Op)
	}
	return proto.Marshal(m)
}

func (CommandCodec) Decode(data []byte) (kv.Command, error) {
	m := &raftv1.Command{}
	if err := proto.Unmarshal(data, m); err != nil {
		return kv.Command{}, fmt.Errorf("コマンドの復号: %w", err)
	}
	switch op := m.GetOp().(type) {
	case *raftv1.Command_Put:
		return kv.Command{Op: kv.OpPut, Key: op.Put.GetKey(), Value: op.Put.GetValue()}, nil
	case *raftv1.Command_Delete:
		return kv.Command{Op: kv.OpDelete, Key: op.Delete.GetKey()}, nil
	default:
		return kv.Command{}, fmt.Errorf("未知の操作: %T", op)
	}
}

var roles = map[raft.Role]raftv1.Role{
	raft.Follower:  raftv1.Role_ROLE_FOLLOWER,
	raft.Candidate: raftv1.Role_ROLE_CANDIDATE,
	raft.Leader:    raftv1.Role_ROLE_LEADER,
}

func StatusToProto(s raft.Status) *raftv1.NodeStatus {
	out := &raftv1.NodeStatus{
		Id: string(s.ID), Role: roles[s.Role], Term: uint64(s.Term),
		VotedFor: string(s.VotedFor), LeaderId: string(s.LeaderID),
		// 適用はコミットと同じステップで終わるため、外からは常に等しい。
		CommitIndex: uint64(s.CommitIndex), LastApplied: uint64(s.CommitIndex),
		LastLogIndex:        uint64(s.LastLogIndex),
		ElectionTimeoutMs:   millis(s.ElectionTimeout),
		ElectionRemainingMs: millis(s.ElectionRemaining),
		Votes:               nodeIDsToStrings(s.Votes),
		Fault:               &raftv1.Fault{Stopped: s.Fault.Stopped, Isolated: s.Fault.Isolated},
		Members:             membersToProto(s.Members),
	}
	for _, p := range s.Peers {
		out.Peers = append(out.Peers, &raftv1.PeerProgress{
			Id: string(p.ID), NextIndex: uint64(p.Next), MatchIndex: uint64(p.Match),
		})
	}
	for _, e := range s.LogTail {
		out.LogTail = append(out.LogTail, &raftv1.LogEntrySummary{
			Index: uint64(e.Index), Term: uint64(e.Term), Description: describe(e),
		})
	}
	return out
}

func millis(d time.Duration) uint32 { return uint32(d.Milliseconds()) }

func describe(e raft.Entry) string {
	switch e.Type {
	case raft.EntryNoop:
		return "NOOP"
	case raft.EntryConfig:
		return fmt.Sprintf("CONFIG %d台", len(e.Members))
	}
	c, err := CommandCodec{}.Decode(e.Data)
	if err != nil {
		return "?"
	}
	if c.Op == kv.OpDelete {
		return "DEL " + shorten(c.Key)
	}
	return fmt.Sprintf("PUT %s=%s", shorten(c.Key), shorten(c.Value))
}

// shorten は、大きな値が毎回の状態配信に乗らないようにする。
func shorten(s string) string {
	const limit = 24
	r := []rune(s)
	if len(r) <= limit {
		return s
	}
	return string(r[:limit]) + "…"
}

func FaultFromProto(f *raftv1.Fault) raft.Fault {
	return raft.Fault{Stopped: f.GetStopped(), Isolated: f.GetIsolated()}
}

func nodeIDsToStrings(ids []raft.NodeID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

var eventTypes = map[raft.EventType]raftv1.EventType{
	raft.EventElectionStarted:   raftv1.EventType_EVENT_TYPE_ELECTION_STARTED,
	raft.EventVoteGranted:       raftv1.EventType_EVENT_TYPE_VOTE_GRANTED,
	raft.EventVoteDenied:        raftv1.EventType_EVENT_TYPE_VOTE_DENIED,
	raft.EventVoteReceived:      raftv1.EventType_EVENT_TYPE_VOTE_RECEIVED,
	raft.EventBecameLeader:      raftv1.EventType_EVENT_TYPE_BECAME_LEADER,
	raft.EventSteppedDown:       raftv1.EventType_EVENT_TYPE_STEPPED_DOWN,
	raft.EventCommitted:         raftv1.EventType_EVENT_TYPE_COMMITTED,
	raft.EventLogTruncated:      raftv1.EventType_EVENT_TYPE_LOG_TRUNCATED,
	raft.EventFaultChanged:      raftv1.EventType_EVENT_TYPE_FAULT_CHANGED,
	raft.EventRequestVoteSent:   raftv1.EventType_EVENT_TYPE_REQUEST_VOTE_SENT,
	raft.EventAppendEntriesSent: raftv1.EventType_EVENT_TYPE_APPEND_ENTRIES_SENT,
	raft.EventRPCDropped:        raftv1.EventType_EVENT_TYPE_RPC_DROPPED,
	raft.EventMemberAdded:       raftv1.EventType_EVENT_TYPE_MEMBER_ADDED,
	raft.EventMemberPromoted:    raftv1.EventType_EVENT_TYPE_MEMBER_PROMOTED,
	raft.EventMemberRemoved:     raftv1.EventType_EVENT_TYPE_MEMBER_REMOVED,
}

func NotificationToProto(n usecase.Notification) *raftv1.WatchResponse {
	if n.Status != nil {
		return &raftv1.WatchResponse{Payload: &raftv1.WatchResponse_Status{Status: StatusToProto(*n.Status)}}
	}
	e := n.Event
	return &raftv1.WatchResponse{Payload: &raftv1.WatchResponse_Event{Event: &raftv1.RaftEvent{
		Seq: e.Seq, Time: timestamppb.New(e.Time), NodeId: string(e.NodeID), Term: uint64(e.Term),
		Type: eventTypes[e.Type], PeerId: string(e.Peer), Index: uint64(e.Index), EntryCount: uint32(e.EntryCount),
	}}}
}
