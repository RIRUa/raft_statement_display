// Package usecase は domain の Raft を実行し、アプリケーションの操作を提供する。
// 外部の技術（Connect、ファイル、protobuf）には、このファイルのポートを通してのみ触れる。
package usecase

import (
	"context"
	"errors"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

// LogStorage は Raft の永続状態を保存する。
type LogStorage interface {
	Load() (raft.HardState, []raft.Entry, error)
	// Save は、戻った時点で変更が永続化されていることを保証する。
	Save(raft.Update) error
}

// PeerClient は address のノードへ RPC を送る。
type PeerClient interface {
	RequestVote(ctx context.Context, address string, req raft.VoteRequest) (raft.VoteResponse, error)
	AppendEntries(ctx context.Context, address string, req raft.AppendRequest) (raft.AppendResponse, error)
}

// ClusterProbe は起動時に、address のノードが既にログを持っているかを調べる。
type ClusterProbe interface {
	HasLog(ctx context.Context, address string) (bool, error)
}

// StateMachine はコミット済みコマンドを index 順に受け取る。
type StateMachine interface {
	Apply(data []byte) error
}

// CommandCodec は KV コマンドとログのバイト列を相互変換する。
type CommandCodec interface {
	Encode(kv.Command) ([]byte, error)
	Decode([]byte) (kv.Command, error)
}

var (
	// ErrLeadershipLost のとき、提案がコミットされるかどうかは不明。
	ErrLeadershipLost = errors.New("処理中に Leader でなくなった（結果は不明）")
	ErrNodeStopped    = errors.New("ノードは終了した")
	ErrFaultDisabled  = errors.New("障害注入は無効化されている")
)

// NotLeaderError は、分かっていれば本来の Leader を伝える。
type NotLeaderError struct{ LeaderID raft.NodeID }

func (e *NotLeaderError) Error() string { return raft.ErrNotLeader.Error() }
func (e *NotLeaderError) Unwrap() error { return raft.ErrNotLeader }
