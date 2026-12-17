package usecase

import (
	"context"
	"fmt"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

// ReplicatedLog は KV から見た Raft。
type ReplicatedLog interface {
	Propose(ctx context.Context, data []byte) (raft.Index, error)
	ReadBarrier(ctx context.Context) error
}

// KV は複製された Key-Value ストアの操作。
type KV struct {
	log   ReplicatedLog
	store *kv.Store
	codec CommandCodec
}

func NewKV(log ReplicatedLog, store *kv.Store, codec CommandCodec) *KV {
	return &KV{log: log, store: store, codec: codec}
}

// Execute は書き込みを複製し、適用後にそのログ位置を返す。
func (u *KV) Execute(ctx context.Context, c kv.Command) (raft.Index, error) {
	// 不正なコマンドは全ノードで適用に失敗するため、ログに入れる前に弾く。
	if err := c.Validate(); err != nil {
		return 0, err
	}
	data, err := u.codec.Encode(c)
	if err != nil {
		return 0, fmt.Errorf("コマンドの符号化: %w", err)
	}
	return u.log.Propose(ctx, data)
}

func (u *KV) Get(ctx context.Context, key string) (value string, found bool, err error) {
	if err := u.log.ReadBarrier(ctx); err != nil {
		return "", false, err
	}
	value, found = u.store.Get(key)
	return value, found, nil
}

// KVStateMachine はコミット済みエントリを kv.Store に適用する。
type KVStateMachine struct {
	store *kv.Store
	codec CommandCodec
}

func NewKVStateMachine(store *kv.Store, codec CommandCodec) *KVStateMachine {
	return &KVStateMachine{store: store, codec: codec}
}

func (m *KVStateMachine) Apply(data []byte) error {
	c, err := m.codec.Decode(data)
	if err != nil {
		return err
	}
	m.store.Apply(c)
	return nil
}
