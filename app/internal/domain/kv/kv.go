// Package kv は Raft 上に載せる Key-Value ストアのドメインモデル。
package kv

import (
	"errors"
	"fmt"
	"sync"
)

const (
	MaxKeyBytes   = 256
	MaxValueBytes = 64 << 10
)

var ErrInvalidCommand = errors.New("kv: 不正なコマンド")

type Op int

const (
	OpPut Op = iota + 1
	OpDelete
)

type Command struct {
	Op    Op
	Key   string
	Value string
}

func (c Command) Validate() error {
	switch {
	case c.Op != OpPut && c.Op != OpDelete:
		return fmt.Errorf("%w: 未知の操作 %d", ErrInvalidCommand, c.Op)
	case c.Key == "" || len(c.Key) > MaxKeyBytes:
		return fmt.Errorf("%w: キーは 1〜%d バイト", ErrInvalidCommand, MaxKeyBytes)
	case len(c.Value) > MaxValueBytes:
		return fmt.Errorf("%w: 値は %d バイト以下", ErrInvalidCommand, MaxValueBytes)
	}
	return nil
}

// Store はコミット済みコマンドを順に適用した結果。並行安全。
type Store struct {
	mu   sync.RWMutex
	data map[string]string
}

func NewStore() *Store { return &Store{data: map[string]string{}} }

func (s *Store) Apply(c Command) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
	case OpDelete:
		delete(s.data, c.Key)
	}
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}
