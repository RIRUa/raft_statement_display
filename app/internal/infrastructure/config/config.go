// Package config は環境変数から設定を読む。
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

type Config struct {
	NodeID     raft.NodeID
	Bootstrap  []raft.Member
	ListenAddr string
	DataDir    string

	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration

	FaultInjection bool
}

// Load は次の変数を読む。
//
//	NODE_ID               自ノードの ID（必須）
//	PEERS                 最初にクラスタを作る全ノード。"id=http://host:port" のカンマ区切り（必須）。
//	                      後から追加するノードにも同じ値を渡す（自身は含まれなくてよい）
//	LISTEN_ADDR           既定 ":8080"
//	DATA_DIR              既定 "./data"
//	HEARTBEAT_INTERVAL    既定 "300ms"
//	ELECTION_TIMEOUT_MIN  既定 "1500ms"
//	ELECTION_TIMEOUT_MAX  既定 "3s"
//	FAULT_INJECTION       既定 "false"
//
// 時間の既定値は、人の目で選挙を追えるよう一般的な値（数百 ms）より長い。
func Load() (Config, error) {
	var errs []error
	duration := func(key, def string) time.Duration {
		d, err := time.ParseDuration(env(key, def))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", key, err))
		}
		return d
	}
	c := Config{
		NodeID:             raft.NodeID(os.Getenv("NODE_ID")),
		ListenAddr:         env("LISTEN_ADDR", ":8080"),
		DataDir:            env("DATA_DIR", "./data"),
		HeartbeatInterval:  duration("HEARTBEAT_INTERVAL", "300ms"),
		ElectionTimeoutMin: duration("ELECTION_TIMEOUT_MIN", "1500ms"),
		ElectionTimeoutMax: duration("ELECTION_TIMEOUT_MAX", "3s"),
	}
	var err error
	if c.FaultInjection, err = strconv.ParseBool(env("FAULT_INJECTION", "false")); err != nil {
		errs = append(errs, fmt.Errorf("FAULT_INJECTION: %w", err))
	}
	for p := range strings.SplitSeq(os.Getenv("PEERS"), ",") {
		id, raw, ok := strings.Cut(strings.TrimSpace(p), "=")
		u, err := url.Parse(raw)
		if !ok || err != nil || u.Host == "" {
			errs = append(errs, fmt.Errorf("PEERS: %q は id=http://host:port の形式ではない", p))
			continue
		}
		c.Bootstrap = append(c.Bootstrap, raft.Member{ID: raft.NodeID(id), Address: raw, Voter: true})
	}
	return c, errors.Join(errs...)
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
