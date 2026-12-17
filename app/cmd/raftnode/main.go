// raftnode は Raft クラスタの 1 ノード。依存の組み立てだけを行う。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RIRUa/raft_statement_display/app/internal/adapter/handler"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/peerclient"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/protoconv"
	"github.com/RIRUa/raft_statement_display/app/internal/adapter/wal"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/kv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	"github.com/RIRUa/raft_statement_display/app/internal/infrastructure/config"
	"github.com/RIRUa/raft_statement_display/app/internal/usecase"
)

func main() {
	if err := run(); err != nil {
		slog.Error("異常終了", "error", err)
		os.Exit(1)
	}
}

func run() (err error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("設定: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("node", cfg.NodeID)

	storage, err := wal.Open(cfg.DataDir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, storage.Close()) }()

	store, codec, hub := kv.NewStore(), protoconv.CommandCodec{}, usecase.NewHub()
	peers := peerclient.New()
	node, err := usecase.NewNode(ctx, raft.Config{
		ID:        cfg.NodeID,
		Bootstrap: cfg.Bootstrap,
		// 初期構成の過半数を下回らせない。外されてディスクを失ったノードだけで
		// 初期構成の過半数が揃い、別のクラスタを作ってしまうのを防ぐ。
		MinVoters:          len(cfg.Bootstrap)/2 + 1,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		Rand:               rand.Int64N,
	}, usecase.NodeDeps{
		Storage:      storage,
		Peers:        peers,
		Probe:        peers,
		StateMachine: usecase.NewKVStateMachine(store, codec),
		Hub:          hub,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true) // gRPC クライアント（grpcurl など）向け
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler.New(node, usecase.NewKV(node, store, codec), usecase.NewObserver(node, hub, cfg.FaultInjection)),
		Protocols:         protocols,
		ReadHeaderTimeout: 5 * time.Second,
		// 終了時に Watch ストリームも閉じさせる。
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	nodeErr := make(chan error, 1)
	go func() { nodeErr <- node.Run(ctx); cancel() }()
	srvErr := make(chan error, 1)
	go func() { srvErr <- srv.ListenAndServe(); cancel() }()
	logger.Info("起動", "addr", cfg.ListenAddr, "bootstrap", len(cfg.Bootstrap))

	<-ctx.Done()
	shutdownCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	err = errors.Join(srv.Shutdown(shutdownCtx), <-nodeErr)
	if e := <-srvErr; !errors.Is(e, http.ErrServerClosed) {
		err = errors.Join(err, e)
	}
	return err
}
