package usecase

import (
	"context"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

// Observer は可視化と障害注入の操作。
type Observer struct {
	node         *Node
	hub          *Hub
	faultEnabled bool
}

func NewObserver(node *Node, hub *Hub, faultEnabled bool) *Observer {
	return &Observer{node: node, hub: hub, faultEnabled: faultEnabled}
}

func (o *Observer) Status(ctx context.Context) (raft.Status, error) { return o.node.Status(ctx) }

// Watch は現在の状態に続けて通知を send に渡し、ctx が終わるか send が失敗するまで戻らない。
func (o *Observer) Watch(ctx context.Context, send func(Notification) error) error {
	// 状態の取得より先に購読し、その間のイベントを逃さない。
	ch, cancel := o.hub.subscribe()
	defer cancel()
	s, err := o.node.Status(ctx)
	if err != nil {
		return err
	}
	if err := send(Notification{Status: &s}); err != nil {
		return err
	}
	for {
		select {
		case n := <-ch:
			if err := send(n); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-o.node.stopped:
			return ErrNodeStopped
		}
	}
}

func (o *Observer) SetFault(ctx context.Context, f raft.Fault) error {
	if !o.faultEnabled {
		return ErrFaultDisabled
	}
	return o.node.SetFault(ctx, f)
}
