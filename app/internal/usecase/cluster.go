package usecase

import (
	"context"
	"sync"
	"time"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

const probeTimeout = time.Second

// AddMember はノードを Learner として加え、その構成がコミットされるまで待つ。
func (n *Node) AddMember(ctx context.Context, id raft.NodeID, address string) error {
	_, err := n.propose(ctx, func(now time.Time) (raft.Index, raft.Term, error) {
		return n.core.AddMember(now, id, address)
	})
	return err
}

// RemoveMember はノードを外し、その構成がコミットされるまで待つ。
func (n *Node) RemoveMember(ctx context.Context, id raft.NodeID) error {
	_, err := n.propose(ctx, func(now time.Time) (raft.Index, raft.Term, error) {
		return n.core.RemoveMember(now, id)
	})
	return err
}

// clusterExists は、他のノードが既にログを持っているかを調べる。
//
// 一度外されてディスクを失ったノードが同じ ID で戻ると、Bootstrap に自分の名前があるため、
// 投票メンバーのつもりで選挙を始めてしまう。既存クラスタがあるなら Bootstrap を捨てて参加を待つ。
func clusterExists(ctx context.Context, self raft.NodeID, bootstrap []raft.Member, probe ClusterProbe) bool {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var wg sync.WaitGroup
	found := make(chan struct{}, len(bootstrap))
	for _, m := range bootstrap {
		if m.ID == self {
			continue
		}
		wg.Go(func() {
			// 到達できない相手は、まだ起動していないとみなす。
			if ok, err := probe.HasLog(ctx, m.Address); err == nil && ok {
				found <- struct{}{}
				cancel()
			}
		})
	}
	wg.Wait()
	return len(found) > 0
}
