package usecase

import (
	"sync"
	"time"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

// Notification は Status か Event のどちらか一方を持つ。
type Notification struct {
	Status *raft.Status
	Event  *NodeEvent
}

type NodeEvent struct {
	raft.Event
	Seq    uint64
	Time   time.Time
	NodeID raft.NodeID
}

const subscriberBuffer = 512

// Hub は通知を全購読者に配る。遅い購読者の分は捨て、合意処理を決して待たせない。
type Hub struct {
	mu   sync.Mutex
	subs map[chan Notification]struct{}
}

func NewHub() *Hub { return &Hub{subs: map[chan Notification]struct{}{}} }

func (h *Hub) subscribe() (ch <-chan Notification, cancel func()) {
	c := make(chan Notification, subscriberBuffer)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.subs[c] = struct{}{}
	return c, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs, c)
	}
}

func (h *Hub) publish(n Notification) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.subs {
		select {
		case c <- n:
		default:
		}
	}
}

func (h *Hub) hasSubscribers() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs) > 0
}
