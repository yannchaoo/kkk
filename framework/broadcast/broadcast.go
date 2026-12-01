// Package broadcast 实现框架内频道广播（spec §5.6）。
//
// 订阅关系各进程本地维护。M1 阶段实现本进程 fanout（all-in-one 单进程场景完整可用）；
// 跨进程广播（消息量 = 进程数、对端按 channel 反查本地订阅者）待 M5 跨服里程碑完善，
// 届时需在 Envelope 增加 channel 字段并在 router 层增加 KindBroadcast 派发分支。
package broadcast

import (
	"sync"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/router"
)

// Broadcaster 频道广播器，每进程一个实例。
type Broadcaster struct {
	router *router.Router

	mu   sync.RWMutex
	subs map[string]map[uint64]struct{} // channel -> 本进程订阅者 service_id 集合
}

// New 创建广播器。
func New(r *router.Router) *Broadcaster {
	return &Broadcaster{
		router: r,
		subs:   make(map[string]map[uint64]struct{}),
	}
}

// Subscribe 本进程某服务订阅频道（幂等）。
func (b *Broadcaster) Subscribe(channel string, svcID uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m, ok := b.subs[channel]
	if !ok {
		m = make(map[uint64]struct{})
		b.subs[channel] = m
	}
	m[svcID] = struct{}{}
}

// Unsubscribe 取消订阅。
func (b *Broadcaster) Unsubscribe(channel string, svcID uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m, ok := b.subs[channel]; ok {
		delete(m, svcID)
		if len(m) == 0 {
			delete(b.subs, channel)
		}
	}
}

// Publish 广播到频道所有本进程订阅者（M1；跨进程见包注释）。
func (b *Broadcaster) Publish(channel string, route int32, uid int64, payload []byte, srcID uint64) {
	b.mu.RLock()
	targets := make([]uint64, 0, len(b.subs[channel]))
	for id := range b.subs[channel] {
		targets = append(targets, id)
	}
	b.mu.RUnlock()

	for _, id := range targets {
		env := &envelope.Envelope{
			Kind:    envelope.KindBroadcast,
			SrcID:   srcID,
			DstID:   id,
			Route:   route,
			UID:     uid,
			Payload: payload,
		}
		if err := b.router.Deliver(env); err != nil {
			log.Warn.Printf("broadcast channel=%s to %d failed: %v", channel, id, err)
		}
	}
}
