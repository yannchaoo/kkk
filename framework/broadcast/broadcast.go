// Package broadcast 实现框架内频道广播（spec §5.6）。
//
// 订阅关系各进程本地维护；Publish 消息量 = 进程数（跨进程按 addr 去重各发一条，
// 对端按 Channel 反查本地订阅者 fanout）；尽力投递，不保证必达。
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

// New 创建广播器，并注册跨进程广播处理器。
func New(r *router.Router) *Broadcaster {
	b := &Broadcaster{
		router: r,
		subs:   make(map[string]map[uint64]struct{}),
	}
	r.SetBroadcastHandler(b.handleRemote)
	return b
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

// Publish 广播：本进程 fanout + 跨进程按 addr 去重发送。
func (b *Broadcaster) Publish(channel string, route int32, uid int64, payload []byte, srcID uint64) {
	b.publishLocal(channel, route, uid, payload, srcID)

	// 跨进程：DstID=0 + Channel，由各对端 router 派发到本地 fanout。
	b.router.Broadcast(&envelope.Envelope{
		Kind:    envelope.KindBroadcast,
		Channel: channel,
		SrcID:   srcID,
		DstID:   0,
		Route:   route,
		UID:     uid,
		Payload: payload,
	})
}

// publishLocal 投递到本进程订阅者。
func (b *Broadcaster) publishLocal(channel string, route int32, uid int64, payload []byte, srcID uint64) {
	b.mu.RLock()
	targets := make([]uint64, 0, len(b.subs[channel]))
	for id := range b.subs[channel] {
		targets = append(targets, id)
	}
	b.mu.RUnlock()

	for _, id := range targets {
		env := &envelope.Envelope{
			Kind:    envelope.KindBroadcast,
			Channel: channel,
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

// handleRemote 处理跨进程广播：本进程 fanout。
func (b *Broadcaster) handleRemote(env *envelope.Envelope) {
	b.publishLocal(env.Channel, env.Route, env.UID, env.Payload, env.SrcID)
}
