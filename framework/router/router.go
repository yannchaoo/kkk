// Package router 实现消息路由层：按 service_id 寻址，本进程 channel 直投（零序列化），
// 跨进程走 transport（spec §5.3）。
package router

import (
	"errors"
	"sync"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// ErrInstanceGone 目标服务实例不在路由表（未 watch / 已下线）。
var ErrInstanceGone = errors.New("instance gone")

// Router 消息路由器，每个进程一个实例。
type Router struct {
	selfID   uint64
	selfAddr string // 本进程 transport 监听地址

	disc  discovery.Discovery
	trans transport.Transport

	mu    sync.RWMutex
	local map[uint64]*service.Service // service_id -> 本进程服务
	order []*service.Service          // 注册顺序（停机时逆序停止）

	// replyHandler 由 RPC 层注入，Register 服务时转发给 Service。
	replyHandler func(*service.Message)
	// invokerBinder 由 RPC 层注入，Register 服务时按 service_id 绑定调用器。
	invokerBinder func(uint64) service.Invoker
	// broadcastHandler 由 broadcast 层注入，处理收到的跨进程广播（DstID=0）。
	broadcastHandler func(*envelope.Envelope)
}

// New 创建路由器并绑定 transport 收包回调。
func New(selfID uint64, selfAddr string, disc discovery.Discovery, trans transport.Transport) *Router {
	r := &Router{
		selfID:   selfID,
		selfAddr: selfAddr,
		disc:     disc,
		trans:    trans,
		local:    make(map[uint64]*service.Service),
	}
	trans.SetReceiver(r.onTransportMessage)
	return r
}

// SelfID 返回本进程服务 ID（调用方自己的 service_id）。
func (r *Router) SelfID() uint64 { return r.selfID }

// SelfAddr 返回本进程 transport 监听地址。
func (r *Router) SelfAddr() string { return r.selfAddr }

// SetReplyHandler 注入响应处理函数（由 RPC 层调用，注册服务时转发）。
func (r *Router) SetReplyHandler(fn func(*service.Message)) { r.replyHandler = fn }

// SetInvokerBinder 注入调用器绑定函数（由 RPC 层调用，注册服务时按 service_id 绑定）。
func (r *Router) SetInvokerBinder(fn func(uint64) service.Invoker) { r.invokerBinder = fn }

// SetBroadcastHandler 注入跨进程广播处理函数（由 broadcast 层调用）。
func (r *Router) SetBroadcastHandler(fn func(*envelope.Envelope)) { r.broadcastHandler = fn }

// Start 启动 transport 监听。
func (r *Router) Start() error {
	return r.trans.Serve(r.selfAddr)
}

// Stop 优雅停机：先注销发现（停止接新流量）→ 逆序停止本进程服务 → 关闭传输。
func (r *Router) Stop() {
	r.mu.Lock()
	order := append([]*service.Service(nil), r.order...)
	r.mu.Unlock()

	// 1. 从服务发现注销，让其他进程不再路由到本进程。
	for _, svc := range order {
		if err := r.disc.Deregister(svc.ID()); err != nil {
			log.Warn.Printf("router: deregister %d failed: %v", svc.ID(), err)
		}
	}
	// 2. 逆序停止服务（先停后注册的）。
	for i := len(order) - 1; i >= 0; i-- {
		order[i].Stop()
	}
	// 3. 关闭跨进程传输。
	if err := r.trans.Close(); err != nil {
		log.Warn.Printf("router: close transport failed: %v", err)
	}
	log.Info.Printf("router: stopped")
}

// Register 注册本进程服务：登记本地表、注入响应发送、写发现表、启动 dispatch 协程。
func (r *Router) Register(svc *service.Service, world int64) error {
	r.mu.Lock()
	r.local[svc.ID()] = svc
	r.order = append(r.order, svc)
	r.mu.Unlock()

	// 响应信封统一经 router 投递回调用方。
	svc.SetSendReply(r.deliverReply)
	svc.SetReplyHandler(r.replyHandler)
	if r.invokerBinder != nil {
		svc.SetInvoker(r.invokerBinder(svc.ID()))
	}

	if err := r.disc.Register(discovery.Info{
		ID:    svc.ID(),
		Name:  svc.Name(),
		Addr:  r.selfAddr,
		World: world,
		State: discovery.StateOnline,
	}); err != nil {
		return err
	}
	svc.Start()
	return nil
}

// Deliver 按 DstID 投递 Envelope：本进程直投 mailbox，跨进程走 transport。
func (r *Router) Deliver(env *envelope.Envelope) error {
	r.mu.RLock()
	svc, ok := r.local[env.DstID]
	r.mu.RUnlock()
	if ok {
		return svc.Deliver(toMessage(env))
	}

	info, ok := r.disc.Get(env.DstID)
	if !ok {
		return ErrInstanceGone
	}
	return r.trans.Send(info.Addr, env)
}

// Broadcast 跨进程广播：向所有其他进程 addr 各发一条（消息量 = 进程数，按 addr 去重）。
func (r *Router) Broadcast(env *envelope.Envelope) {
	seen := map[string]struct{}{r.selfAddr: {}}
	for _, info := range r.disc.List() {
		if _, ok := seen[info.Addr]; ok {
			continue
		}
		seen[info.Addr] = struct{}{}
		if err := r.trans.Send(info.Addr, env); err != nil {
			log.Warn.Printf("broadcast channel=%s send to %s failed: %v", env.Channel, info.Addr, err)
		}
	}
}

// deliverReply 注入给 Service 的响应发送函数。
func (r *Router) deliverReply(resp *envelope.Envelope) {
	if err := r.Deliver(resp); err != nil {
		log.Error.Printf("deliver reply to %d failed: %v", resp.DstID, err)
	}
}

// onTransportMessage 收到跨进程 Envelope 时：广播走 broadcastHandler，其余按 DstID 投递。
func (r *Router) onTransportMessage(env *envelope.Envelope) {
	if env.Kind == envelope.KindBroadcast && env.DstID == 0 {
		if r.broadcastHandler != nil {
			r.broadcastHandler(env)
		}
		return
	}
	if err := r.Deliver(env); err != nil {
		log.Error.Printf("deliver incoming msg to %d failed: %v", env.DstID, err)
	}
}

// toMessage 把 Envelope 按 Kind 转成进程内 Message。
func toMessage(env *envelope.Envelope) *service.Message {
	var src service.Source
	switch env.Kind {
	case envelope.KindCall:
		src = service.SourceCall
	case envelope.KindReply:
		src = service.SourceReply
	case envelope.KindBroadcast:
		src = service.SourceBroadcast
	default:
		src = service.SourceSend
	}
	return &service.Message{Env: env, Source: src}
}
