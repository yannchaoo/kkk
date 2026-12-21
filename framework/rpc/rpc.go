// Package rpc 提供业务侧服务间调用 API（异步回调，spec §5.2）。
//
// Manager 是进程级单例：响应消息按 Seq 配对 pending，回调在调用方 dispatch 协程执行；
// 通过 ForService(srcID) 返回绑定发起方 service 的 Invoker（注入到各 Service），
// 使 Call 的 SrcID 为具体服务实例而非进程（支持单进程多服务）。
package rpc

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/metrics"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/service"
)

// Callback 异步调用回调：payload 为响应负载，code 为响应错误码。
type Callback = func(payload []byte, code int32)

// Manager 服务间调用管理器。
type Manager struct {
	router  *router.Router
	selfID  uint64
	seq     atomic.Int64
	trace   atomic.Uint64
	mu      sync.Mutex
	pending map[int64]*pendingCall
}

type pendingCall struct {
	cb    Callback
	timer *time.Timer
}

// NewManager 创建调用管理器，并绑定 Router 的响应处理器与调用器工厂。
func NewManager(r *router.Router) *Manager {
	m := &Manager{
		router:  r,
		selfID:  r.SelfID(),
		pending: make(map[int64]*pendingCall),
	}
	r.SetReplyHandler(m.OnReply)
	r.SetInvokerBinder(m.ForService)
	return m
}

// ForService 返回绑定发起方 service_id 的调用器（实现 service.Invoker）。
func (m *Manager) ForService(srcID uint64) service.Invoker {
	return &boundInvoker{m: m, srcID: srcID}
}

// boundInvoker 绑定具体发起方 service 的调用器。
type boundInvoker struct {
	m     *Manager
	srcID uint64
}

func (b *boundInvoker) Call(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration, cb Callback) error {
	return b.m.call(b.srcID, dstID, route, uid, payload, timeout, cb)
}

func (b *boundInvoker) Send(dstID uint64, route int32, uid int64, payload []byte) error {
	return b.m.send(b.srcID, dstID, route, uid, payload)
}

// SyncCall 受管制阻塞调用（spec §5.2）：仅限非 dispatch 协程（GM 工具、后台任务、启动脚本等）。
// 在 dispatch 协程中调用直接 panic——防止把服务的串行队列卡死。
func (b *boundInvoker) SyncCall(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration) ([]byte, int32, error) {
	if service.IsDispatchGoroutine() {
		panic("rpc: SyncCall called from dispatch goroutine (use Call instead)")
	}
	return b.m.syncCall(b.srcID, dstID, route, uid, payload, timeout)
}

// Call 以进程代表 ID（selfID）发起调用，供非 handler 场景（如启动脚本）使用。
func (m *Manager) Call(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration, cb Callback) error {
	return m.call(m.selfID, dstID, route, uid, payload, timeout, cb)
}

// Send 以进程代表 ID 单向发送。
func (m *Manager) Send(dstID uint64, route int32, uid int64, payload []byte) error {
	return m.send(m.selfID, dstID, route, uid, payload)
}

// SyncCall 受管制阻塞调用（spec §5.2）：仅限非 dispatch 协程，在 dispatch 协程中调用即 panic。
// 同步等待响应；目标下线/超时/非 OK 错误码返回错误（同时返回响应负载与 code 便于诊断）。
func (m *Manager) SyncCall(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration) ([]byte, int32, error) {
	if service.IsDispatchGoroutine() {
		panic("rpc: SyncCall called from dispatch goroutine (use Call instead)")
	}
	return m.syncCall(m.selfID, dstID, route, uid, payload, timeout)
}

func (m *Manager) syncCall(srcID, dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration) ([]byte, int32, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	type result struct {
		payload []byte
		code    int32
	}
	ch := make(chan result, 1)
	if err := m.call(srcID, dstID, route, uid, payload, timeout, func(p []byte, code int32) {
		ch <- result{payload: p, code: code}
	}); err != nil {
		return nil, 0, err
	}
	r := <-ch // 超时由 call 的 pending 定时器保证一定会回调 CodeTimeout
	if r.code != envelope.CodeOK {
		return r.payload, r.code, fmt.Errorf("rpc: sync call dst=%d route=%d failed: code=%d", dstID, route, r.code)
	}
	return r.payload, r.code, nil
}

func (m *Manager) call(srcID uint64, dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration, cb Callback) error {
	seq := m.seq.Add(1)
	env := &envelope.Envelope{
		Kind:    envelope.KindCall,
		SrcID:   srcID,
		DstID:   dstID,
		Route:   route,
		Seq:     seq,
		UID:     uid,
		Payload: payload,
		TraceID: m.trace.Add(1),
	}

	pc := &pendingCall{cb: cb}
	if timeout > 0 {
		pc.timer = time.AfterFunc(timeout, func() { m.onTimeout(seq) })
	}
	m.mu.Lock()
	m.pending[seq] = pc
	m.mu.Unlock()

	dst := strconv.FormatUint(dstID, 10)
	metrics.RPCCallTotal.WithLabelValues(dst, "call").Inc()
	start := time.Now()
	defer func() { metrics.RPCLatency.WithLabelValues(dst, "call").Observe(time.Since(start).Seconds()) }()

	if err := m.router.Deliver(env); err != nil {
		// 目标实例可能刚下线/路由表未同步，对 ErrInstanceGone 做有限重试。
		if errors.Is(err, router.ErrInstanceGone) {
			err = m.deliverWithRetry(env, 3)
		}
		if err != nil {
			m.remove(seq)
			return err
		}
	}
	return nil
}

// deliverWithRetry 对 ErrInstanceGone 做有限重试（每次重新走路由查找）。
func (m *Manager) deliverWithRetry(env *envelope.Envelope, attempts int) error {
	var err error
	for i := 0; i < attempts; i++ {
		if err = m.router.Deliver(env); err == nil {
			return nil
		}
		if !errors.Is(err, router.ErrInstanceGone) {
			return err
		}
		time.Sleep(30 * time.Millisecond)
	}
	return err
}

func (m *Manager) send(srcID uint64, dstID uint64, route int32, uid int64, payload []byte) error {
	env := &envelope.Envelope{
		Kind:    envelope.KindSend,
		SrcID:   srcID,
		DstID:   dstID,
		Route:   route,
		UID:     uid,
		Payload: payload,
		TraceID: m.trace.Add(1),
	}
	dst := strconv.FormatUint(dstID, 10)
	metrics.RPCCallTotal.WithLabelValues(dst, "send").Inc()
	start := time.Now()
	defer func() { metrics.RPCLatency.WithLabelValues(dst, "send").Observe(time.Since(start).Seconds()) }()
	return m.router.Deliver(env)
}

// OnReply 处理 Call 的响应消息（由 Router 注入为各 Service 的 replyHandler，
// 在调用方 dispatch 协程内执行）。
func (m *Manager) OnReply(msg *service.Message) {
	seq := msg.Env.Seq
	m.mu.Lock()
	pc, ok := m.pending[seq]
	if ok {
		delete(m.pending, seq)
	}
	m.mu.Unlock()
	if !ok {
		log.Warn.Printf("rpc: reply seq=%d has no pending (timeout or duplicate)", seq)
		return
	}
	if pc.timer != nil {
		pc.timer.Stop()
	}
	if pc.cb != nil {
		pc.cb(msg.Env.Payload, msg.Env.ReplyCode)
	}
}

func (m *Manager) onTimeout(seq int64) {
	m.mu.Lock()
	pc, ok := m.pending[seq]
	if ok {
		delete(m.pending, seq)
	}
	m.mu.Unlock()
	if !ok {
		return
	}
	log.Warn.Printf("rpc: call seq=%d timeout", seq)
	if pc.cb != nil {
		pc.cb(nil, envelope.CodeTimeout)
	}
}

func (m *Manager) remove(seq int64) {
	m.mu.Lock()
	pc, ok := m.pending[seq]
	if ok {
		delete(m.pending, seq)
		if pc.timer != nil {
			pc.timer.Stop()
		}
	}
	m.mu.Unlock()
}
