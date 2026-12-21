// Package service 实现 Actor 服务模型：每个 Service 一个 mailbox + 一个 dispatch 协程，
// 业务 handler 串行执行，天然无锁；handler panic 逐消息隔离（spec §4.3）。
package service

import (
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/petermattis/goid"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/metrics"
)

// dispatchGoids 记录当前进程所有 dispatch 协程的 goroutine ID，
// 用于 SyncCall 的阻塞护栏（spec §5.2：dispatch 协程里禁止阻塞调用）。
var dispatchGoids sync.Map // goroutine id -> struct{}

// IsDispatchGoroutine 当前 goroutine 是否是某个服务的 dispatch 协程。
func IsDispatchGoroutine() bool {
	_, ok := dispatchGoids.Load(goid.Get())
	return ok
}

// DefaultMailboxSize 默认 mailbox 容量（spec：统一调大到 8096）。
const DefaultMailboxSize = 8096

// ErrMailboxFull mailbox 已满且按来源策略被拒绝/丢弃。
var ErrMailboxFull = errors.New("mailbox full")

// Service Actor 服务实例。
type Service struct {
	name        string
	id          uint64
	mailboxSize int
	shards      int             // dispatch 分片数（默认 1：单协程）
	mailboxes   []chan *Message // 分片 mailbox（len = shards）

	handlers map[int32]Handler
	modules  []Module

	// sendReply 由 Router 注入：把响应信封投递回调用方（本进程/跨进程）。
	sendReply func(*envelope.Envelope)
	// replyHandler 由 RPC 层注入：处理 Call 的响应消息（按 Seq 配对 pending）。
	replyHandler func(*Message)
	// invoker 服务间调用抽象（由 rpc.Manager 实现），供业务 handler 发起跨服务调用。
	invoker Invoker

	mu      sync.Mutex
	started bool
	stopped bool
	quit    chan struct{}
	wg      sync.WaitGroup
}

// Option 服务配置项。
type Option func(*Service)

// WithMailboxSize 覆盖默认 mailbox 容量。
func WithMailboxSize(n int) Option {
	return func(s *Service) { s.mailboxSize = n }
}

// WithShards 设置 dispatch 分片数：消息按 uid % shards 落到固定分片，
// 同一 uid 仍串行无锁，不同 uid 可并行处理（突破单 dispatch 协程瓶颈）。
func WithShards(n int) Option {
	return func(s *Service) {
		if n > 0 {
			s.shards = n
		}
	}
}

// NewService 创建服务实例（尚未启动）。
func NewService(name string, id uint64, opts ...Option) *Service {
	s := &Service{
		name:        name,
		id:          id,
		mailboxSize: DefaultMailboxSize,
		shards:      1,
		handlers:    make(map[int32]Handler),
		quit:        make(chan struct{}),
	}
	for _, o := range opts {
		o(s)
	}
	s.mailboxes = make([]chan *Message, s.shards)
	for i := range s.mailboxes {
		s.mailboxes[i] = make(chan *Message, s.mailboxSize)
	}
	return s
}

// mailboxFor 按 uid 选择分片 mailbox（同一 uid 固定分片 → 串行）。
func (s *Service) mailboxFor(uid int64) chan *Message {
	if s.shards <= 1 {
		return s.mailboxes[0]
	}
	idx := uid % int64(s.shards)
	if idx < 0 {
		idx = -idx
	}
	return s.mailboxes[int(idx)]
}

// Name 返回服务名。
func (s *Service) Name() string { return s.name }

// ID 返回服务实例 ID（service_id）。
func (s *Service) ID() uint64 { return s.id }

// RegisterHandler 注册消息号对应的处理函数。
func (s *Service) RegisterHandler(route int32, h Handler) {
	s.mu.Lock()
	s.handlers[route] = h
	s.mu.Unlock()
}

// Routes 返回已注册的消息号（升序快照）。
func (s *Service) Routes() []int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int32, 0, len(s.handlers))
	for r := range s.handlers {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// AddModule 挂载业务模块并初始化。
func (s *Service) AddModule(m Module) error {
	s.modules = append(s.modules, m)
	return m.OnInit(s)
}

// SetSendReply 注入响应发送函数（由 Router 调用）。
func (s *Service) SetSendReply(fn func(*envelope.Envelope)) { s.sendReply = fn }

// SetReplyHandler 注入响应处理函数（由 RPC 层调用）。
func (s *Service) SetReplyHandler(fn func(*Message)) { s.replyHandler = fn }

// SetInvoker 注入服务间调用器（由 RPC 层调用）。
func (s *Service) SetInvoker(inv Invoker) { s.invoker = inv }

// Invoker 返回已注入的服务间调用器（未注入时为 nil）。
func (s *Service) Invoker() Invoker { return s.invoker }

// Start 启动 dispatch 协程，开始消费 mailbox。
func (s *Service) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return
	}
	s.started = true
	for i := 0; i < s.shards; i++ {
		s.wg.Add(1)
		go s.dispatchLoop(i)
	}
}

// Stop 停止 dispatch 协程并逆序销毁模块。可安全重复调用。
func (s *Service) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	close(s.quit)
	s.mu.Unlock()

	s.wg.Wait()
	for i := len(s.modules) - 1; i >= 0; i-- {
		if err := s.modules[i].OnDestroy(); err != nil {
			log.Error.Printf("service %s(%d) module destroy error: %v", s.name, s.id, err)
		}
	}
}

// Deliver 投递一条消息到 mailbox（非阻塞，满时按来源分级，spec §4.3）。
// 按 uid 路由到分片，同一 uid 固定分片保证串行。
func (s *Service) Deliver(msg *Message) error {
	mb := s.mailboxFor(msgUID(msg))
	select {
	case mb <- msg:
		return nil
	default:
		// 满：进入背压分级。
	}

	switch msg.Source {
	case SourceCallback, SourceReply:
		// 不可丢：阻塞工作协程直到投递成功（回压 worker 池 / 响应丢失代价高）。
		select {
		case mb <- msg:
			return nil
		case <-s.quit:
			return errors.New("service stopped")
		}
	case SourceCall:
		// 立即回 ErrBusy，业务自行重试/降级。
		if s.sendReply != nil {
			s.sendReply(&envelope.Envelope{
				Kind:      envelope.KindReply,
				SrcID:     s.id,
				DstID:     msg.Env.SrcID,
				Route:     msg.Env.Route,
				Seq:       msg.Env.Seq,
				UID:       msg.Env.UID,
				ReplyCode: envelope.CodeBusy,
				TraceID:   msg.Env.TraceID,
			})
		}
		return ErrMailboxFull
	case SourceClient:
		// 客户端上行：回错误码并断开（M1 由 gate 层负责断开）。
		log.Warn.Printf("service %s(%d) mailbox full, drop client msg route=%d uid=%d", s.name, s.id, msg.Env.Route, msg.Env.UID)
		return ErrMailboxFull
	case SourceTimer:
		log.Error.Printf("service %s(%d) mailbox full, drop timer msg route=%d", s.name, s.id, msg.Env.Route)
		return ErrMailboxFull
	case SourceSend, SourceBroadcast:
		log.Warn.Printf("service %s(%d) mailbox full, drop msg route=%d src=%d", s.name, s.id, msg.Env.Route, msg.Source)
		return ErrMailboxFull
	default:
		return ErrMailboxFull
	}
}

func msgUID(msg *Message) int64 {
	if msg.Env == nil {
		return 0
	}
	return msg.Env.UID
}

// PostCallback 把 fn 作为 SourceCallback 消息投回本服务 mailbox，在 dispatch 协程串行执行。
// 用于 AsyncCall 等后台任务完成后把续作重新入队，保证状态修改只发生在 dispatch 协程。
func (s *Service) PostCallback(fn func()) error {
	return s.Deliver(&Message{
		Env:    &envelope.Envelope{},
		Source: SourceCallback,
		fn:     fn,
	})
}

func (s *Service) dispatchLoop(idx int) {
	defer s.wg.Done()
	gid := goid.Get()
	dispatchGoids.Store(gid, struct{}{})
	defer dispatchGoids.Delete(gid)
	mb := s.mailboxes[idx]
	for {
		select {
		case <-s.quit:
			return
		case msg := <-mb:
			s.safeDispatch(msg)
		}
	}
}

// safeDispatch 逐消息 panic 隔离：handler panic 不影响服务，后续消息继续消费。
func (s *Service) safeDispatch(msg *Message) {
	metrics.DispatchTotal.WithLabelValues(s.name).Inc()
	start := time.Now()
	defer func() {
		metrics.HandlerDuration.WithLabelValues(s.name).Observe(time.Since(start).Seconds())
	}()
	defer func() {
		if r := recover(); r != nil {
			var route int32
			var trace uint64
			var uid int64
			if msg.Env != nil {
				route, trace, uid = msg.Env.Route, msg.Env.TraceID, msg.Env.UID
			}
			log.Error.Printf("service %s(%d) handler panic: %v (route=%d trace=%d uid=%d)",
				s.name, s.id, r, route, trace, uid)
			// Call 场景回 ErrInternal，避免调用方挂起直至超时。
			if msg.Env != nil && msg.Source == SourceCall && s.sendReply != nil {
				s.sendReply(&envelope.Envelope{
					Kind:      envelope.KindReply,
					SrcID:     s.id,
					DstID:     msg.Env.SrcID,
					Route:     msg.Env.Route,
					Seq:       msg.Env.Seq,
					UID:       msg.Env.UID,
					ReplyCode: envelope.CodeInternal,
					TraceID:   msg.Env.TraceID,
				})
			}
		}
	}()

	// 内部回调（AsyncCall 续作）：在 dispatch 协程串行执行。
	if msg.fn != nil {
		msg.fn()
		return
	}

	// 响应消息交给 RPC 层按 Seq 配对 pending。
	if msg.Source == SourceReply {
		if s.replyHandler != nil {
			s.replyHandler(msg)
		}
		return
	}

	h, ok := s.handlers[msg.Env.Route]
	if !ok {
		log.Warn.Printf("service %s(%d) no handler for route=%d", s.name, s.id, msg.Env.Route)
		if msg.Source == SourceCall && s.sendReply != nil {
			s.sendReply(&envelope.Envelope{
				Kind:      envelope.KindReply,
				SrcID:     s.id,
				DstID:     msg.Env.SrcID,
				Route:     msg.Env.Route,
				Seq:       msg.Env.Seq,
				UID:       msg.Env.UID,
				ReplyCode: envelope.CodeNotFound,
				TraceID:   msg.Env.TraceID,
			})
		}
		return
	}
	h(&Context{svc: s, msg: msg})
}
