package service

import (
	"time"

	"github.com/kkk/gameserver/framework/envelope"
)

// Invoker 服务间调用抽象，由 rpc.Manager 实现。
// 业务 handler 通过 Context.Invoke() 获取，发起跨服务 Call/Send。
type Invoker interface {
	// Call 异步请求-响应：cb 在调用方 dispatch 协程执行。
	Call(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration, cb func(payload []byte, code int32)) error
	// Send 单向发送，尽力投递。
	Send(dstID uint64, route int32, uid int64, payload []byte) error
	// SyncCall 受管制阻塞变体：仅限非 dispatch 协程使用，在 dispatch 协程中调用即 panic（spec §5.2）。
	SyncCall(dstID uint64, route int32, uid int64, payload []byte, timeout time.Duration) ([]byte, int32, error)
}

// Source 标识消息来源，决定 mailbox 满时的背压策略（spec §4.3）。
type Source uint8

const (
	// SourceCall 服务间 Call（请求-响应）：满时回 ErrBusy。
	SourceCall Source = iota
	// SourceSend 服务间 Send（单向）：满时丢弃 + warn。
	SourceSend
	// SourceReply Call 的响应：不可丢，满时阻塞。
	SourceReply
	// SourceClient 客户端上行：满时回错误并断开（M1 由 gate 层处理）。
	SourceClient
	// SourceTimer 定时器触发：满时丢弃 + error。
	SourceTimer
	// SourceBroadcast 广播消息：满时丢弃 + warn。
	SourceBroadcast
	// SourceCallback 内部异步回调（AsyncCall 结果等）：不可丢，满时阻塞。
	SourceCallback
)

// Message 投递到 Service mailbox 的进程内消息单元。
type Message struct {
	Env    *envelope.Envelope
	Source Source
	// fn 内部回调（AsyncCall 结果等，SourceCallback）：在 dispatch 协程串行执行。
	fn func()
}

// Context 业务 handler 的上下文，在目标 Service 的 dispatch 协程内使用。
type Context struct {
	svc *Service
	msg *Message
}

// Env 返回当前消息信封。
func (c *Context) Env() *envelope.Envelope { return c.msg.Env }

// Source 返回消息来源。
func (c *Context) Source() Source { return c.msg.Source }

// UID 返回关联玩家 ID。
func (c *Context) UID() int64 { return c.msg.Env.UID }

// Service 返回宿主服务。
func (c *Context) Service() *Service { return c.svc }

// Invoke 返回服务间调用器，用于发起跨服务 Call/Send。
func (c *Context) Invoke() Invoker { return c.svc.invoker }

// Reply 回复一个 Call 请求。对非 Call 消息是 no-op。
//
// 响应信封经 Router 注入的 sendReply 投递回调用方（本进程直投 / 跨进程 transport）。
func (c *Context) Reply(payload []byte, code int32) {
	if c.msg.Source != SourceCall {
		return
	}
	resp := &envelope.Envelope{
		Kind:      envelope.KindReply,
		SrcID:     c.svc.id,
		DstID:     c.msg.Env.SrcID,
		Route:     c.msg.Env.Route,
		Seq:       c.msg.Env.Seq,
		UID:       c.msg.Env.UID,
		Payload:   payload,
		ReplyCode: code,
		TraceID:   c.msg.Env.TraceID,
	}
	if c.svc.sendReply != nil {
		c.svc.sendReply(resp)
	}
}

// Handler 业务处理函数，在 Service 的 dispatch 协程串行执行。
type Handler func(ctx *Context)
