package service

import (
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
)

// TestPanicIsolation 验证 handler panic 逐消息隔离：panic 后服务继续消费后续消息。
func TestPanicIsolation(t *testing.T) {
	svc := NewService("test", 1)
	called := make(chan struct{})
	svc.RegisterHandler(1, func(ctx *Context) { panic("boom") })
	svc.RegisterHandler(2, func(ctx *Context) { close(called) })
	svc.Start()
	defer svc.Stop()

	_ = svc.Deliver(&Message{Env: &envelope.Envelope{Kind: envelope.KindSend, Route: 1}, Source: SourceSend})
	_ = svc.Deliver(&Message{Env: &envelope.Envelope{Kind: envelope.KindSend, Route: 2}, Source: SourceSend})

	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("normal handler not called after panic")
	}
}

// TestBackpressureCallBusy 验证 mailbox 满时 Call 立即回 ErrBusy（spec §4.3）。
func TestBackpressureCallBusy(t *testing.T) {
	svc := NewService("test", 1, WithMailboxSize(0))
	var gotReply *envelope.Envelope
	svc.SetSendReply(func(resp *envelope.Envelope) { gotReply = resp })

	err := svc.Deliver(&Message{
		Env:    &envelope.Envelope{Kind: envelope.KindCall, Route: 1, Seq: 7, SrcID: 100, DstID: 1},
		Source: SourceCall,
	})
	if err != ErrMailboxFull {
		t.Fatalf("want ErrMailboxFull, got %v", err)
	}
	if gotReply == nil {
		t.Fatal("want ErrBusy reply on mailbox full")
	}
	if gotReply.ReplyCode != envelope.CodeBusy {
		t.Fatalf("want CodeBusy, got %d", gotReply.ReplyCode)
	}
	if gotReply.Seq != 7 || gotReply.DstID != 100 {
		t.Fatalf("reply routing wrong: seq=%d dst=%d", gotReply.Seq, gotReply.DstID)
	}
}

// TestReply 验证 Call 的 Reply 正确构造响应信封。
func TestReply(t *testing.T) {
	svc := NewService("test", 200)
	var got *envelope.Envelope
	svc.SetSendReply(func(resp *envelope.Envelope) { got = resp })
	svc.RegisterHandler(1, func(ctx *Context) {
		ctx.Reply([]byte("pong"), envelope.CodeOK)
	})
	svc.Start()
	defer svc.Stop()

	_ = svc.Deliver(&Message{
		Env:    &envelope.Envelope{Kind: envelope.KindCall, Route: 1, Seq: 9, SrcID: 100, DstID: 200, UID: 42, TraceID: 7},
		Source: SourceCall,
	})

	// 等待 dispatch 处理。
	deadline := time.Now().Add(2 * time.Second)
	for got == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got == nil {
		t.Fatal("no reply")
	}
	if got.Kind != envelope.KindReply || got.SrcID != 200 || got.DstID != 100 || got.Seq != 9 || got.UID != 42 || got.TraceID != 7 {
		t.Fatalf("reply envelope wrong: %+v", got)
	}
	if string(got.Payload) != "pong" {
		t.Fatalf("payload want pong, got %q", got.Payload)
	}
}
