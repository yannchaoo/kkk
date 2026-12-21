package service

import (
	"strings"
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
)

// TestAsyncCall 验证 AsyncCall 在后台协程执行 work、回调以 SourceCallback 消息回到
// dispatch 协程执行（IsDispatchGoroutine 为 true）。
func TestAsyncCall(t *testing.T) {
	svc := NewService("async-test", 1)
	release := make(chan struct{})
	got := make(chan bool, 1)
	valCh := make(chan string, 1)
	svc.RegisterHandler(1, func(ctx *Context) {
		AsyncCall(ctx, func() (string, error) {
			<-release
			return "loaded", nil
		}, func(v string, err error) {
			if err != nil {
				t.Errorf("async err: %v", err)
				got <- false
				return
			}
			got <- IsDispatchGoroutine()
			valCh <- v
		})
	})
	svc.Start()
	defer svc.Stop()

	if err := svc.Deliver(&Message{Source: SourceSend, Env: &envelope.Envelope{Route: 1}}); err != nil {
		t.Fatal(err)
	}
	// work 未完成前 dispatch 空闲，回调不应提前执行。
	time.Sleep(30 * time.Millisecond)
	close(release)
	select {
	case in := <-got:
		if !in {
			t.Fatal("AsyncCall callback must run on dispatch goroutine")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting async callback")
	}
	if v := <-valCh; v != "loaded" {
		t.Fatalf("want loaded, got %q", v)
	}
}

// TestAsyncCallPanic 验证 work panic 被转为回调 error，且回调仍在 dispatch 协程执行。
func TestAsyncCallPanic(t *testing.T) {
	svc := NewService("async-panic", 1)
	errCh := make(chan error, 1)
	inDispatch := make(chan bool, 1)
	svc.RegisterHandler(1, func(ctx *Context) {
		AsyncCall(ctx, func() (int, error) {
			panic("boom")
		}, func(_ int, err error) {
			inDispatch <- IsDispatchGoroutine()
			errCh <- err
		})
	})
	svc.Start()
	defer svc.Stop()
	if err := svc.Deliver(&Message{Source: SourceSend, Env: &envelope.Envelope{Route: 1}}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("want panic error, got %v", err)
		}
		if !<-inDispatch {
			t.Fatal("panic callback must run on dispatch goroutine")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting panic callback")
	}
}

// TestDispatchGoidGuard 验证非 dispatch 协程 IsDispatchGoroutine 为 false。
func TestIsDispatchGoroutine(t *testing.T) {
	if IsDispatchGoroutine() {
		t.Fatal("test goroutine should not be dispatch goroutine")
	}
}
