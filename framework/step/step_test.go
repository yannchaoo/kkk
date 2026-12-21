package step_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/step"
)

// TestChainOrder 验证同步 + 异步骤按序执行，且异步续作回到 dispatch 协程。
func TestChainOrder(t *testing.T) {
	svc := service.NewService("step-test", 1)
	result := make(chan []string, 1)
	order := []string{}

	svc.RegisterHandler(1, func(ctx *service.Context) {
		ch := step.New(ctx)
		ch.Then(func(st *step.State) error {
			if !service.IsDispatchGoroutine() {
				t.Error("Then step must run in dispatch goroutine")
			}
			order = append(order, "a")
			st.Set("n", 42)
			return nil
		}).ThenAsync(func(st *step.State, done func(error)) {
			go func() {
				time.Sleep(20 * time.Millisecond)
				order = append(order, "async")
				done(nil)
			}()
		}).Then(func(st *step.State) error {
			if !service.IsDispatchGoroutine() {
				t.Error("continuation after async step must run in dispatch goroutine")
			}
			v, _ := st.Get("n")
			order = append(order, fmt.Sprintf("b:%v", v))
			result <- append([]string(nil), order...)
			return nil
		}).Run()
	})
	svc.Start()
	defer svc.Stop()

	if err := svc.Deliver(&service.Message{Source: service.SourceSend, Env: &envelope.Envelope{Route: 1}}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		want := []string{"a", "async", "b:42"}
		if len(got) != len(want) {
			t.Fatalf("order %v want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("order %v want %v", got, want)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting chain result")
	}
}

// TestChainFail 验证任一步失败：停止后续步骤、OnFail 在 dispatch 协程收到错误。
func TestChainFail(t *testing.T) {
	svc := service.NewService("step-fail", 1)
	errCh := make(chan error, 1)
	inDispatch := make(chan bool, 1)
	svc.RegisterHandler(1, func(ctx *service.Context) {
		ch := step.New(ctx)
		ch.Then(func(st *step.State) error {
			return errors.New("load failed")
		}).Then(func(st *step.State) error {
			t.Error("step after failure must not run")
			return nil
		}).OnFail(func(err error) {
			inDispatch <- service.IsDispatchGoroutine()
			errCh <- err
		}).Run()
	})
	svc.Start()
	defer svc.Stop()
	if err := svc.Deliver(&service.Message{Source: service.SourceSend, Env: &envelope.Envelope{Route: 1}}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errCh:
		if err == nil || err.Error() != "load failed" {
			t.Fatalf("unexpected err: %v", err)
		}
		if !<-inDispatch {
			t.Fatal("OnFail must run in dispatch goroutine")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting OnFail")
	}
}
