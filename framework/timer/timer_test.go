package timer

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestTickFiresDueAndMarksDone(t *testing.T) {
	store := NewMemory()
	var fired int32
	m := New(store, func(_ context.Context, _ Timer) error {
		atomic.AddInt32(&fired, 1)
		return nil
	}, time.Second, 100)

	// 已到期。
	if _, err := m.Add(context.Background(), time.Now().Add(-time.Second), 1, 100, 0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	// 未到期（不应触发）。
	if _, err := m.Add(context.Background(), time.Now().Add(time.Hour), 1, 101, 0, nil); err != nil {
		t.Fatal(err)
	}

	n, err := m.Tick(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want 1 fired, got %d", n)
	}
	if atomic.LoadInt32(&fired) != 1 {
		t.Fatalf("deliver want 1, got %d", fired)
	}

	// 再 Tick 不重复触发。
	if n, _ := m.Tick(context.Background()); n != 0 {
		t.Fatalf("second tick want 0, got %d", n)
	}
}

func TestDeliverFailureKeepsPending(t *testing.T) {
	store := NewMemory()
	var attempts int32
	m := New(store, func(_ context.Context, _ Timer) error {
		if atomic.AddInt32(&attempts, 1) == 1 {
			return errors.New("boom")
		}
		return nil
	}, time.Second, 100)

	if _, err := m.Add(context.Background(), time.Now().Add(-time.Second), 1, 100, 0, nil); err != nil {
		t.Fatal(err)
	}

	// 第一次投递失败：不标完成。
	if n, _ := m.Tick(context.Background()); n != 0 {
		t.Fatalf("want 0 fired on failure, got %d", n)
	}
	// 第二次重试成功。
	if n, _ := m.Tick(context.Background()); n != 1 {
		t.Fatalf("want 1 on retry, got %d", n)
	}
	// 第三次已完成不重复。
	if n, _ := m.Tick(context.Background()); n != 0 {
		t.Fatalf("want 0 after done, got %d", n)
	}
}

// TestRecoverOnRun 验证启动补执行：Run 启动时立即处理已到期任务。
func TestRecoverOnRun(t *testing.T) {
	store := NewMemory()
	// 模拟崩溃前已落库、到期未完成。
	_ = store.Add(context.Background(), Timer{ID: "old", ExecAt: time.Now().Add(-time.Hour), TargetService: 1, Op: 100, Status: StatusPending})

	var fired int32
	m := New(store, func(_ context.Context, _ Timer) error {
		atomic.AddInt32(&fired, 1)
		return nil
	}, 50*time.Millisecond, 100)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go m.Run(ctx)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && atomic.LoadInt32(&fired) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&fired) != 1 {
		t.Fatal("recover should fire the overdue timer exactly once")
	}
}
