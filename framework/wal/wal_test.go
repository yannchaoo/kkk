package wal

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestRepairLoop 验证后台修复循环：扫描 init 流水重放一次，之后标记 applied 不再重放。
func TestRepairLoop(t *testing.T) {
	w := NewMemory()
	r := NewReplayer(w)
	var replayed int32
	r.Register("op", func(_ context.Context, _ Op) error {
		atomic.AddInt32(&replayed, 1)
		return nil
	})

	if err := w.Begin(context.Background(), Op{OpID: "a", UID: 1, Type: "op"}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Run(ctx, 20*time.Millisecond)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && atomic.LoadInt32(&replayed) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&replayed) == 0 {
		t.Fatal("op not replayed by repair loop")
	}

	// 给循环多次 tick 的机会，确认不会重复重放（MarkApplied 生效）。
	time.Sleep(120 * time.Millisecond)
	if n := atomic.LoadInt32(&replayed); n != 1 {
		t.Fatalf("want replayed exactly once, got %d", n)
	}
}

// TestRepairLoopSingleton 验证同一 Replayer 只允许一个循环。
func TestRepairLoopSingleton(t *testing.T) {
	r := NewReplayer(NewMemory())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go r.Run(ctx, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond) // 等第一个循环进入并占位
	// 第二次应立即返回（不阻塞）。
	done := make(chan struct{})
	go func() { r.Run(ctx, 10*time.Millisecond); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("second Run should return immediately")
	}
}
