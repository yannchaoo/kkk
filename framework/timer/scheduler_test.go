package timer

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestAtFiresOnce(t *testing.T) {
	var fired int32
	s := NewScheduler(func(_ *Timer) { atomic.AddInt32(&fired, 1) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	s.At(time.Now().Add(30*time.Millisecond), 1, 100, 0, nil)

	time.Sleep(200 * time.Millisecond)
	if atomic.LoadInt32(&fired) != 1 {
		t.Fatalf("want 1 fire, got %d", fired)
	}
	// 一次性任务不重复触发。
	time.Sleep(150 * time.Millisecond)
	if atomic.LoadInt32(&fired) != 1 {
		t.Fatalf("one-shot fired again, got %d", fired)
	}
}

func TestEveryFiresRepeatedly(t *testing.T) {
	var fired int32
	s := NewScheduler(func(_ *Timer) { atomic.AddInt32(&fired, 1) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	s.Every(30*time.Millisecond, 1, 100, 0, nil)

	time.Sleep(250 * time.Millisecond)
	if n := atomic.LoadInt32(&fired); n < 3 {
		t.Fatalf("want >=3 fires, got %d", n)
	}
}

// TestDailyAtNextTime 验证"每日 5 点"的首次时间与 24h 间隔。
func TestDailyAtNextTime(t *testing.T) {
	s := NewScheduler(nil)
	id := s.DailyAt(5, 0, 1, 100, 0, nil)
	if id == "" {
		t.Fatal("empty id")
	}

	s.mu.Lock()
	next := s.h[0].Next
	interval := s.h[0].Interval
	s.mu.Unlock()

	if !next.After(time.Now()) {
		t.Fatalf("next should be in future, got %v", next)
	}
	if interval != 24*time.Hour {
		t.Fatalf("interval want 24h, got %v", interval)
	}
	if next.Hour() != 5 || next.Minute() != 0 {
		t.Fatalf("want 05:00, got %v", next)
	}
}

func TestCancel(t *testing.T) {
	s := NewScheduler(nil)
	id := s.At(time.Now().Add(time.Hour), 1, 100, 0, nil)

	if s.Len() != 1 {
		t.Fatalf("len want 1, got %d", s.Len())
	}
	if !s.Cancel(id) {
		t.Fatal("cancel should find the timer")
	}
	if s.Len() != 0 {
		t.Fatalf("len want 0 after cancel, got %d", s.Len())
	}
	if s.Cancel("nope") {
		t.Fatal("cancel unknown id should return false")
	}
}
