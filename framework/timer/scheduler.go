// Package timer 提供内存定时调度器（非持久化）。
//
// 支持两类任务：
//   - 一次性：在指定未来时刻触发一次（At）；
//   - 周期性：按固定间隔触发（Every），或每日固定时刻触发（DailyAt，如每日 5 点，间隔 24h）。
//
// 任务只存在于内存：进程重启后失效。需要跨重启存活的业务应改为"可重算"（如从存储的
// next_at 字段重算），而不是依赖内存任务。
package timer

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Timer 一个调度任务。
type Timer struct {
	ID       string
	Next     time.Time     // 下次触发时刻
	Interval time.Duration // 0 表示一次性；>0 表示周期任务
	Target   uint64        // 目标 service_id
	Op       int32         // 消息号（route）
	UID      int64         // 关联玩家（0 表示无）
	Params   []byte

	index int // 堆内索引（container/heap 维护）
}

// DeliverFn 触发回调（通常投递到目标服务的 mailbox）。
type DeliverFn func(t *Timer)

// Scheduler 内存定时调度器（最小堆 + 单调度循环）。
type Scheduler struct {
	mu      sync.Mutex
	h       timerHeap
	seq     atomic.Uint64
	deliver DeliverFn
	wake    chan struct{} // 有新任务/取消时唤醒调度循环
	quit    chan struct{}

	running bool
}

// NewScheduler 创建调度器。deliver 在任务到期时调用。
func NewScheduler(deliver DeliverFn) *Scheduler {
	return &Scheduler{
		deliver: deliver,
		wake:    make(chan struct{}, 1),
		quit:    make(chan struct{}),
	}
}

// At 在 at 时刻触发一次。
func (s *Scheduler) At(at time.Time, target uint64, op int32, uid int64, params []byte) string {
	return s.add(&Timer{Next: at, Target: target, Op: op, UID: uid, Params: params})
}

// Every 从 now+interval 起，每 interval 触发一次（interval 必须 > 0）。
func (s *Scheduler) Every(interval time.Duration, target uint64, op int32, uid int64, params []byte) string {
	if interval <= 0 {
		return ""
	}
	return s.add(&Timer{
		Next:     time.Now().Add(interval),
		Interval: interval,
		Target:   target,
		Op:       op,
		UID:      uid,
		Params:   params,
	})
}

// DailyAt 每日 hour:minute 触发：首次为下一个该时刻，之后每 24h。
// 例：DailyAt(5, 0) 即"每日 5 点触发，间隔 24 小时"。
func (s *Scheduler) DailyAt(hour, minute int, target uint64, op int32, uid int64, params []byte) string {
	now := time.Now()
	next := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location())
	if !next.After(now) {
		next = next.Add(24 * time.Hour)
	}
	return s.add(&Timer{
		Next:     next,
		Interval: 24 * time.Hour,
		Target:   target,
		Op:       op,
		UID:      uid,
		Params:   params,
	})
}

func (s *Scheduler) add(t *Timer) string {
	t.ID = fmt.Sprintf("t-%d-%d", time.Now().UnixNano(), s.seq.Add(1))
	s.mu.Lock()
	heap.Push(&s.h, t)
	s.mu.Unlock()
	s.signal()
	return t.ID
}

// Cancel 按 ID 取消任务，返回是否找到。
func (s *Scheduler) Cancel(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, t := range s.h {
		if t.ID == id {
			heap.Remove(&s.h, i)
			return true
		}
	}
	return false
}

// Len 返回当前任务数。
func (s *Scheduler) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.h.Len()
}

// Run 启动调度循环（阻塞，直到 ctx 取消或 Stop）。进程内单例。
func (s *Scheduler) Run(ctx context.Context) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running = false
		s.mu.Unlock()
	}()

	for {
		next := s.peek()
		if next.IsZero() {
			// 无任务：等待唤醒。
			select {
			case <-ctx.Done():
				return
			case <-s.quit:
				return
			case <-s.wake:
			}
			continue
		}

		tmr := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			tmr.Stop()
			return
		case <-s.quit:
			tmr.Stop()
			return
		case <-s.wake:
			tmr.Stop() // 有更早的任务或取消，重新计算
		case <-tmr.C:
			s.fireDue()
		}
	}
}

// fireDue 触发所有已到期任务（周期任务计算下一次时间后重新入堆）。
func (s *Scheduler) fireDue() {
	now := time.Now()
	for {
		s.mu.Lock()
		if s.h.Len() == 0 || s.h[0].Next.After(now) {
			s.mu.Unlock()
			return
		}
		t := heap.Pop(&s.h).(*Timer)
		if t.Interval > 0 {
			// 周期任务：下次时间按间隔推进，跳过已过期的周期（不补触发）。
			t.Next = t.Next.Add(t.Interval)
			for !t.Next.After(now) {
				t.Next = t.Next.Add(t.Interval)
			}
			heap.Push(&s.h, t)
		}
		s.mu.Unlock()

		if s.deliver != nil {
			s.deliver(t)
		}
	}
}

func (s *Scheduler) peek() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.h.Len() == 0 {
		return time.Time{}
	}
	return s.h[0].Next
}

func (s *Scheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Stop 停止调度循环（幂等）。
func (s *Scheduler) Stop() {
	select {
	case <-s.quit:
	default:
		close(s.quit)
	}
}

// timerHeap 最小堆（按 Next 升序）。
type timerHeap []*Timer

func (h timerHeap) Len() int            { return len(h) }
func (h timerHeap) Less(i, j int) bool  { return h[i].Next.Before(h[j].Next) }
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *timerHeap) Push(x any) {
	t := x.(*Timer)
	t.index = len(*h)
	*h = append(*h, t)
}

func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}
