// Package timer 实现持久化定时器（spec §7.5）：
// 定时任务先落存储（timers 集合）再标完成，崩溃恢复后扫描 exec_at<=now 补执行；
// 触发语义 at-least-once，投递的 op 必须幂等。
package timer

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kkk/gameserver/framework/log"
)

// Status 定时任务状态。
type Status uint8

const (
	// StatusPending 待触发。
	StatusPending Status = iota
	// StatusDone 已触发。
	StatusDone
)

// Timer 一条持久化定时任务。
type Timer struct {
	ID            string
	ExecAt        time.Time
	TargetService uint64 // 目标 service_id（0 表示全服事件）
	Op            int32  // 消息号（route）
	UID           int64  // 关联玩家（0 表示无）
	Params        []byte
	Status        Status
}

// Store 定时器存储抽象。
type Store interface {
	// Add 写入一条待触发任务。
	Add(ctx context.Context, t Timer) error
	// Due 返回 exec_at <= now 的 pending 任务（按 exec_at 升序，最多 limit 条）。
	Due(ctx context.Context, now time.Time, limit int) ([]Timer, error)
	// MarkDone 标记任务完成。
	MarkDone(ctx context.Context, id string) error
}

// DeliverFn 触发回调：把到期任务投递到目标服务（通常是 rpc.Send/Call）。
type DeliverFn func(ctx context.Context, t Timer) error

// Manager 定时器管理器。
type Manager struct {
	store    Store
	deliver  DeliverFn
	interval time.Duration
	limit    int

	seq     atomic.Uint64
	mu      sync.Mutex
	running bool
}

// New 创建定时器管理器。
func New(store Store, deliver DeliverFn, interval time.Duration, limit int) *Manager {
	if interval <= 0 {
		interval = time.Second
	}
	if limit <= 0 {
		limit = 100
	}
	return &Manager{store: store, deliver: deliver, interval: interval, limit: limit}
}

// Add 新增一条定时任务（execAt 到点后触发），返回任务 ID。
func (m *Manager) Add(ctx context.Context, execAt time.Time, target uint64, op int32, uid int64, params []byte) (string, error) {
	id := fmt.Sprintf("t-%d-%d", time.Now().UnixNano(), m.seq.Add(1))
	t := Timer{ID: id, ExecAt: execAt, TargetService: target, Op: op, UID: uid, Params: params, Status: StatusPending}
	if err := m.store.Add(ctx, t); err != nil {
		return "", err
	}
	return id, nil
}

// Tick 执行一轮：扫描到期任务 → 投递 → 标记完成。
// 投递成功才标完成；失败保留 pending，下一轮重试（at-least-once）。
func (m *Manager) Tick(ctx context.Context) (int, error) {
	due, err := m.store.Due(ctx, time.Now(), m.limit)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, t := range due {
		if err := m.deliver(ctx, t); err != nil {
			log.Warn.Printf("timer %s (op=%d) deliver failed: %v", t.ID, t.Op, err)
			continue
		}
		if err := m.store.MarkDone(ctx, t.ID); err != nil {
			log.Warn.Printf("timer %s mark done failed: %v", t.ID, err)
			continue
		}
		n++
	}
	return n, nil
}

// Run 启动后台循环（进程内单例）：启动先补执行到期任务，之后周期 Tick。
func (m *Manager) Run(ctx context.Context) {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		log.Warn.Printf("timer: run already started")
		return
	}
	m.running = true
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.running = false
		m.mu.Unlock()
	}()

	// 崩溃恢复：启动时补执行已到期未完成的任务。
	if n, err := m.Tick(ctx); err != nil {
		log.Warn.Printf("timer: recover failed: %v", err)
	} else if n > 0 {
		log.Info.Printf("timer: recovered %d due timers", n)
	}

	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info.Printf("timer: stopped")
			return
		case <-ticker.C:
			if n, err := m.Tick(ctx); err != nil {
				log.Warn.Printf("timer: tick failed: %v", err)
			} else if n > 0 {
				log.Info.Printf("timer: fired %d timers", n)
			}
		}
	}
}

// Memory 内存 Store（单机/测试）。
type Memory struct {
	mu     sync.Mutex
	timers map[string]Timer
}

// NewMemory 创建内存 Store。
func NewMemory() *Memory { return &Memory{timers: make(map[string]Timer)} }

// Add 写入任务。
func (m *Memory) Add(_ context.Context, t Timer) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timers[t.ID] = t
	return nil
}

// Due 返回到期任务。
func (m *Memory) Due(_ context.Context, now time.Time, limit int) ([]Timer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var due []Timer
	for _, t := range m.timers {
		if t.Status == StatusPending && !t.ExecAt.After(now) {
			due = append(due, t)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].ExecAt.Before(due[j].ExecAt) })
	if len(due) > limit {
		due = due[:limit]
	}
	return due, nil
}

// MarkDone 标记完成。
func (m *Memory) MarkDone(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.timers[id]
	if !ok {
		return fmt.Errorf("timer %q not found", id)
	}
	t.Status = StatusDone
	m.timers[id] = t
	return nil
}
