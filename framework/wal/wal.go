// Package wal 实现跨组件一致性设施：操作流水 + 幂等重放 + 对账修复（spec §7.3）。
//
// 流程：
//
//	① 写流水 {op_id, type, params, status:init}
//	② flush 相关组件文档
//	③ 批量更新流水 status=applied
//
// 崩溃在 ①② 之间 -> 对账修复 job 扫描 init 流水并重放。
//
// 两条军规：流水先于业务数据落库，记录"操作语义"而非结果；操作语义必须幂等
//（重放先查已处理标记，扣减用条件更新）。
package wal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kkk/gameserver/framework/log"
)

// Status 流水状态。
type Status uint8

const (
	// StatusInit 已写流水，业务未确认完成。
	StatusInit Status = iota
	// StatusApplied 已完成。
	StatusApplied
)

// ErrDuplicate 重复写入同一 op_id。
var ErrDuplicate = errors.New("wal: duplicate op_id")

// Op 操作流水，记录操作语义（type + params）。
type Op struct {
	OpID   string
	UID    uint64
	Type   string
	Params []byte
	Status Status
	At     time.Time
}

// WAL 流水存储抽象。
type WAL interface {
	Begin(ctx context.Context, op Op) error
	MarkApplied(ctx context.Context, opID string) error
	Pending(ctx context.Context) ([]Op, error)
	PendingByUID(ctx context.Context, uid uint64) ([]Op, error)
}

// Memory 内存实现（M4 演示与测试用；生产应换 mongo 实现）。
type Memory struct {
	mu    sync.RWMutex
	ops   map[string]*Op
	order []string
}

// NewMemory 创建内存 WAL。
func NewMemory() *Memory {
	return &Memory{ops: make(map[string]*Op)}
}

// Begin 写 init 流水（op_id 重复返回错误）。
func (m *Memory) Begin(_ context.Context, op Op) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.ops[op.OpID]; dup {
		return ErrDuplicate
	}
	op.Status = StatusInit
	if op.At.IsZero() {
		op.At = time.Now()
	}
	cpy := op
	m.ops[op.OpID] = &cpy
	m.order = append(m.order, op.OpID)
	return nil
}

// MarkApplied 标记流已完成。
func (m *Memory) MarkApplied(_ context.Context, opID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	op, ok := m.ops[opID]
	if !ok {
		return fmt.Errorf("wal: op %q not found", opID)
	}
	op.Status = StatusApplied
	return nil
}

// Pending 返回所有未完成流水（按写入顺序）。
func (m *Memory) Pending(_ context.Context) ([]Op, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Op
	for _, id := range m.order {
		if op := m.ops[id]; op.Status == StatusInit {
			out = append(out, *op)
		}
	}
	return out, nil
}

// PendingByUID 返回指定玩家未完成流水。
func (m *Memory) PendingByUID(_ context.Context, uid uint64) ([]Op, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Op
	for _, id := range m.order {
		if op := m.ops[id]; op.Status == StatusInit && op.UID == uid {
			out = append(out, *op)
		}
	}
	return out, nil
}

// Handler 操作重放处理器：重新执行操作语义，必须幂等。
type Handler func(ctx context.Context, op Op) error

// Replayer 对账修复器：按 op.Type 分发重放。
type Replayer struct {
	wal      WAL
	handlers map[string]Handler
	running  atomic.Bool
}

// NewReplayer 创建对账修复器。
func NewReplayer(w WAL) *Replayer {
	return &Replayer{wal: w, handlers: make(map[string]Handler)}
}

// Register 注册某操作类型的幂等重放处理器。
func (r *Replayer) Register(opType string, h Handler) {
	r.handlers[opType] = h
}

// ReplayAll 重放所有未完成流水，返回成功重放数量。
func (r *Replayer) ReplayAll(ctx context.Context) (int, error) {
	ops, err := r.wal.Pending(ctx)
	if err != nil {
		return 0, err
	}
	return r.replay(ctx, ops)
}

// ReplayUID 重放指定玩家未完成流水。
func (r *Replayer) ReplayUID(ctx context.Context, uid uint64) (int, error) {
	ops, err := r.wal.PendingByUID(ctx, uid)
	if err != nil {
		return 0, err
	}
	return r.replay(ctx, ops)
}

// Run 启动后台对账修复循环：每 interval 扫描一次未完成流水并重放。
// 进程内单例（同一 Replayer 只允许一个循环）；跨进程需配合选主（如 etcd）避免重复执行。
// 重放按流水写入顺序串行执行（同一 uid 的多条流水天然有序）。
func (r *Replayer) Run(ctx context.Context, interval time.Duration) {
	if !r.running.CompareAndSwap(false, true) {
		log.Warn.Printf("wal: repair loop already running")
		return
	}
	defer r.running.Store(false)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info.Printf("wal: repair loop stopped")
			return
		case <-ticker.C:
			n, err := r.ReplayAll(ctx)
			if err != nil {
				log.Warn.Printf("wal: repair failed: %v", err)
				continue
			}
			if n > 0 {
				log.Info.Printf("wal: repaired %d ops", n)
			}
		}
	}
}

func (r *Replayer) replay(ctx context.Context, ops []Op) (int, error) {
	n := 0
	for _, op := range ops {
		h, ok := r.handlers[op.Type]
		if !ok {
			return n, fmt.Errorf("wal: no handler for op type %q", op.Type)
		}
		if err := h(ctx, op); err != nil {
			return n, fmt.Errorf("wal: replay %s: %w", op.OpID, err)
		}
		if err := r.wal.MarkApplied(ctx, op.OpID); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
