// Package store 定义玩家组件存储抽象（spec §7.1、§7.2）。
//
// 逐组件分表：每个组件映射一个集合（组件名 = 集合名），按 uid 索引。
// 只持久化"注册了存储映射"的组件；运行时组件（buff、位置等）不进存储。
package store

import (
	"context"
	"sync"
)

// Repository 组件存储接口。
type Repository interface {
	// Load 按 uid 加载指定组件，返回 组件名 -> JSON。
	Load(ctx context.Context, uid uint64, comps []string) (map[string][]byte, error)
	// Save 保存指定组件（upsert）。
	Save(ctx context.Context, uid uint64, data map[string][]byte) error
	// Delete 删除指定组件。
	Delete(ctx context.Context, uid uint64, comps []string) error
}

// Memory 内存实现，适用于单测与本地演示（不依赖真实 mongo）。
type Memory struct {
	mu   sync.RWMutex
	data map[uint64]map[string][]byte
}

// NewMemory 创建内存存储。
func NewMemory() *Memory {
	return &Memory{data: make(map[uint64]map[string][]byte)}
}

// Load 加载指定组件。
func (m *Memory) Load(_ context.Context, uid uint64, comps []string) (map[string][]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string][]byte, len(comps))
	rec, ok := m.data[uid]
	if !ok {
		return out, nil
	}
	for _, c := range comps {
		if data, ok := rec[c]; ok {
			out[c] = append([]byte(nil), data...)
		}
	}
	return out, nil
}

// Save 保存指定组件。
func (m *Memory) Save(_ context.Context, uid uint64, data map[string][]byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.data[uid]
	if !ok {
		rec = make(map[string][]byte)
		m.data[uid] = rec
	}
	for c, d := range data {
		rec[c] = append([]byte(nil), d...)
	}
	return nil
}

// Delete 删除指定组件。
func (m *Memory) Delete(_ context.Context, uid uint64, comps []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.data[uid]
	if !ok {
		return nil
	}
	for _, c := range comps {
		delete(rec, c)
	}
	if len(rec) == 0 {
		delete(m.data, uid)
	}
	return nil
}
