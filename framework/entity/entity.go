// Package entity 实现玩家实体与轻充血数据组件（spec §4.5、§7）。
//
// 实体是组件容器；组件可携带维护自身不变量的纯数据方法，但**不做 IO、不依赖其他组件**；
// 跨组件编排在 Module；组件间联动走实体内事件总线（不出实体边界）。
package entity

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
)

// Loader 组件懒加载器：从未加载的存储里恢复一个组件（不存在时返回默认组件）。
type Loader func(ctx context.Context, uid uint64, name string) (Component, error)

// Component 数据组件接口。
type Component interface {
	// Name 组件名（同时作为集合名，spec §7.1 组件→集合映射）。
	Name() string
	// Dirty 是否有未落库修改。
	Dirty() bool
	// MarkDirty 标记脏。
	MarkDirty()
	// ClearDirty 清除脏标记（落库成功后调用）。
	ClearDirty()
}

// Base 组件基类，embed 提供脏标记管理。
type Base struct {
	dirty bool
}

// Dirty 是否有未落库修改。
func (b *Base) Dirty() bool { return b.dirty }

// MarkDirty 标记脏。
func (b *Base) MarkDirty() { b.dirty = true }

// ClearDirty 清除脏标记。
func (b *Base) ClearDirty() { b.dirty = false }

// Entity 玩家实体（组件容器）。
type Entity struct {
	uid uint64

	mu     sync.Mutex
	comps  map[string]Component
	bus    *EventBus
	loader Loader
	// inCross 跨服冻结标记（spec §7.4）：玩家跨服期间本服实体冻结，禁止本地落库/驱逐，
	// 跨服只操作只读快照，结算回传后由本服解冻并以唯一写点落库。
	inCross bool
}

// New 创建实体。
func New(uid uint64) *Entity {
	return &Entity{
		uid:   uid,
		comps: make(map[string]Component),
		bus:   NewEventBus(),
	}
}

// UID 返回实体所属玩家 ID。
func (e *Entity) UID() uint64 { return e.uid }

// Bus 返回实体内事件总线。
func (e *Entity) Bus() *EventBus { return e.bus }

// Add 添加/替换一个组件。
func (e *Entity) Add(c Component) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.comps[c.Name()] = c
}

// Get 获取组件。
func (e *Entity) Get(name string) (Component, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	c, ok := e.comps[name]
	return c, ok
}

// SetLoader 设置组件懒加载器（非核心组件按需加载）。
func (e *Entity) SetLoader(fn Loader) {
	e.mu.Lock()
	e.loader = fn
	e.mu.Unlock()
}

// SetInCross 设置跨服冻结态（spec §7.4）。
func (e *Entity) SetInCross(v bool) {
	e.mu.Lock()
	e.inCross = v
	e.mu.Unlock()
}

// InCross 返回是否处于跨服冻结态。
func (e *Entity) InCross() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.inCross
}

// ComponentNames 返回已加载组件名（升序快照）。
func (e *Entity) ComponentNames() []string {
	e.mu.Lock()
	names := make([]string, 0, len(e.comps))
	for n := range e.comps {
		names = append(names, n)
	}
	e.mu.Unlock()
	sort.Strings(names)
	return names
}

// SnapshotAll 序列化当前已加载的全部组件（跨服只读快照用）。
func (e *Entity) SnapshotAll() (map[string][]byte, error) {
	return e.Snapshot(e.ComponentNames())
}

// LoadComponent 获取组件；不存在时经 loader 懒加载并缓存。
func (e *Entity) LoadComponent(ctx context.Context, name string) (Component, error) {
	e.mu.Lock()
	if c, ok := e.comps[name]; ok {
		e.mu.Unlock()
		return c, nil
	}
	loader := e.loader
	e.mu.Unlock()
	if loader == nil {
		return nil, fmt.Errorf("entity %d: no loader for component %q", e.uid, name)
	}
	c, err := loader(ctx, e.uid, name)
	if err != nil {
		return nil, err
	}
	e.Add(c)
	return c, nil
}

// Snapshot 序列化指定组件（name -> JSON），用于落库。
func (e *Entity) Snapshot(names []string) (map[string][]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string][]byte, len(names))
	for _, n := range names {
		c, ok := e.comps[n]
		if !ok {
			continue
		}
		data, err := json.Marshal(c)
		if err != nil {
			return nil, fmt.Errorf("entity %d: marshal component %q: %w", e.uid, n, err)
		}
		out[n] = data
	}
	return out, nil
}

// Restore 从 JSON 恢复组件（需已注册组件工厂）。
func (e *Entity) Restore(name string, data []byte) error {
	c, ok := NewComponent(name)
	if !ok {
		return fmt.Errorf("entity %d: unknown component %q", e.uid, name)
	}
	if err := json.Unmarshal(data, c); err != nil {
		return fmt.Errorf("entity %d: unmarshal component %q: %w", e.uid, name, err)
	}
	e.Add(c)
	return nil
}

// DirtyComponents 返回所有脏组件。
func (e *Entity) DirtyComponents() []Component {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []Component
	for _, c := range e.comps {
		if c.Dirty() {
			out = append(out, c)
		}
	}
	return out
}

// ClearDirty 清除指定组件的脏标记。
func (e *Entity) ClearDirty(name string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if c, ok := e.comps[name]; ok {
		c.ClearDirty()
	}
}
