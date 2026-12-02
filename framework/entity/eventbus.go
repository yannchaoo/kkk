package entity

import (
	"fmt"
	"sync"
)

// EventBus 实体内事件总线：组件间联动，不出实体边界、不跨协程。
type EventBus struct {
	mu   sync.RWMutex
	subs map[string][]func(data interface{})
}

// NewEventBus 创建事件总线。
func NewEventBus() *EventBus {
	return &EventBus{subs: make(map[string][]func(data interface{}))}
}

// Subscribe 订阅事件。
func (b *EventBus) Subscribe(event string, fn func(data interface{})) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs[event] = append(b.subs[event], fn)
}

// Publish 发布事件（同步调用所有订阅者）。
func (b *EventBus) Publish(event string, data interface{}) {
	b.mu.RLock()
	handlers := append([]func(interface{}){}, b.subs[event]...)
	b.mu.RUnlock()
	for _, fn := range handlers {
		fn(data)
	}
}

// 组件工厂注册：组件名 -> 构造函数，用于从存储恢复组件。
var (
	facMu     sync.RWMutex
	factories = make(map[string]func() Component)
)

// RegisterFactory 注册组件工厂（业务 init 时调用）。
func RegisterFactory(name string, f func() Component) {
	facMu.Lock()
	defer facMu.Unlock()
	if _, dup := factories[name]; dup {
		panic(fmt.Sprintf("entity: component %q already registered", name))
	}
	factories[name] = f
}

// NewComponent 按组件名创建实例。
func NewComponent(name string) (Component, bool) {
	facMu.RLock()
	defer facMu.RUnlock()
	f, ok := factories[name]
	if !ok {
		return nil, false
	}
	return f(), true
}
