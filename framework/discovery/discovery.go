// Package discovery 定义服务发现抽象：service_id → 路由信息 的注册表。
//
// M1 提供内存实现；etcd 实现（lease 保活 + watch 本地路由表）留待 M2，
// 接口保持不变（spec §4.6、§6）。
package discovery

import (
	"context"
	"sync"
)

// State 服务实例状态。
type State int

const (
	// StateOnline 在线，可正常接收流量。
	StateOnline State = iota
	// StateHang 挂起，优雅停机中，不再接新流量。
	StateHang
	// StateOffline 已下线。
	StateOffline
)

// Info 服务实例路由信息。
type Info struct {
	ID    uint64 // service_id，全局唯一数字
	Name  string // 服务名（gate/game/scene/...）
	Addr  string // 跨进程地址 host:port
	World int64  // 所属 world ID
	State State
}

// WorldEvent 跨 world 服务实例变更事件。
type WorldEvent struct {
	World int64
	Info  Info
	Added bool // true=新增/更新，false=移除
}

// Discovery 服务发现接口（M1 只读注册表，Watch 留 M2）。
type Discovery interface {
	// Register 注册/更新一个服务实例。
	Register(info Info) error
	// Deregister 注销一个服务实例。
	Deregister(id uint64) error
	// Get 按 service_id 查询，不存在时 ok=false。
	Get(id uint64) (Info, bool)
	// List 返回全部服务实例快照。
	List() []Info
	// ListWorld 返回指定 world 的服务实例（跨服发现用）。
	ListWorld(world int64) []Info
	// Instances 返回指定服务名的实例：world != 0 时只返回该 world（区分跨 world 同名服务，
	// spec §14.10）；world == 0 表示不限 world（全部）。
	Instances(name string, world int64) []Info
	// WatchWorlds 持续监听服务实例变更（跨 world 发现）。worlds 为空表示监听全部；
	// fn 在后台 goroutine 调用，ctx 取消后停止。
	WatchWorlds(ctx context.Context, worlds []int64, fn func(WorldEvent)) error
}

// Memory 内存实现，适用于单进程 all-in-one 或开发环境。
type Memory struct {
	mu sync.RWMutex
	m  map[uint64]Info

	watchMu  sync.Mutex
	watchers map[uint64]watcher
	watchSeq uint64
}

// watcher 跨 world 监听订阅者。
type watcher struct {
	fn     func(WorldEvent)
	accept func(int64) bool
}

// NewMemory 创建内存发现实现。
func NewMemory() *Memory {
	return &Memory{
		m:        make(map[uint64]Info),
		watchers: make(map[uint64]watcher),
	}
}

// Register 注册/更新服务实例。
func (d *Memory) Register(info Info) error {
	d.mu.Lock()
	d.m[info.ID] = info
	d.mu.Unlock()
	d.notify(WorldEvent{World: info.World, Info: info, Added: true})
	return nil
}

// Deregister 注销服务实例。
func (d *Memory) Deregister(id uint64) error {
	d.mu.Lock()
	info, ok := d.m[id]
	delete(d.m, id)
	d.mu.Unlock()
	if ok {
		d.notify(WorldEvent{World: info.World, Info: info, Added: false})
	}
	return nil
}

// Get 按 service_id 查询。
func (d *Memory) Get(id uint64) (Info, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	info, ok := d.m[id]
	return info, ok
}

// List 返回全部实例快照。
func (d *Memory) List() []Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]Info, 0, len(d.m))
	for _, info := range d.m {
		out = append(out, info)
	}
	return out
}

// ListWorld 返回指定 world 的实例快照。
func (d *Memory) ListWorld(world int64) []Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []Info
	for _, info := range d.m {
		if info.World == world {
			out = append(out, info)
		}
	}
	return out
}

// Instances 返回指定服务名的实例（world != 0 时仅该 world；world == 0 不限）。
func (d *Memory) Instances(name string, world int64) []Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []Info
	for _, info := range d.m {
		if info.Name == name && (world == 0 || info.World == world) {
			out = append(out, info)
		}
	}
	return out
}

// WatchWorlds 监听服务实例变更（worlds 为空表示全部）。
func (d *Memory) WatchWorlds(ctx context.Context, worlds []int64, fn func(WorldEvent)) error {
	accept := worldFilter(worlds)
	d.watchMu.Lock()
	d.watchSeq++
	id := d.watchSeq
	d.watchers[id] = watcher{fn: fn, accept: accept}
	d.watchMu.Unlock()

	go func() {
		<-ctx.Done()
		d.watchMu.Lock()
		delete(d.watchers, id)
		d.watchMu.Unlock()
	}()
	return nil
}

// notify 向订阅者分发事件（锁外调用，单个订阅者 panic 不影响其它订阅者）。
func (d *Memory) notify(ev WorldEvent) {
	d.watchMu.Lock()
	list := make([]watcher, 0, len(d.watchers))
	for _, w := range d.watchers {
		list = append(list, w)
	}
	d.watchMu.Unlock()

	for _, w := range list {
		if w.accept(ev.World) {
			safeCall(w.fn, ev)
		}
	}
}

// worldFilter 生成 world 过滤函数：空列表接受全部。
func worldFilter(worlds []int64) func(int64) bool {
	if len(worlds) == 0 {
		return func(int64) bool { return true }
	}
	set := make(map[int64]struct{}, len(worlds))
	for _, w := range worlds {
		set[w] = struct{}{}
	}
	return func(w int64) bool {
		_, ok := set[w]
		return ok
	}
}

func safeCall(fn func(WorldEvent), ev WorldEvent) {
	defer func() { _ = recover() }()
	fn(ev)
}
