// Package discovery 定义服务发现抽象：service_id → 路由信息 的注册表。
//
// M1 提供内存实现；etcd 实现（lease 保活 + watch 本地路由表）留待 M2，
// 接口保持不变（spec §4.6、§6）。
package discovery

import "sync"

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
	// Instances 返回指定服务名的所有实例（可跨 world，用于区分同名服务）。
	Instances(name string) []Info
}

// Memory 内存实现，适用于单进程 all-in-one 或开发环境。
type Memory struct {
	mu sync.RWMutex
	m  map[uint64]Info
}

// NewMemory 创建内存发现实现。
func NewMemory() *Memory {
	return &Memory{m: make(map[uint64]Info)}
}

// Register 注册/更新服务实例。
func (d *Memory) Register(info Info) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.m[info.ID] = info
	return nil
}

// Deregister 注销服务实例。
func (d *Memory) Deregister(id uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.m, id)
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

// Instances 返回指定服务名的所有实例。
func (d *Memory) Instances(name string) []Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []Info
	for _, info := range d.m {
		if info.Name == name {
			out = append(out, info)
		}
	}
	return out
}
