// Package player 实现玩家实体管理 + 逐组件落库 + WAL 一致性操作（spec §7）。
package player

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/kkk/gameserver/framework/entity"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/store"
	"github.com/kkk/gameserver/framework/wal"
)

// ErrNotLoaded 实体未加载（离线或尚未加载）。
var ErrNotLoaded = errors.New("player: entity not loaded")

// ErrInCross 实体处于跨服冻结态，本服禁止写入/落库/驱逐（spec §7.4）。
var ErrInCross = errors.New("player: entity frozen (in_cross)")

// CrossSnapshot 进入跨服时生成本服的只读数据快照（随调用带给跨服 room）。
type CrossSnapshot struct {
	UID        uint64                     `json:"uid"`
	Components map[string]json.RawMessage `json:"components"`
}

// coreComponents 登录时加载的核心组件。
var coreComponents = []string{"wallet"}

// Manager 玩家实体管理器。
type Manager struct {
	repo     store.Repository
	wal      wal.WAL
	replayer *wal.Replayer

	mu         sync.RWMutex
	entities   map[uint64]*entity.Entity
	lastActive map[uint64]time.Time // 实体最后访问时间（闲置驱逐用）
	loadGroup  singleflight.Group   // 同一 uid 并发 Load 只真正加载一次
}

// NewManager 创建玩家实体管理器。
func NewManager(repo store.Repository, w wal.WAL) *Manager {
	m := &Manager{
		repo:       repo,
		wal:        w,
		replayer:   wal.NewReplayer(w),
		entities:   make(map[uint64]*entity.Entity),
		lastActive: make(map[uint64]time.Time),
	}
	m.registerWALHandlers()
	return m
}

// Load 加载玩家实体（已在内存直接返回；否则从存储恢复并补默认组件）。
// 同一 uid 的并发调用经 singleflight 合并，只真正加载一次。
func (m *Manager) Load(ctx context.Context, uid uint64) (*entity.Entity, error) {
	m.mu.RLock()
	if e, ok := m.entities[uid]; ok {
		m.mu.RUnlock()
		return e, nil
	}
	m.mu.RUnlock()

	v, err, _ := m.loadGroup.Do(strconv.FormatUint(uid, 10), func() (any, error) {
		// double check
		m.mu.RLock()
		if e, ok := m.entities[uid]; ok {
			m.mu.RUnlock()
			return e, nil
		}
		m.mu.RUnlock()

		data, err := m.repo.Load(ctx, uid, coreComponents)
		if err != nil {
			return nil, err
		}
		e := entity.New(uid)
		e.SetLoader(m.componentLoader) // 非核心组件按需懒加载
		for name, b := range data {
			if err := e.Restore(name, b); err != nil {
				return nil, err
			}
		}
		ensureDefaults(e)

		m.mu.Lock()
		m.entities[uid] = e
		m.lastActive[uid] = time.Now()
		m.mu.Unlock()
		return e, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*entity.Entity), nil
}

// GetLoaded 返回已加载实体；未加载（离线/从未加载）时返回 ErrNotLoaded，不触发加载。
func (m *Manager) GetLoaded(uid uint64) (*entity.Entity, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if e, ok := m.entities[uid]; ok {
		return e, nil
	}
	return nil, ErrNotLoaded
}

// Get 获取已加载实体。
func (m *Manager) Get(uid uint64) (*entity.Entity, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.entities[uid]
	return e, ok
}

// Flush 落库实体脏组件。
func (m *Manager) Flush(ctx context.Context, e *entity.Entity) error {
	return m.flush(ctx, e)
}

// Unload 卸载实体并落库脏组件。跨服冻结中的实体拒绝卸载。
func (m *Manager) Unload(ctx context.Context, uid uint64) error {
	m.mu.Lock()
	e, ok := m.entities[uid]
	if ok && e.InCross() {
		m.mu.Unlock()
		return ErrInCross
	}
	if ok {
		delete(m.entities, uid)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}
	return m.flush(ctx, e)
}

// EnterCross 进入跨服冻结态（spec §7.4）：生成已加载组件的只读快照、标记实体 in_cross，
// 冻结期间本服禁止落库/驱逐/改金币等写入。返回快照字节（JSON，供跨服 room 使用）。
func (m *Manager) EnterCross(ctx context.Context, uid uint64) ([]byte, error) {
	e, err := m.Load(ctx, uid)
	if err != nil {
		return nil, err
	}
	data, err := e.SnapshotAll()
	if err != nil {
		return nil, err
	}
	snap := CrossSnapshot{UID: uid, Components: make(map[string]json.RawMessage, len(data))}
	for name, raw := range data {
		snap.Components[name] = json.RawMessage(raw)
	}
	out, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	e.SetInCross(true)
	m.Touch(uid)
	return out, nil
}

// ExitCross 解除跨服冻结（结算回传后由本服解冻，再以唯一写点落库发奖）。
func (m *Manager) ExitCross(uid uint64) {
	if e, ok := m.Get(uid); ok {
		e.SetInCross(false)
	}
}

// InCross 返回实体是否处于跨服冻结态。
func (m *Manager) InCross(uid uint64) bool {
	e, ok := m.Get(uid)
	return ok && e.InCross()
}

// Touch 更新实体活跃时间（在线操作时调用，防止被闲置驱逐）。
func (m *Manager) Touch(uid uint64) {
	m.mu.Lock()
	if _, ok := m.entities[uid]; ok {
		m.lastActive[uid] = time.Now()
	}
	m.mu.Unlock()
}

// EvictIdle 驱逐闲置超过 threshold 的实体（落库脏组件后移除），返回驱逐数量。
func (m *Manager) EvictIdle(ctx context.Context, threshold time.Duration) int {
	now := time.Now()
	m.mu.RLock()
	var victims []uint64
	for uid, e := range m.entities {
		if e.InCross() { // 跨服冻结中的实体不参与闲置驱逐
			continue
		}
		last, ok := m.lastActive[uid]
		if !ok || now.Sub(last) > threshold {
			victims = append(victims, uid)
		}
	}
	m.mu.RUnlock()

	n := 0
	for _, uid := range victims {
		if err := m.Unload(ctx, uid); err != nil {
			log.Warn.Printf("player %d: evict flush failed: %v", uid, err)
			continue
		}
		m.mu.Lock()
		delete(m.lastActive, uid)
		m.mu.Unlock()
		n++
	}
	return n
}

// RunEvictor 后台定期驱逐闲置实体（进程内单例由调用方保证）。
func (m *Manager) RunEvictor(ctx context.Context, interval, threshold time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if n := m.EvictIdle(ctx, threshold); n > 0 {
				log.Info.Printf("player: evicted %d idle entities", n)
			}
		}
	}
}

// componentLoader 从存储按需加载单个组件；缺失时返回默认组件。
func (m *Manager) componentLoader(ctx context.Context, uid uint64, name string) (entity.Component, error) {
	c, ok := entity.NewComponent(name)
	if !ok {
		return nil, fmt.Errorf("player: unknown component %q", name)
	}
	data, err := m.repo.Load(ctx, uid, []string{name})
	if err != nil {
		return nil, err
	}
	if b, ok := data[name]; ok {
		if err := json.Unmarshal(b, c); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Replay 对账修复：重放所有未完成流水。
func (m *Manager) Replay(ctx context.Context) (int, error) {
	return m.replayer.ReplayAll(ctx)
}

func (m *Manager) flush(ctx context.Context, e *entity.Entity) error {
	if e.InCross() {
		return ErrInCross
	}
	dirty := e.DirtyComponents()
	if len(dirty) == 0 {
		return nil
	}
	names := make([]string, len(dirty))
	for i, c := range dirty {
		names[i] = c.Name()
	}
	data, err := e.Snapshot(names)
	if err != nil {
		return err
	}
	if err := m.repo.Save(ctx, e.UID(), data); err != nil {
		return err
	}
	for _, n := range names {
		e.ClearDirty(n)
	}
	log.Info.Printf("player %d: flushed %v", e.UID(), names)
	return nil
}

func ensureDefaults(e *entity.Entity) {
	if _, ok := e.Get("wallet"); !ok {
		e.Add(newWalletComp())
	}
}
