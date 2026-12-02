// Package player 实现玩家实体管理 + 逐组件落库 + WAL 一致性操作（spec §7）。
package player

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"golang.org/x/sync/singleflight"

	"github.com/kkk/gameserver/framework/entity"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/store"
	"github.com/kkk/gameserver/framework/wal"
)

// ErrNotLoaded 实体未加载（离线或尚未加载）。
var ErrNotLoaded = errors.New("player: entity not loaded")

// coreComponents 登录时加载的核心组件。
var coreComponents = []string{"wallet"}

// Manager 玩家实体管理器。
type Manager struct {
	repo     store.Repository
	wal      wal.WAL
	replayer *wal.Replayer

	mu        sync.RWMutex
	entities  map[uint64]*entity.Entity
	loadGroup singleflight.Group // 同一 uid 并发 Load 只真正加载一次
}

// NewManager 创建玩家实体管理器。
func NewManager(repo store.Repository, w wal.WAL) *Manager {
	m := &Manager{
		repo:     repo,
		wal:      w,
		replayer: wal.NewReplayer(w),
		entities: make(map[uint64]*entity.Entity),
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
		for name, b := range data {
			if err := e.Restore(name, b); err != nil {
				return nil, err
			}
		}
		ensureDefaults(e)

		m.mu.Lock()
		m.entities[uid] = e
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

// Unload 卸载实体并落库脏组件。
func (m *Manager) Unload(ctx context.Context, uid uint64) error {
	m.mu.Lock()
	e, ok := m.entities[uid]
	if ok {
		delete(m.entities, uid)
	}
	m.mu.Unlock()
	if !ok {
		return nil
	}
	return m.flush(ctx, e)
}

// Replay 对账修复：重放所有未完成流水。
func (m *Manager) Replay(ctx context.Context) (int, error) {
	return m.replayer.ReplayAll(ctx)
}

func (m *Manager) flush(ctx context.Context, e *entity.Entity) error {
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
