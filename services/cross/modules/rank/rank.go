package rank

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/cross/store"
)

func reqCtx() context.Context { return context.Background() }

// RankModule 跨服排行模块实现：默认内存存储，生产可 SetStore(store.NewRedisRank(redisClient))。
type RankModule struct {
	mu    sync.RWMutex
	store store.RankStore
}

// NewRankModule 创建排行模块（内存存储）。
func NewRankModule() *RankModule {
	return &RankModule{store: store.NewMemoryRank()}
}

// SetStore 替换排行存储（如 Redis ZSET 实现，用于跨进程共享/持久化）。
func (m *RankModule) SetStore(s store.RankStore) {
	if s == nil {
		return
	}
	m.mu.Lock()
	m.store = s
	m.mu.Unlock()
}

func (m *RankModule) getStore() store.RankStore {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.store
}

func rankKey(season int32) string { return fmt.Sprintf("cross:rank:%d", season) }

// ReportScore 上报分数并返回当前排名。
func (m *RankModule) ReportScore(_ *service.Context, req *ReportScoreReq) (*ReportScoreResp, error) {
	if req.Season < 0 || req.Uid <= 0 {
		return nil, errors.New("rank: invalid season or uid")
	}
	s := m.getStore()
	key := rankKey(req.Season)
	if err := s.Add(reqCtx(), key, req.Uid, req.Score); err != nil {
		return nil, err
	}
	rank, score, err := s.Get(reqCtx(), key, req.Uid)
	if err != nil {
		return nil, err
	}
	return &ReportScoreResp{Rank: rank, Score: score}, nil
}

// QueryRank 查询个人排名与 TopN。
func (m *RankModule) QueryRank(_ *service.Context, req *QueryRankReq) (*QueryRankResp, error) {
	if req.Season < 0 {
		return nil, errors.New("rank: invalid season")
	}
	n := int(req.TopN)
	if n <= 0 {
		n = 10
	}
	if n > 100 {
		n = 100
	}
	s := m.getStore()
	key := rankKey(req.Season)
	entries, err := s.Top(reqCtx(), key, n)
	if err != nil {
		return nil, err
	}
	resp := &QueryRankResp{Top: make([]*RankItem, 0, len(entries))}
	for _, e := range entries {
		resp.Top = append(resp.Top, &RankItem{Uid: e.UID, Score: e.Score})
	}
	if req.Uid > 0 {
		rank, score, err := s.Get(reqCtx(), key, req.Uid)
		if err != nil {
			return nil, err
		}
		resp.Rank, resp.Score = rank, score
	}
	return resp, nil
}
