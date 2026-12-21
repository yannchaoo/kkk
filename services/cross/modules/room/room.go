package room

import (
	"context"
	"sort"
	"sync"

	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/cross/store"
)

// RoomModule 跨服房间模块实现（单房间简化；房间状态经 RoomStore 持久化，默认内存，可换 Redis）。
type RoomModule struct {
	mu     sync.Mutex
	rooms  map[int64]*roomState
	nextID int64
	store  store.RoomStore
}

type roomState struct {
	id      int64
	players map[int64]struct{}
}

// NewRoomModule 创建房间模块（默认内存房间状态存储）。
func NewRoomModule() *RoomModule {
	return &RoomModule{
		rooms:  make(map[int64]*roomState),
		nextID: 1,
		store:  store.NewMemoryRoomStore(),
	}
}

// SetStore 替换房间状态存储（如 Redis 实现，支持进程重启/多进程恢复成员列表）。
func (m *RoomModule) SetStore(s store.RoomStore) {
	if s == nil {
		return
	}
	m.mu.Lock()
	m.store = s
	m.mu.Unlock()
}

// EnterRoom 进入房间；房间状态变化后写入 Store（持久化）。
func (m *RoomModule) EnterRoom(_ *service.Context, req *EnterRoomReq) (*EnterRoomResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	const roomID = int64(1)
	r, ok := m.rooms[roomID]
	if !ok {
		r = &roomState{id: roomID, players: make(map[int64]struct{})}
		// 从存储恢复已有房间状态（进程重启/跨进程场景）。
		if m.store != nil {
			if st, found, err := m.store.Load(context.Background(), roomID); err == nil && found {
				for _, uid := range st.Players {
					r.players[uid] = struct{}{}
				}
			}
		}
		m.rooms[roomID] = r
	}
	r.players[req.Uid] = struct{}{}
	if m.store != nil {
		st := &store.RoomState{ID: roomID, Players: make([]int64, 0, len(r.players))}
		for uid := range r.players {
			st.Players = append(st.Players, uid)
		}
		sort.Slice(st.Players, func(i, j int) bool { return st.Players[i] < st.Players[j] })
		if err := m.store.Save(context.Background(), st); err != nil {
			return nil, err
		}
	}
	return &EnterRoomResp{RoomId: roomID, Ok: true}, nil
}

// Settle 结算：分数折算奖励（真正的发奖由本服 game 以唯一写点落到 WAL）。
func (m *RoomModule) Settle(_ *service.Context, req *SettleReq) (*SettleResp, error) {
	return &SettleResp{Reward: req.Score * 10}, nil
}
