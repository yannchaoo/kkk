package room

import (
	"sync"

	"github.com/kkk/gameserver/framework/service"
)

// RoomModule 跨服房间模块实现（M5 简化：单房间）。
type RoomModule struct {
	mu     sync.Mutex
	rooms  map[int64]*roomState
	nextID int64
}

type roomState struct {
	id      int64
	players map[int64]struct{}
}

// NewRoomModule 创建房间模块。
func NewRoomModule() *RoomModule {
	return &RoomModule{rooms: make(map[int64]*roomState), nextID: 1}
}

// EnterRoom 进入房间。
func (m *RoomModule) EnterRoom(ctx *service.Context, req *EnterRoomReq) (*EnterRoomResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	const roomID = int64(1)
	r, ok := m.rooms[roomID]
	if !ok {
		r = &roomState{id: roomID, players: make(map[int64]struct{})}
		m.rooms[roomID] = r
	}
	r.players[req.UID] = struct{}{}
	return &EnterRoomResp{RoomID: roomID, OK: true}, nil
}

// Settle 结算：分数折算奖励（真正的发奖由本服 game 以唯一写点落到 WAL）。
func (m *RoomModule) Settle(ctx *service.Context, req *SettleReq) (*SettleResp, error) {
	return &SettleResp{Reward: req.Score * 10}, nil
}
