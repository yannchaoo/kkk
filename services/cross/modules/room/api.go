// Package room 跨服房间模块（示例跨服玩法，spec §9）。
// 跨服 = 普通 world，其服务通过全局唯一 service_id 被本服代理调用。
package room

import "github.com/kkk/gameserver/framework/service"

// EnterRoomReq 进入跨服房间请求（携带本服玩家数据快照的只读副本）。
type EnterRoomReq struct {
	UID      int64
	Snapshot []byte
}

// EnterRoomResp 进入响应。
type EnterRoomResp struct {
	RoomID int64
	OK     bool
}

// SettleReq 结算请求。
type SettleReq struct {
	UID   int64
	Score int64
}

// SettleResp 结算响应（奖励由本服发放，跨服只算不清）。
type SettleResp struct {
	Reward int64
}

// RoomAPI 跨服房间导出接口。
type RoomAPI interface {
	// EnterRoom 进入房间。
	EnterRoom(ctx *service.Context, req *EnterRoomReq) (*EnterRoomResp, error)
	// Settle 结算，返回奖励额度。
	Settle(ctx *service.Context, req *SettleReq) (*SettleResp, error)
}
