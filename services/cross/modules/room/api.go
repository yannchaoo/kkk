// Package room 跨服房间模块（DTO 由 proto 生成）。
package room

import (
	roompb "github.com/kkk/gameserver/gen/room"
	"github.com/kkk/gameserver/framework/service"
)

// DTO 由 proto 生成（gen/room）。
type (
	EnterRoomReq  = roompb.EnterRoomReq
	EnterRoomResp = roompb.EnterRoomResp
	SettleReq     = roompb.SettleReq
	SettleResp    = roompb.SettleResp
)

// RoomAPI 跨服房间导出接口。
type RoomAPI interface {
	// EnterRoom 进入房间。
	EnterRoom(ctx *service.Context, req *EnterRoomReq) (*EnterRoomResp, error)
	// Settle 结算，返回奖励额度。
	Settle(ctx *service.Context, req *SettleReq) (*SettleResp, error)
}
