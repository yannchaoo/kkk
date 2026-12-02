// Package bag 背包模块（DTO 由 proto 生成，api.go 用类型别名引入）。
package bag

import (
	"github.com/kkk/gameserver/framework/service"
	bagpb "github.com/kkk/gameserver/gen/bag"
)

// DTO 由 proto 生成（gen/bag），此处以类型别名引入，保持接口签名稳定。
type (
	QueryItemReq  = bagpb.QueryItemReq
	QueryItemResp = bagpb.QueryItemResp
	DropItemReq   = bagpb.DropItemReq
	DropItemResp  = bagpb.DropItemResp
)

// BagAPI 背包模块导出接口。
type BagAPI interface {
	// QueryItem 查询道具数量。
	QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
	// DropItem 删除道具。
	DropItem(ctx *service.Context, req *DropItemReq) (*DropItemResp, error)
}
