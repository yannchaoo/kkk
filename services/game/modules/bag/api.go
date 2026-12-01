// Package bag 背包模块（示例，用于验证 rpcgen 代码生成）。
package bag

import "github.com/kkk/gameserver/framework/service"

// QueryItemReq 查询道具请求。
type QueryItemReq struct {
	ItemID int64
}

// QueryItemResp 查询道具响应。
type QueryItemResp struct {
	ItemID int64
	Count  int64
}

// DropItemReq 删除道具请求。
type DropItemReq struct {
	ItemID int64
	Count  int64
}

// DropItemResp 删除道具响应。
type DropItemResp struct {
	ItemID int64
	Remain int64
}

// BagAPI 背包模块导出接口。
// rpcgen 扫描本文件，将接口方法生成可远程调用产物。
type BagAPI interface {
	// QueryItem 查询道具数量。
	QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
	// DropItem 删除道具。
	DropItem(ctx *service.Context, req *DropItemReq) (*DropItemResp, error)
}
