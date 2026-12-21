// Package group 跨服编组模块（组队/跨服编组数据）。
//
// 编组数据随跨服 world 进程生命周期（赛季 = 新开跨服 world 新进程），
// 与 spec §9 / §14.7 的"赛季制 = 新 world"一致；跨服 world 持久化存储可后续替换为 Redis/Mongo。
package group

import (
	grouppb "github.com/kkk/gameserver/gen/group"
	"github.com/kkk/gameserver/framework/service"
)

// DTO 由 proto 生成（gen/group）。
type (
	CreateGroupReq  = grouppb.CreateGroupReq
	CreateGroupResp = grouppb.CreateGroupResp
	JoinGroupReq    = grouppb.JoinGroupReq
	JoinGroupResp   = grouppb.JoinGroupResp
	LeaveGroupReq   = grouppb.LeaveGroupReq
	LeaveGroupResp  = grouppb.LeaveGroupResp
	GetGroupReq     = grouppb.GetGroupReq
	GetGroupResp    = grouppb.GetGroupResp
)

// GroupAPI 跨服编组导出接口。
type GroupAPI interface {
	// CreateGroup 创建编组（创建者自动成为成员）。
	CreateGroup(ctx *service.Context, req *CreateGroupReq) (*CreateGroupResp, error)
	// JoinGroup 加入编组（已满/不存在拒绝）。
	JoinGroup(ctx *service.Context, req *JoinGroupReq) (*JoinGroupResp, error)
	// LeaveGroup 离开编组（空组自动解散）。
	LeaveGroup(ctx *service.Context, req *LeaveGroupReq) (*LeaveGroupResp, error)
	// GetGroup 查询编组信息。
	GetGroup(ctx *service.Context, req *GetGroupReq) (*GetGroupResp, error)
}
