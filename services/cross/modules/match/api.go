// Package match 跨服匹配模块：入队（带本服只读快照准入校验）与配对（同模式同策划版本，按分数就近配对）。
package match

import (
	matchpb "github.com/kkk/gameserver/gen/match"
	"github.com/kkk/gameserver/framework/service"
)

// DTO 由 proto 生成（gen/match）。
type (
	EnqueueReq  = matchpb.EnqueueReq
	EnqueueResp = matchpb.EnqueueResp
	PollReq     = matchpb.PollReq
	PollResp    = matchpb.PollResp
)

// MatchAPI 跨服匹配导出接口。
type MatchAPI interface {
	// Enqueue 加入匹配队列（校验 uid/版本号/快照）。
	Enqueue(ctx *service.Context, req *EnqueueReq) (*EnqueueResp, error)
	// Poll 查询匹配结果（可能触发配对）。
	Poll(ctx *service.Context, req *PollReq) (*PollResp, error)
}
