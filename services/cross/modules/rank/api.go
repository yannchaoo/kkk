// Package rank 跨服排行模块：按赛季上报分数与查询排行（存储抽象见 services/cross/store）。
package rank

import (
	rankpb "github.com/kkk/gameserver/gen/rank"
	"github.com/kkk/gameserver/framework/service"
)

// DTO 由 proto 生成（gen/rank）。
type (
	ReportScoreReq  = rankpb.ReportScoreReq
	ReportScoreResp = rankpb.ReportScoreResp
	RankItem        = rankpb.RankItem
	QueryRankReq    = rankpb.QueryRankReq
	QueryRankResp   = rankpb.QueryRankResp
)

// RankAPI 跨服排行导出接口。
type RankAPI interface {
	// ReportScore 上报分数（覆盖为最新分），返回当前排名（1 起）。
	ReportScore(ctx *service.Context, req *ReportScoreReq) (*ReportScoreResp, error)
	// QueryRank 查询个人排名与 TopN 榜单。
	QueryRank(ctx *service.Context, req *QueryRankReq) (*QueryRankResp, error)
}
