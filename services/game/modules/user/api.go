// Package user 玩家模块：登录鉴权与顶号仲裁（DTO 由 proto 生成）。
package user

import (
	"github.com/kkk/gameserver/framework/service"
	userpb "github.com/kkk/gameserver/gen/user"
)

// DTO 由 proto 生成（gen/user）。
type (
	LoginReq   = userpb.LoginReq
	LoginResp  = userpb.LoginResp
	LogoutReq  = userpb.LogoutReq
	LogoutResp = userpb.LogoutResp
)

// UserAPI 玩家模块导出接口。
type UserAPI interface {
	// Login 登录或重连。
	Login(ctx *service.Context, req *LoginReq) (*LoginResp, error)
	// Logout 登出。
	Logout(ctx *service.Context, req *LogoutReq) (*LogoutResp, error)
}
