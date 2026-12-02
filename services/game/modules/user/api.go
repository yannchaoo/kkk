// Package user 玩家模块：登录鉴权与顶号仲裁（spec §8.2、§8.6）。
package user

import "github.com/kkk/gameserver/framework/service"

// LoginReq 登录/重连请求。
type LoginReq struct {
	Account     string
	Password    string
	UID         int64  // 重连时携带
	Token       string // 重连时携带
	LastRecvSeq int64  // 重连时携带，用于下行补发
}

// LoginResp 登录响应。
type LoginResp struct {
	UID       int64
	Token     string
	GameID    uint64
	Reconnect bool
}

// LogoutReq 登出请求。
type LogoutReq struct {
	UID int64
}

// LogoutResp 登出响应。
type LogoutResp struct{}

// UserAPI 玩家模块导出接口。
type UserAPI interface {
	// Login 登录或重连。
	Login(ctx *service.Context, req *LoginReq) (*LoginResp, error)
	// Logout 登出。
	Logout(ctx *service.Context, req *LogoutReq) (*LogoutResp, error)
}
