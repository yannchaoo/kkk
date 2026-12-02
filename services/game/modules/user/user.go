package user

import (
	"errors"
	"hash/fnv"
	"sync"
	"time"

	"github.com/kkk/gameserver/framework/protocol"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/token"
)

// onlinePlayer 在线玩家信息（game 为唯一在线点仲裁，spec §8.6）。
type onlinePlayer struct {
	uid    int64
	gateID uint64
	token  string
}

// UserModule 玩家模块实现。
type UserModule struct {
	mu       sync.Mutex
	online   map[int64]*onlinePlayer
	secret   []byte
	gameID   uint64
	tokenTTL time.Duration
}

// NewUserModule 创建玩家模块。gameID 为本 game 服务实例 ID，secret 用于 token 签发。
func NewUserModule(gameID uint64, secret []byte) *UserModule {
	return &UserModule{
		online:   make(map[int64]*onlinePlayer),
		secret:   secret,
		gameID:   gameID,
		tokenTTL: 24 * time.Hour,
	}
}

// Login 登录或重连。
func (m *UserModule) Login(ctx *service.Context, req *LoginReq) (*LoginResp, error) {
	uid := resolveUID(req.Account, req.Password, req.Uid)
	if uid == 0 {
		return nil, errors.New("invalid account")
	}
	gateID := ctx.Env().SrcID

	m.mu.Lock()
	old, exists := m.online[uid]
	m.mu.Unlock()

	// 区分重连与顶号：重连携带有效 token（绑定同一 uid+gate），不踢旧会话；
	// 顶号（无 token 或 token 无效）则通知旧 gate Kick（spec §8.6）。
	isReconnect := exists && req.Token != "" && token.Verify(m.secret, req.Token, uid, old.gateID)
	if exists && !isReconnect {
		ctx.Invoke().Send(old.gateID, protocol.RouteInternalKick, uid, nil)
	}

	tok := token.Sign(m.secret, uid, gateID, m.tokenTTL)

	m.mu.Lock()
	m.online[uid] = &onlinePlayer{uid: uid, gateID: gateID, token: tok}
	m.mu.Unlock()

	return &LoginResp{
		Uid:       uid,
		Token:     tok,
		GameId:    m.gameID,
		Reconnect: isReconnect,
	}, nil
}

// Logout 登出。
func (m *UserModule) Logout(ctx *service.Context, req *LogoutReq) (*LogoutResp, error) {
	m.mu.Lock()
	delete(m.online, req.Uid)
	m.mu.Unlock()
	return &LogoutResp{}, nil
}

// resolveUID 简化凭证校验：账号确定性映射为 uid（M3 不做真实密码校验）。
func resolveUID(account, password string, uid int64) int64 {
	if uid != 0 {
		return uid
	}
	if account == "" {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(account))
	return int64(h.Sum64() & 0x7fffffffffffffff)
}
