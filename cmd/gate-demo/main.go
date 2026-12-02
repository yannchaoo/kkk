// Command gate-demo 演示 M3 接入层全链路（all-in-one 单进程）：
// 客户端连接 gate → 登录 → 业务请求 → 断线 → 重连补发 → 顶号。
package main

import (
	"time"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
	"github.com/kkk/gameserver/services/gate"
	"github.com/kkk/gameserver/services/game/gen"
	"github.com/kkk/gameserver/services/game/modules/bag"
	"github.com/kkk/gameserver/services/game/modules/user"
)

const (
	gateID uint64 = 1000001
	gameID uint64 = 1000002

	gateAddr = "127.0.0.1:7001"
	grpcAddr = "127.0.0.1:19001"
)

func main() {
	secret := []byte("demo-secret")

	disc := discovery.NewMemory()
	trans := transport.NewGRPC()
	r := router.New(gameID, grpcAddr, disc, trans)
	_ = rpc.NewManager(r)

	// game 服务：注册 bag + user 模块（rpcgen 生成的注册胶水）。
	gameSvc := service.NewService("game", gameID)
	gen.RegisterGame(gameSvc, bag.NewBagModule(), user.NewUserModule(gameID, secret))
	if err := r.Register(gameSvc, 1); err != nil {
		fatal(err)
	}

	// gate 接入服务。
	g := gate.New(gate.Config{
		GateID:      gateID,
		GameID:      gameID,
		Addr:        gateAddr,
		SessionTTL:  120 * time.Second,
		CallTimeout: 3 * time.Second,
	})
	if err := r.Register(g.Service(), 1); err != nil {
		fatal(err)
	}

	if err := r.Start(); err != nil {
		fatal(err)
	}
	if err := g.Start(); err != nil {
		fatal(err)
	}
	time.Sleep(100 * time.Millisecond)

	runDemo()

	// 优雅关闭：先停接入层（排空会话），再停 router（注销发现 + 停服务 + 关传输）。
	_ = g.Stop()
	r.Stop()
	log.Info.Printf("gate-demo finished")
}

func runDemo() {
	// 1. 登录
	c := newClient(gateAddr)
	defer c.close()
	loginResp := c.login("alice", "pw", 0, "", 0)
	log.Info.Printf("[demo] login ok: uid=%d", loginResp.Uid)

	// 2. 业务请求（bag.QueryItem）
	q := c.queryItem(1)
	log.Info.Printf("[demo] query item 1: count=%d", q.Count)

	// 3. 断线
	lastSeq := c.lastRecvSeq
	c.close()
	log.Info.Printf("[demo] client disconnected (lastRecvSeq=%d)", lastSeq)
	time.Sleep(150 * time.Millisecond)

	// 4. 重连（带 uid + token + lastRecvSeq）
	c2 := newClient(gateAddr)
	defer c2.close()
	loginResp2 := c2.login("alice", "pw", loginResp.Uid, loginResp.Token, lastSeq)
	log.Info.Printf("[demo] reconnect ok: uid=%d reconnect=%v", loginResp2.Uid, loginResp2.Reconnect)

	// 5. 顶号：另一连接用同账号登录，c2 应被踢。
	c3 := newClient(gateAddr)
	defer c3.close()
	loginResp3 := c3.login("alice", "pw", 0, "", 0)
	log.Info.Printf("[demo] new login from other conn: uid=%d", loginResp3.Uid)
	time.Sleep(200 * time.Millisecond)
	if c2.isClosed() {
		log.Info.Printf("[demo] old session kicked by new login: OK")
	} else {
		log.Warn.Printf("[demo] old session NOT kicked: unexpected")
	}
}

func fatal(err error) {
	log.Error.Printf("%v", err)
}
