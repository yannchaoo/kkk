// Command gate-demo 演示 M3 接入层全链路（配置驱动，读 etc/node.yaml）：
// 客户端连接 gate → 登录 → 业务请求 → 断线 → 重连补发 → 顶号。
package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/gate"
	"github.com/kkk/gameserver/services/game/gen"
	"github.com/kkk/gameserver/services/game/modules/bag"
	"github.com/kkk/gameserver/services/game/modules/user"
)

var secret = []byte("demo-secret")

func main() {
	// 配置驱动装配：服务列表、service_id、mailbox_size、session_ttl、监听地址全部来自 node.yaml。
	a, err := app.Run(app.Options{
		ConfigPath: "etc/node.yaml",
		Discovery:  discovery.NewMemory(), // demo 用内存发现（不连真实 etcd）
		SkipInfra:  true,                  // demo 不连真实 mongo/redis/etcd
		Spawn: map[string]app.Spawn{
			"game": spawnGame,
			"gate": spawnGate,
		},
	})
	if err != nil {
		log.Error.Printf("%v", err)
		return
	}

	g := a.Extra("gate").(*gate.Gate)
	if err := g.Start(); err != nil {
		log.Error.Printf("gate start: %v", err)
		a.Stop()
		return
	}
	time.Sleep(100 * time.Millisecond)

	gateCfg, _, _ := a.Cfg.FindService("gate")
	addr := strings.Replace(gateCfg.Listen["tcp"], "0.0.0.0", "127.0.0.1", 1)

	runDemo(addr)

	// 优雅关闭：先停接入层（排空会话），再停 app（注销发现 + 停服务 + 关传输 + 停组件）。
	_ = g.Stop()
	a.Stop()
	log.Info.Printf("gate-demo finished")
}

// spawnGame 根据配置创建 game 服务。
func spawnGame(cfg *config.ServiceConfig, _ *config.WorldConfig, _ *app.App) (*service.Service, any, error) {
	svc := service.NewService(cfg.Name, cfg.ID,
		service.WithMailboxSize(mailboxSize(cfg.MailboxSize)),
		service.WithShards(cfg.Shards))
	if err := gen.RegisterGame(svc, bag.NewBagModule(), user.NewUserModule(cfg.ID, secret)); err != nil {
		return nil, nil, err
	}
	return svc, nil, nil
}

// spawnGate 根据配置创建 gate 服务；返回 *gate.Gate 供外部 Start/Stop。
func spawnGate(cfg *config.ServiceConfig, _ *config.WorldConfig, a *app.App) (*service.Service, any, error) {
	gameCfg, _, ok := a.Cfg.FindService("game")
	if !ok {
		return nil, nil, fmt.Errorf("app: game service not configured")
	}
	g := gate.New(gate.Config{
		GateID:       cfg.ID,
		GameID:       gameCfg.ID,
		Listen:       cfg.Listen, // 三协议：tcp/ws/kcp
		Shards:       cfg.Shards,
		SessionTTL:   parseDuration(cfg.SessionTTL, 120*time.Second),
		ReplayBuffer: cfg.ReplayBuffer,
		CallTimeout:  3 * time.Second,
	})
	return g.Service(), g, nil
}

func runDemo(addr string) {
	// 1. 登录
	c := newClient(addr)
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
	c2 := newClient(addr)
	defer c2.close()
	loginResp2 := c2.login("alice", "pw", loginResp.Uid, loginResp.Token, lastSeq)
	log.Info.Printf("[demo] reconnect ok: uid=%d reconnect=%v", loginResp2.Uid, loginResp2.Reconnect)

	// 5. 顶号：另一连接用同账号登录，c2 应被踢。
	c3 := newClient(addr)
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

func mailboxSize(n int) int {
	if n <= 0 {
		return service.DefaultMailboxSize
	}
	return n
}

func parseDuration(s string, def time.Duration) time.Duration {
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}
