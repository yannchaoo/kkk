// Command server 演示框架核心链路（配置驱动，读 etc/node.yaml）：
// Actor 服务模型、进程内路由直投、跨服务异步 Call 回调、频道广播。
package main

import (
	"time"

	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/service"
)

// 消息号（本示例手写，实际由 rpcgen + msgid.lock 分配）。
const (
	routeEcho    int32 = 1 // scene：回显
	routeNotify  int32 = 2 // game：接收通知/广播
	routeTrigger int32 = 3 // game：handler 内发起跨服务调用
)

func main() {
	a, err := app.Run(app.Options{
		ConfigPath: "etc/node.yaml",
		Discovery:  discovery.NewMemory(),
		SkipInfra:  true,
		Spawn: map[string]app.Spawn{
			"game":  spawnGame,
			"scene": spawnScene,
		},
	})
	if err != nil {
		log.Error.Printf("%v", err)
		return
	}
	defer a.Stop()

	gameCfg, _, _ := a.Cfg.FindService("game")
	sceneCfg, _, _ := a.Cfg.FindService("scene")

	// 演示 1：从外部（非 handler 协程）发起跨服务 Call。
	done := make(chan struct{})
	err = a.RPC.ForService(gameCfg.ID).Call(sceneCfg.ID, routeEcho, 0, []byte("hello-world"), 2*time.Second,
		func(payload []byte, code int32) {
			log.Info.Printf("[main] got reply: code=%d payload=%q", code, string(payload))
			close(done)
		})
	if err != nil {
		log.Error.Printf("%v", err)
		return
	}
	<-done

	// 演示 2：handler 内发起跨服务调用（经 ctx.Invoke）。
	_ = a.RPC.Send(gameCfg.ID, routeTrigger, 0, nil)

	// 演示 3：频道广播 fanout 到订阅者 game。
	a.Broadcast.Publish("chat", routeNotify, 0, []byte("broadcast-msg"), gameCfg.ID)

	time.Sleep(300 * time.Millisecond)
	log.Info.Printf("demo finished")
}

func spawnGame(cfg *config.ServiceConfig, _ *config.WorldConfig, a *app.App) (*service.Service, any, error) {
	svc := service.NewService(cfg.Name, cfg.ID, service.WithMailboxSize(mailboxSize(cfg.MailboxSize)))
	sceneCfg, _, _ := a.Cfg.FindService("scene")

	svc.RegisterHandler(routeNotify, func(ctx *service.Context) {
		log.Info.Printf("[game] received notify %q (src=%d)", string(ctx.Env().Payload), ctx.Env().SrcID)
	})
	svc.RegisterHandler(routeTrigger, func(ctx *service.Context) {
		log.Info.Printf("[game] trigger: calling scene echo from handler")
		_ = ctx.Invoke().Call(sceneCfg.ID, routeEcho, 0, []byte("from-handler"), 2*time.Second,
			func(payload []byte, code int32) {
				log.Info.Printf("[game] handler got reply: code=%d payload=%q", code, string(payload))
			})
	})
	a.Broadcast.Subscribe("chat", cfg.ID)
	return svc, nil, nil
}

func spawnScene(cfg *config.ServiceConfig, _ *config.WorldConfig, _ *app.App) (*service.Service, any, error) {
	svc := service.NewService(cfg.Name, cfg.ID, service.WithMailboxSize(mailboxSize(cfg.MailboxSize)))
	svc.RegisterHandler(routeEcho, func(ctx *service.Context) {
		log.Info.Printf("[scene] received echo %q from %d", string(ctx.Env().Payload), ctx.Env().SrcID)
		ctx.Reply(ctx.Env().Payload, envelope.CodeOK)
	})
	return svc, nil, nil
}

func mailboxSize(n int) int {
	if n <= 0 {
		return service.DefaultMailboxSize
	}
	return n
}
