// Command server 是一个 all-in-one 最小可运行示例，用于验证框架骨架跑通：
// Actor 服务模型、进程内路由直投、跨服务异步 Call 回调、频道广播。
//
// 多进程部署时，每个进程配置不同的 node.yaml（spec §10），本示例以单进程
// 演示框架核心链路。
package main

import (
	"os"
	"time"

	"github.com/kkk/gameserver/framework/broadcast"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// 消息号（M1 手写常量，M2 由 rpcgen + msgid.lock 自动分配）。
const (
	routeEcho    int32 = 1 // scene：回显，验证 Call/Reply
	routeNotify  int32 = 2 // game：接收通知/广播
	routeTrigger int32 = 3 // game：在 handler 内发起跨服务调用
)

// service_id（数字，全局唯一，spec §5.5）。
const (
	idGame  uint64 = 1000002
	idScene uint64 = 1000003
)

func main() {
	disc := discovery.NewMemory()
	trans := transport.NewGRPC()
	r := router.New(idGame, "127.0.0.1:19001", disc, trans)
	mgr := rpc.NewManager(r)
	bc := broadcast.New(r)

	// ---- scene 服务：回显 ----
	scene := service.NewService("scene", idScene)
	scene.RegisterHandler(routeEcho, func(ctx *service.Context) {
		log.Info.Printf("[scene] received echo %q from %d", string(ctx.Env().Payload), ctx.Env().SrcID)
		ctx.Reply(ctx.Env().Payload, envelope.CodeOK)
	})
	if err := r.Register(scene, 1); err != nil {
		fatal(err)
	}

	// ---- game 服务：通知接收 + 在 handler 内发起调用 ----
	game := service.NewService("game", idGame)
	game.RegisterHandler(routeNotify, func(ctx *service.Context) {
		log.Info.Printf("[game] received notify %q (src=%d)", string(ctx.Env().Payload), ctx.Env().SrcID)
	})
	game.RegisterHandler(routeTrigger, func(ctx *service.Context) {
		log.Info.Printf("[game] trigger: calling scene echo from handler")
		_ = ctx.Invoke().Call(idScene, routeEcho, 0, []byte("from-handler"), 2*time.Second,
			func(payload []byte, code int32) {
				log.Info.Printf("[game] handler got reply: code=%d payload=%q", code, string(payload))
			})
	})
	if err := r.Register(game, 1); err != nil {
		fatal(err)
	}

	// game 订阅 chat 频道。
	bc.Subscribe("chat", idGame)

	// 启动 transport 监听（单进程直投不走此通道，此处演示完整启动流程）。
	if err := r.Start(); err != nil {
		fatal(err)
	}

	// 演示 1：从外部（非 handler 协程）发起跨服务 Call。
	done := make(chan struct{})
	err := mgr.ForService(idGame).Call(idScene, routeEcho, 0, []byte("hello-world"), 2*time.Second,
		func(payload []byte, code int32) {
			log.Info.Printf("[main] got reply: code=%d payload=%q", code, string(payload))
			close(done)
		})
	if err != nil {
		fatal(err)
	}
	<-done

	// 演示 2：handler 内发起跨服务调用（经 ctx.Invoke）。
	_ = mgr.Send(idGame, routeTrigger, 0, nil)

	// 演示 3：频道广播 fanout 到订阅者 game。
	bc.Publish("chat", routeNotify, 0, []byte("broadcast-msg"), idGame)

	// 等待异步处理完成。
	time.Sleep(300 * time.Millisecond)

	// 优雅关闭。
	game.Stop()
	scene.Stop()
	_ = trans.Close()
	log.Info.Printf("demo finished")
}

func fatal(err error) {
	log.Error.Printf("%v", err)
	os.Exit(1)
}
