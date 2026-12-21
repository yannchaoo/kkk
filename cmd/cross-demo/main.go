// Command cross-demo 演示 M5 跨服与广播（单测试进程内模拟两个进程，走真实 TCP）：
//
//	进程 A（本服 world=1）：game 服务
//	进程 B（跨服 world=9001）：room 服务
//
// 验证：跨进程 Call、跨服结算回传（本服唯一写点走 WAL）、跨进程频道广播。
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/kkk/gameserver/framework/broadcast"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/store"
	"github.com/kkk/gameserver/framework/transport"
	"github.com/kkk/gameserver/framework/wal"
	crossgen "github.com/kkk/gameserver/services/cross/gen"
	groupmod "github.com/kkk/gameserver/services/cross/modules/group"
	matchmod "github.com/kkk/gameserver/services/cross/modules/match"
	rankmod "github.com/kkk/gameserver/services/cross/modules/rank"
	"github.com/kkk/gameserver/services/cross/modules/room"
	"github.com/kkk/gameserver/services/game/player"
)

const (
	gameID uint64 = 1000002
	roomID uint64 = 9001001

	gameAddr = "127.0.0.1:19201"
	roomAddr = "127.0.0.1:19202"

	worldGame  int64 = 1
	worldCross int64 = 9001

	routeChatBroadcast int32 = -100
)

func main() {
	ctx := context.Background()
	disc := discovery.NewMemory()

	// ===== 进程 A：本服 =====
	transA := transport.NewGRPC()
	routerA := router.New(gameID, gameAddr, disc, transA)
	mgrA := rpc.NewManager(routerA)
	bcA := broadcast.New(routerA)

	gameSvc := service.NewService("game", gameID)
	if err := routerA.Register(gameSvc, worldGame); err != nil {
		fatal(err)
	}
	if err := routerA.Start(); err != nil {
		fatal(err)
	}

	players := player.NewManager(store.NewMemory(), wal.NewMemory())

	// ===== 进程 B：跨服 =====
	transB := transport.NewGRPC()
	routerB := router.New(roomID, roomAddr, disc, transB)
	_ = rpc.NewManager(routerB)
	bcB := broadcast.New(routerB)

	// 服务名需与 rpcgen 生成时一致（services/cross），启动期可读名校验会检查。
	roomSvc := service.NewService("cross", roomID)
	if err := crossgen.RegisterCross(roomSvc,
		groupmod.NewGroupModule(),
		matchmod.NewMatchModule(),
		rankmod.NewRankModule(),
		room.NewRoomModule(),
	); err != nil {
		fatal(err)
	}

	chat := make(chan string, 4)
	roomSvc.RegisterHandler(routeChatBroadcast, func(c *service.Context) {
		chat <- string(c.Env().Payload)
	})
	if err := routerB.Register(roomSvc, worldCross); err != nil {
		fatal(err)
	}
	bcB.Subscribe("cross.chat", roomID)
	if err := routerB.Start(); err != nil {
		fatal(err)
	}

	time.Sleep(150 * time.Millisecond)

	// 验证 watch_worlds 式的按 world 发现。
	crossSvcs := disc.ListWorld(worldCross)
	log.Info.Printf("[demo] world %d discovered services: %d", worldCross, len(crossSvcs))

	// ===== 场景 1：跨进程 Call（本服 → 跨服 room.EnterRoom）=====
	// 本服实体进入 in_cross 冻结态并生成只读快照（spec §7.4），随调用带给跨服 room。
	snapshot, err := players.EnterCross(ctx, 1)
	if err != nil {
		fatal(err)
	}
	if !players.InCross(1) {
		fatal(fmt.Errorf("player 1 should be in_cross after EnterCross"))
	}
	log.Info.Printf("[demo] player 1 entered cross (frozen, snapshot=%d bytes)", len(snapshot))

	crossCli := crossgen.NewCrossClient(mgrA.ForService(gameID))
	done := make(chan struct{})
	crossCli.To(roomID).Room().EnterRoom(
		&room.EnterRoomReq{Uid: 1, Snapshot: snapshot},
		func(resp *room.EnterRoomResp, err error) {
			if err != nil {
				log.Error.Printf("[demo] enter room: %v", err)
				close(done)
				return
			}
			log.Info.Printf("[demo] enter room via cross-process call: roomID=%d ok=%v", resp.RoomId, resp.Ok)
			close(done)
		})
	<-done

	// ===== 场景 2：跨服结算回传，本服发奖（唯一写点走 WAL）=====
	settleCh := make(chan int64, 1)
	crossCli.To(roomID).Room().Settle(
		&room.SettleReq{Uid: 1, Score: 7},
		func(resp *room.SettleResp, err error) {
			if err != nil {
				log.Error.Printf("[demo] settle: %v", err)
				settleCh <- 0
				return
			}
			settleCh <- resp.Reward
		})
	reward := <-settleCh
	// 冻结期间本服写点被拒绝；结算回传后解冻，再由本服唯一写点发奖落库。
	if err := players.AddGold(ctx, 1, reward, "cross-reward-1"); err != player.ErrInCross {
		fatal(fmt.Errorf("AddGold while in_cross should fail with ErrInCross, got %v", err))
	}
	players.ExitCross(1)
	if err := players.AddGold(ctx, 1, reward, "cross-reward-1"); err != nil {
		fatal(err)
	}
	gold, _ := players.Gold(ctx, 1)
	log.Info.Printf("[demo] settle reward=%d granted via WAL in home world, player gold=%d", reward, gold)

	// ===== 场景 3：跨进程频道广播（本服 → 跨服）=====
	bcA.Publish("cross.chat", routeChatBroadcast, 0, []byte("hello-from-world-1"), gameID)
	select {
	case msg := <-chat:
		log.Info.Printf("[demo] cross-process broadcast delivered in world-9001: %q", msg)
	case <-time.After(2 * time.Second):
		log.Warn.Printf("[demo] cross-process broadcast NOT delivered")
	}

	// 两个"进程"各自优雅停机。
	routerA.Stop()
	routerB.Stop()
	log.Info.Printf("cross-demo finished")
}

func fatal(err error) {
	log.Error.Printf("%v", err)
	panic(err)
}
