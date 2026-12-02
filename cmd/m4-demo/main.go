// Command m4-demo 演示 M4 业务层能力：
// 玩家实体加载 → 逐组件落库 → WAL 一致性操作 → 崩溃后对账重放（幂等）。
package main

import (
	"context"
	"encoding/json"

	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/store"
	"github.com/kkk/gameserver/framework/wal"
	"github.com/kkk/gameserver/services/game/player"
)

func main() {
	ctx := context.Background()
	repo := store.NewMemory()
	w := wal.NewMemory()
	mgr := player.NewManager(repo, w)

	const uid = uint64(1001)

	// 1. 正常加金币（WAL 全流程：写流水→改内存并落库→标 applied）。
	if err := mgr.AddGold(ctx, uid, 100, "op-1"); err != nil {
		fatal(err)
	}
	gold, _ := mgr.Gold(ctx, uid)
	log.Info.Printf("[demo] after op-1: gold=%d", gold) // 100

	// 2. 模拟崩溃点 A：只写了流水，业务未执行（进程在此崩溃）。
	if err := w.Begin(ctx, wal.Op{OpID: "op-2", UID: uid, Type: "add_gold", Params: mustJSON(200)}); err != nil {
		fatal(err)
	}
	log.Info.Printf("[demo] simulated crash: op-2 written but not applied")

	// 3. 重启后对账修复：重放未完成流水。
	n, err := mgr.Replay(ctx)
	if err != nil {
		fatal(err)
	}
	gold, _ = mgr.Gold(ctx, uid)
	log.Info.Printf("[demo] reconcile: replayed %d ops, gold=%d", n, gold) // 1 op, 300

	// 4. 再次对账：已无未完成流水（验证幂等，不重复加）。
	n2, err := mgr.Replay(ctx)
	if err != nil {
		fatal(err)
	}
	gold, _ = mgr.Gold(ctx, uid)
	log.Info.Printf("[demo] reconcile again: replayed %d ops, gold=%d", n2, gold) // 0 op, 300

	log.Info.Printf("m4-demo finished")
}

func mustJSON(v interface{}) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func fatal(err error) {
	log.Error.Printf("%v", err)
	panic(err)
}
