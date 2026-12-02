package player

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/kkk/gameserver/framework/entity"
	"github.com/kkk/gameserver/framework/store"
	"github.com/kkk/gameserver/framework/wal"
)

func newTestManager() (*Manager, *wal.Memory) {
	w := wal.NewMemory()
	return NewManager(store.NewMemory(), w), w
}

func TestAddGoldAndReload(t *testing.T) {
	ctx := context.Background()
	mgr, _ := newTestManager()
	if err := mgr.AddGold(ctx, 1, 100, "op1"); err != nil {
		t.Fatal(err)
	}
	if g, _ := mgr.Gold(ctx, 1); g != 100 {
		t.Fatalf("want 100, got %d", g)
	}
	// 卸载后重新加载（验证落库）。
	if err := mgr.Unload(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if g, _ := mgr.Gold(ctx, 1); g != 100 {
		t.Fatalf("after reload want 100, got %d", g)
	}
}

// TestWALIdempotentReplay 模拟崩溃点 B（执行并落库但未标 applied），
// 重放时同一 opID 不得重复加金币。
func TestWALIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	mgr, w := newTestManager()
	const uid = uint64(2)

	// 写流水 + 执行落库，但不标 applied（模拟崩溃）。
	if err := w.Begin(ctx, wal.Op{OpID: "opX", UID: uid, Type: "add_gold", Params: mustJSON(100)}); err != nil {
		t.Fatal(err)
	}
	e, err := mgr.Load(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	wt, _ := e.Get("wallet")
	wt.(*walletComp).ApplyAddGold("opX", 100)
	if err := mgr.Flush(ctx, e); err != nil {
		t.Fatal(err)
	}
	if g, _ := mgr.Gold(ctx, uid); g != 100 {
		t.Fatalf("before replay want 100, got %d", g)
	}

	// 对账重放：opX 已生效，应跳过。
	n, err := mgr.Replay(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want 1 replayed, got %d", n)
	}
	if g, _ := mgr.Gold(ctx, uid); g != 100 {
		t.Fatalf("after idempotent replay want 100 (not 200), got %d", g)
	}
}

// TestReplayNotYetApplied 模拟崩溃点 A（只写流水未执行），重放应补上。
func TestReplayNotYetApplied(t *testing.T) {
	ctx := context.Background()
	mgr, w := newTestManager()
	const uid = uint64(3)

	if err := w.Begin(ctx, wal.Op{OpID: "opY", UID: uid, Type: "add_gold", Params: mustJSON(50)}); err != nil {
		t.Fatal(err)
	}
	n, err := mgr.Replay(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("want 1 replayed, got %d", n)
	}
	if g, _ := mgr.Gold(ctx, uid); g != 50 {
		t.Fatalf("want 50, got %d", g)
	}
}

func TestComponentFactory(t *testing.T) {
	c, ok := entity.NewComponent("wallet")
	if !ok {
		t.Fatal("wallet factory not registered")
	}
	if c.Name() != "wallet" {
		t.Fatalf("unexpected name %q", c.Name())
	}
}

// TestConcurrentLoad 验证同一 uid 并发 Load 只返回同一实体实例（singleflight）。
func TestConcurrentLoad(t *testing.T) {
	mgr, _ := newTestManager()
	const n = 16
	var wg sync.WaitGroup
	es := make([]*entity.Entity, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			e, err := mgr.Load(context.Background(), 1)
			if err != nil {
				t.Errorf("load: %v", err)
				return
			}
			es[i] = e
		}(i)
	}
	wg.Wait()
	for i := 1; i < n; i++ {
		if es[i] != es[0] {
			t.Fatal("concurrent Load returned different entity instances")
		}
	}
}

// TestGetLoaded 验证未加载时 GetLoaded 返回 ErrNotLoaded。
func TestGetLoaded(t *testing.T) {
	mgr, _ := newTestManager()
	if _, err := mgr.GetLoaded(999); err != ErrNotLoaded {
		t.Fatalf("want ErrNotLoaded, got %v", err)
	}
	if _, err := mgr.Load(context.Background(), 999); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.GetLoaded(999); err != nil {
		t.Fatalf("after load got %v", err)
	}
}

func mustJSON(v interface{}) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
