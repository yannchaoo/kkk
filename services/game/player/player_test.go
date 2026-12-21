package player

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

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

// testBag 测试用背包组件（用于验证懒加载）。
type testBag struct {
	entity.Base
	Count int `json:"count"`
}

func (*testBag) Name() string { return "bag" }

func TestLazyLoadComponent(t *testing.T) {
	entity.RegisterFactory("bag", func() entity.Component { return &testBag{} })

	repo := store.NewMemory()
	ctx := context.Background()
	if err := repo.Save(ctx, 1, map[string][]byte{
		"wallet": mustJSON(map[string]int64{"gold": 50}),
		"bag":    mustJSON(map[string]int{"count": 7}),
	}); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(repo, wal.NewMemory())
	e, err := mgr.Load(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	// 核心组件已加载，非核心未加载。
	if _, ok := e.Get("wallet"); !ok {
		t.Fatal("wallet should be loaded at login")
	}
	if _, ok := e.Get("bag"); ok {
		t.Fatal("bag should not be loaded before access")
	}

	c, err := e.LoadComponent(ctx, "bag")
	if err != nil {
		t.Fatalf("lazy load: %v", err)
	}
	if b := c.(*testBag); b.Count != 7 {
		t.Fatalf("bag count want 7, got %d", b.Count)
	}
	// 再次获取命中缓存。
	c2, _ := e.LoadComponent(ctx, "bag")
	if c2 != c {
		t.Fatal("should return cached component")
	}
}

func TestEvictIdle(t *testing.T) {
	repo := store.NewMemory()
	mgr := NewManager(repo, wal.NewMemory())
	ctx := context.Background()

	if _, err := mgr.Load(ctx, 1); err != nil {
		t.Fatal(err)
	}
	// 未闲置：不驱逐。
	if n := mgr.EvictIdle(ctx, time.Hour); n != 0 {
		t.Fatalf("want 0 evicted, got %d", n)
	}
	if _, ok := mgr.Get(1); !ok {
		t.Fatal("should still be loaded")
	}
	// 闲置（threshold=0）→ 驱逐。
	time.Sleep(10 * time.Millisecond)
	if n := mgr.EvictIdle(ctx, 0); n != 1 {
		t.Fatalf("want 1 evicted, got %d", n)
	}
	if _, ok := mgr.Get(1); ok {
		t.Fatal("should be evicted after idle")
	}
}

// TestInCrossFreeze 验证跨服冻结态（spec §7.4）：生成快照、冻结期间禁止写/落库/驱逐，
// 解冻后恢复写入。
func TestInCrossFreeze(t *testing.T) {
	ctx := context.Background()
	mgr, _ := newTestManager()

	if err := mgr.AddGold(ctx, 1, 40, "pre1"); err != nil {
		t.Fatal(err)
	}
	snapBytes, err := mgr.EnterCross(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !mgr.InCross(1) {
		t.Fatal("player should be in_cross")
	}

	// 快照是可读的只读副本：uid + 当前已加载组件（钱包金币）。
	var snap CrossSnapshot
	if err := json.Unmarshal(snapBytes, &snap); err != nil {
		t.Fatalf("snapshot json: %v", err)
	}
	if snap.UID != 1 {
		t.Fatalf("snapshot uid want 1, got %d", snap.UID)
	}
	raw, ok := snap.Components["wallet"]
	if !ok || !strings.Contains(string(raw), `"gold":40`) {
		t.Fatalf("snapshot wallet missing gold: %s", string(raw))
	}

	// 冻结期间：写操作、落库、卸载、驱逐全部被拒绝。
	if err := mgr.AddGold(ctx, 1, 10, "frozen1"); err != ErrInCross {
		t.Fatalf("AddGold while frozen want ErrInCross, got %v", err)
	}
	e, _ := mgr.GetLoaded(1)
	if e == nil {
		t.Fatal("frozen entity should stay loaded")
	}
	if err := mgr.Flush(ctx, e); err != ErrInCross {
		t.Fatalf("Flush while frozen want ErrInCross, got %v", err)
	}
	if err := mgr.Unload(ctx, 1); err != ErrInCross {
		t.Fatalf("Unload while frozen want ErrInCross, got %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if n := mgr.EvictIdle(ctx, 0); n != 0 {
		t.Fatalf("frozen entity should not be evicted, evicted=%d", n)
	}
	if g, _ := mgr.Gold(ctx, 1); g != 40 {
		t.Fatalf("frozen gold should stay 40, got %d", g)
	}

	// 解冻后可正常发奖落库。
	mgr.ExitCross(1)
	if mgr.InCross(1) {
		t.Fatal("player should not be in_cross after ExitCross")
	}
	if err := mgr.AddGold(ctx, 1, 10, "after1"); err != nil {
		t.Fatalf("AddGold after exit: %v", err)
	}
	if g, _ := mgr.Gold(ctx, 1); g != 50 {
		t.Fatalf("gold want 50, got %d", g)
	}
}
