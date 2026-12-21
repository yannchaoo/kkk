package app_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/service"
)

type watchRec struct {
	worlds []int64
	ctx    context.Context
}

// recordingDiscovery 记录 WatchWorlds 调用（用于验证配置热更后重建 watch）。
type recordingDiscovery struct {
	*discovery.Memory
	mu      sync.Mutex
	watches []watchRec
	events  chan discovery.WorldEvent
}

func (d *recordingDiscovery) WatchWorlds(ctx context.Context, worlds []int64, fn func(discovery.WorldEvent)) error {
	d.mu.Lock()
	d.watches = append(d.watches, watchRec{worlds: append([]int64(nil), worlds...), ctx: ctx})
	d.mu.Unlock()
	return d.Memory.WatchWorlds(ctx, worlds, func(ev discovery.WorldEvent) {
		select {
		case d.events <- ev:
		default:
		}
		fn(ev)
	})
}

func (d *recordingDiscovery) snapshot() []watchRec {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]watchRec(nil), d.watches...)
}

// TestWatchWorldsHotReload 验证配置热加载后 watch_worlds 热生效：
// 旧 watch 被取消、按新配置重建监听，老 world 不再收到事件、新 world 能收到事件。
func TestWatchWorldsHotReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.yaml")
	writeCfg := func(watched string) {
		yaml := `process:
  name: t
  id: 100
  grpc_addr: 127.0.0.1:0
components: []
worlds:
  - id: 1
    watch_worlds: [` + watched + `]
    services:
      - id: 200
        name: echo
`
		if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeCfg("2")

	disc := &recordingDiscovery{Memory: discovery.NewMemory(), events: make(chan discovery.WorldEvent, 16)}
	a, err := app.Run(app.Options{
		ConfigPath: path,
		Discovery:  disc,
		SkipInfra:  true,
		Spawn: map[string]app.Spawn{
			"echo": func(cfg *config.ServiceConfig, _ *config.WorldConfig, _ *app.App) (*service.Service, any, error) {
				return service.NewService(cfg.Name, cfg.ID), nil, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	defer a.Stop()

	waitFor := func(desc string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("timeout waiting %s", desc)
	}

	waitFor("initial watch", func() bool { return len(disc.snapshot()) == 1 })
	first := disc.snapshot()[0]
	if len(first.worlds) != 1 || first.worlds[0] != 2 {
		t.Fatalf("initial worlds = %v, want [2]", first.worlds)
	}
	if first.ctx.Err() != nil {
		t.Fatal("initial watch ctx should be alive")
	}

	// 改配置：watch_worlds 从 [2] 改成 [3]。
	writeCfg("3")
	waitFor("rebuilt watch", func() bool { return len(disc.snapshot()) == 2 })

	recs := disc.snapshot()
	if recs[0].ctx.Err() == nil {
		t.Fatal("old watch ctx should be canceled after reload")
	}
	if len(recs[1].worlds) != 1 || recs[1].worlds[0] != 3 {
		t.Fatalf("rebuilt worlds = %v, want [3]", recs[1].worlds)
	}
	if recs[1].ctx.Err() != nil {
		t.Fatal("rebuilt watch ctx should be alive")
	}

	// 等待旧订阅从 Memory 中移除，再验证事件路由。
	time.Sleep(150 * time.Millisecond)
	drain(disc.events)

	// 新 watch 的 world 3 事件应收到。
	if err := disc.Memory.Register(discovery.Info{ID: 500, Name: "room", Addr: "x", World: 3}); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-disc.events:
		if ev.World != 3 || ev.Info.ID != 500 || !ev.Added {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("rebuilt watch did not receive world 3 event")
	}

	// 旧 watch 的 world 2 不再被监听。
	if err := disc.Memory.Register(discovery.Info{ID: 501, Name: "room", Addr: "y", World: 2}); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-disc.events:
		t.Fatalf("old world 2 should not be watched anymore, got %+v", ev)
	case <-time.After(250 * time.Millisecond):
	}
}

func drain(ch chan discovery.WorldEvent) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}
