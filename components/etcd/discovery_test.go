package etcd

import (
	"context"
	"net/url"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kkk/gameserver/framework/discovery"
)

const (
	testClientURL = "http://127.0.0.1:23791"
	testPeerURL   = "http://127.0.0.1:23792"
)

// startEmbedded 启动单节点嵌入式 etcd（真实服务）。
func startEmbedded(t *testing.T) (*embed.Etcd, *clientv3.Client) {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cu, _ := url.Parse(testClientURL)
	pu, _ := url.Parse(testPeerURL)
	cfg.ListenClientUrls = []url.URL{*cu}
	cfg.AdvertiseClientUrls = []url.URL{*cu}
	cfg.ListenPeerUrls = []url.URL{*pu}
	cfg.AdvertisePeerUrls = []url.URL{*pu}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("start etcd: %v", err)
	}
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(15 * time.Second):
		e.Close()
		t.Fatal("etcd not ready")
	}

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{testClientURL}})
	if err != nil {
		e.Close()
		t.Fatalf("client: %v", err)
	}
	return e, cli
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// TestDiscoveryEtcd 验证真实 etcd 上的注册/查询/撞号 fail-fast/注销。
func TestDiscoveryEtcd(t *testing.T) {
	e, cli := startEmbedded(t)
	defer e.Close()
	defer cli.Close()

	d, err := NewDiscovery(cli)
	if err != nil {
		t.Fatalf("new discovery: %v", err)
	}
	defer d.Close()

	info := discovery.Info{ID: 1001, Name: "game", Addr: "127.0.0.1:9001", World: 1, State: discovery.StateOnline}
	if err := d.Register(info); err != nil {
		t.Fatalf("register: %v", err)
	}

	got, ok := d.Get(1001)
	if !ok || got.Addr != "127.0.0.1:9001" || got.World != 1 {
		t.Fatalf("get after register: %+v ok=%v", got, ok)
	}

	// 验证 /worlds/ 双写：两个前缀都必须存在。
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, key := range []string{"/serviceids/1001", "/worlds/1/services/1001"} {
		resp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if len(resp.Kvs) == 0 {
			t.Fatalf("key %s not written (dual-write failed)", key)
		}
	}

	// 撞号 fail-fast（事务占位）。
	if err := d.Register(info); err == nil {
		t.Fatal("want duplicate service_id error")
	}

	// 按 world 查询。
	if ws := d.ListWorld(1); len(ws) != 1 {
		t.Fatalf("ListWorld(1) want 1, got %d", len(ws))
	}

	// 注销后本地表移除。
	if err := d.Deregister(1001); err != nil {
		t.Fatalf("deregister: %v", err)
	}
	waitFor(t, func() bool { _, ok := d.Get(1001); return !ok })

	// 验证 /worlds/ 也删除（双删）。
	for _, key := range []string{"/serviceids/1001", "/worlds/1/services/1001"} {
		resp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if len(resp.Kvs) != 0 {
			t.Fatalf("key %s not deleted after deregister", key)
		}
	}
}

// TestWatchWorlds 验证 etcd 跨 world 监听：/worlds/ 前缀的增删事件（按 worlds 过滤）。
func TestWatchWorlds(t *testing.T) {
	e, cli := startEmbedded(t)
	defer e.Close()
	defer cli.Close()
	ctx := context.Background()

	d, err := NewDiscovery(cli)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	events := make(chan discovery.WorldEvent, 16)
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	if err := d.WatchWorlds(wctx, []int64{2}, func(ev discovery.WorldEvent) {
		events <- ev
	}); err != nil {
		t.Fatal(err)
	}

	// world 1 不在监听范围（被过滤）。
	if err := d.Register(discovery.Info{ID: 3001, Name: "game", Addr: "a", World: 1}); err != nil {
		t.Fatal(err)
	}
	// world 2 匹配。
	if err := d.Register(discovery.Info{ID: 3002, Name: "room", Addr: "b", World: 2}); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-events:
		if ev.World != 2 || !ev.Added || ev.Info.ID != 3002 {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting world add event")
	}

	if err := d.Deregister(3002); err != nil {
		t.Fatal(err)
	}
	select {
	case ev := <-events:
		if ev.World != 2 || ev.Added || ev.Info.ID != 3002 {
			t.Fatalf("unexpected delete event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting world delete event")
	}
}
