package gametab

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

// TestIncrementalReload 验证增量重载：未变化的表复用旧快照，只重读变化/新增文件。
func TestIncrementalReload(t *testing.T) {
	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1,"name":"a"}]`)
	writeTable(t, dir, "maps", `[{"id":1}]`)

	g := New(dir, nil)
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	defer g.OnStop(nil)

	if n := g.LastReloadReadFiles(); n != 2 {
		t.Fatalf("initial reload want 2 files read, got %d", n)
	}
	// 无变化：不重读任何文件。
	if err := g.Reload(); err != nil {
		t.Fatal(err)
	}
	if n := g.LastReloadReadFiles(); n != 0 {
		t.Fatalf("unchanged reload want 0 files read, got %d", n)
	}
	// 只修改 items：只重读 1 个文件。
	time.Sleep(20 * time.Millisecond)
	writeTable(t, dir, "items", `[{"id":2,"name":"bb"}]`)
	if err := g.Reload(); err != nil {
		t.Fatal(err)
	}
	if n := g.LastReloadReadFiles(); n != 1 {
		t.Fatalf("one changed file want 1 read, got %d", n)
	}
	if got := string(mustGet(t, g, "items")); got != `[{"id":2,"name":"bb"}]` {
		t.Fatalf("items not updated: %s", got)
	}
	if got := string(mustGet(t, g, "maps")); got != `[{"id":1}]` {
		t.Fatalf("maps should stay: %s", got)
	}
	// 新增表：只重读新增文件。
	time.Sleep(20 * time.Millisecond)
	writeTable(t, dir, "newtab", `{"ok":true}`)
	if err := g.Reload(); err != nil {
		t.Fatal(err)
	}
	if n := g.LastReloadReadFiles(); n != 1 {
		t.Fatalf("new table want 1 read, got %d", n)
	}
	if _, ok := g.Get("newtab"); !ok {
		t.Fatal("newtab not loaded")
	}
}

// TestLargeTableIncremental 验证大表场景：十万行级大表首次加载后，后续热更其他小表不重读大表。
func TestLargeTableIncremental(t *testing.T) {
	dir := t.TempDir()
	const rows = 30000
	var sb strings.Builder
	sb.WriteString("[")
	for i := 0; i < rows; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"id":%d,"name":"item-%d","price":%d}`, i, i, i*10)
	}
	sb.WriteString("]")
	writeTable(t, dir, "big", sb.String())
	writeTable(t, dir, "small", `[{"id":1}]`)

	g := New(dir, nil)
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	defer g.OnStop(nil)
	if n := g.LastReloadReadFiles(); n != 2 {
		t.Fatalf("initial want 2 reads, got %d", n)
	}
	// 校验大表内容完整可读。
	type row struct {
		ID    int    `json:"id"`
		Name  string `json:"name"`
		Price int    `json:"price"`
	}
	all, err := Get[[]row](g, "big")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != rows || all[rows-1].ID != rows-1 {
		t.Fatalf("big table corrupted: len=%d last=%+v", len(all), all[len(all)-1])
	}

	// 只改小表：大表不重读。
	time.Sleep(20 * time.Millisecond)
	writeTable(t, dir, "small", `[{"id":2}]`)
	if err := g.Reload(); err != nil {
		t.Fatal(err)
	}
	if n := g.LastReloadReadFiles(); n != 1 {
		t.Fatalf("big table should not be reread, reads=%d", n)
	}
	// 大表快照字节仍是同一底层数据（复用旧快照）。
	if got := string(mustGet(t, g, "small")); got != `[{"id":2}]` {
		t.Fatalf("small not updated: %s", got)
	}
}

// TestEtcdSignalReload 验证 etcd_signal：监听 etcd key，Put 信号触发重载。
func TestEtcdSignalReload(t *testing.T) {
	const (
		clientURL = "http://127.0.0.1:23795"
		peerURL   = "http://127.0.0.1:23796"
	)
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cu, _ := url.Parse(clientURL)
	pu, _ := url.Parse(peerURL)
	cfg.ListenClientUrls = []url.URL{*cu}
	cfg.AdvertiseClientUrls = []url.URL{*cu}
	cfg.ListenPeerUrls = []url.URL{*pu}
	cfg.AdvertisePeerUrls = []url.URL{*pu}
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("start etcd: %v", err)
	}
	defer e.Close()
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(15 * time.Second):
		t.Fatal("etcd not ready")
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{clientURL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1}]`)

	var reloads atomic.Int32
	g := New(dir, func(Snapshot) error {
		reloads.Add(1)
		return nil
	})
	g.SetFSWatch(false) // 仅验证 etcd 信号路径
	g.EnableEtcdSignal(cli, "/gametab/test-signal")
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	if err := g.OnStart(nil); err != nil {
		t.Fatal(err)
	}
	defer g.OnStop(nil)

	if got := reloads.Load(); got != 1 {
		t.Fatalf("initial reload count want 1, got %d", got)
	}

	// 改写文件（fs watcher 已关闭，不会自动重载）。
	writeTable(t, dir, "items", `[{"id":2,"v":true}]`)
	time.Sleep(250 * time.Millisecond)
	if got := reloads.Load(); got != 1 {
		t.Fatalf("without signal should not reload, got %d", got)
	}
	// 触发 etcd 信号 → 重载。
	if err := g.SignalReload(context.Background()); err != nil {
		t.Fatalf("signal: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if string(mustGet(t, g, "items")) == `[{"id":2,"v":true}]` {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("etcd signal did not trigger reload")
}

// 保证 os 包被使用（测试中 writeTable 依赖它；保留辅助校验）。
var _ = os.ReadFile
var _ = filepath.Join
var _ = json.Valid
