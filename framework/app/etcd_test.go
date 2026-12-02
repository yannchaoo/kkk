package app_test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	etcdisc "github.com/kkk/gameserver/components/etcd"
	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/service"
)

const (
	appTestClientURL = "http://127.0.0.1:23793"
	appTestPeerURL   = "http://127.0.0.1:23794"
)

func startEtcd(t *testing.T) *embed.Etcd {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cu, _ := url.Parse(appTestClientURL)
	pu, _ := url.Parse(appTestPeerURL)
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
	return e
}

// TestRunWithEtcdDiscovery 验证：配置含 etcd 组件时，app 自动用 etcd 发现并把服务注册到 etcd。
func TestRunWithEtcdDiscovery(t *testing.T) {
	e := startEtcd(t)
	defer e.Close()

	dir := t.TempDir()
	p := filepath.Join(dir, "node.yaml")
	yaml := fmt.Sprintf(`process: {name: t, id: 100, grpc_addr: 127.0.0.1:0}
components: [etcd]
etcd: {endpoints: [%s], dial_timeout: 3s}
worlds:
  - id: 1
    services: [{id: 200, name: echo}]
`, appTestClientURL)
	if err := os.WriteFile(p, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}

	a, err := app.Run(app.Options{
		ConfigPath: p,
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

	// app 应自动使用 etcd discovery。
	if _, ok := a.Discovery().(*etcdisc.Discovery); !ok {
		t.Fatalf("want *etcd.Discovery, got %T", a.Discovery())
	}
	if _, ok := a.Discovery().Get(200); !ok {
		t.Fatal("service 200 not in discovery")
	}

	// 直接查 etcd 确认已写入 /serviceids/200。
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{appTestClientURL}})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, key := range []string{"/serviceids/200", "/worlds/1/services/200"} {
		resp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Kvs) == 0 {
			t.Fatalf("key %s not persisted in etcd", key)
		}
	}
}
