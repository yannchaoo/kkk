package etcd

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

func startLeaderEtcd(t *testing.T) *clientv3.Client {
	t.Helper()
	const (
		clientURL = "http://127.0.0.1:23797"
		peerURL   = "http://127.0.0.1:23798"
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
	t.Cleanup(e.Close)
	select {
	case <-e.Server.ReadyNotify():
	case <-time.After(15 * time.Second):
		t.Fatal("etcd not ready")
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{clientURL}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// TestCampaignElection 验证 etcd 选主：同一 key 只产生一个 leader；Resign 后等待者自动接任。
func TestCampaignElection(t *testing.T) {
	cli := startLeaderEtcd(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type res struct {
		l   *Leader
		err error
	}
	ch := make(chan res, 2)
	for _, v := range []string{"node-a", "node-b"} {
		v := v
		go func() {
			l, err := Campaign(ctx, cli, CampaignOptions{Key: "/election/test", Value: v, SessionTTL: 3})
			ch <- res{l: l, err: err}
		}()
	}
	var first *Leader
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("campaign: %v", r.err)
		}
		first = r.l
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting first leader")
	}
	// 只有一个 leader 当选。
	select {
	case r := <-ch:
		if r.l != nil {
			_ = r.l.Resign(ctx)
		}
		t.Fatal("two leaders elected for same key")
	case <-time.After(400 * time.Millisecond):
	}
	// etcd 中的 leader 记录与当选者一致（Leader 返回当前 leader 的 kv）。
	resp, err := first.election.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) == 0 || string(resp.Kvs[0].Value) != first.LeaderValue() {
		t.Fatalf("etcd leader record mismatch: kvs=%d", len(resp.Kvs))
	}
	// 主动退位 → 等待者接任。
	if err := first.Resign(ctx); err != nil {
		t.Fatalf("resign: %v", err)
	}
	select {
	case r := <-ch:
		if r.err != nil || r.l == nil {
			t.Fatalf("waiter takeover failed: l=%v err=%v", r.l, r.err)
		}
		if r.l.LeaderValue() == first.LeaderValue() {
			t.Fatalf("leader value did not change after resign: %s", r.l.LeaderValue())
		}
		_ = r.l.Resign(ctx)
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not take over after resign")
	}
}

// TestRunWithLeaderSingleton 验证 WAL 修复类后台任务选主后全服只有一个执行者。
func TestRunWithLeaderSingleton(t *testing.T) {
	cli := startLeaderEtcd(t)
	ctx, cancel := context.WithCancel(context.Background())

	var started atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		v := fmt.Sprintf("node-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = RunWithLeader(ctx, cli, CampaignOptions{Key: "/election/repair", Value: v, SessionTTL: 3},
				func(lctx context.Context) error {
					started.Add(1)
					<-lctx.Done()
					return lctx.Err()
				})
		}()
	}

	deadline := time.Now().Add(5 * time.Second)
	for started.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if got := started.Load(); got != 1 {
		t.Fatalf("want exactly 1 leader running fn, got %d", got)
	}

	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunWithLeader did not return after context cancel")
	}
}
