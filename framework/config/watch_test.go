package config

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

const validYAML = `process:
  name: node1
  id: 1
  grpc_addr: 127.0.0.1:9001
worlds:
  - id: 1
    services: []
`

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestWatchReloadsOnChange(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.yaml")
	writeFile(t, path, validYAML)

	ch := make(chan *NodeConfig, 4)
	stop, err := Watch(path, func(c *NodeConfig) { ch <- c })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	writeFile(t, path, `process:
  name: node2
  id: 2
  grpc_addr: 127.0.0.1:9002
worlds:
  - id: 7
    services: []
`)

	select {
	case cfg := <-ch:
		if cfg.Process.Name != "node2" {
			t.Fatalf("want node2, got %s", cfg.Process.Name)
		}
		if len(cfg.Worlds) != 1 || cfg.Worlds[0].ID != 7 {
			t.Fatalf("unexpected worlds: %+v", cfg.Worlds)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting config reload")
	}
}

func TestWatchKeepsOldOnBadYAML(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node.yaml")
	writeFile(t, path, validYAML)

	var calls int32
	stop, err := Watch(path, func(_ *NodeConfig) { atomic.AddInt32(&calls, 1) })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	// 非法 yaml：不回调（保留旧配置）。
	writeFile(t, path, "process: [unclosed")
	time.Sleep(350 * time.Millisecond)
	if atomic.LoadInt32(&calls) != 0 {
		t.Fatalf("bad yaml should not trigger onChange, calls=%d", calls)
	}

	// 再写合法 yaml：恢复回调。
	writeFile(t, path, validYAML)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && atomic.LoadInt32(&calls) == 0 {
		time.Sleep(50 * time.Millisecond)
	}
	if atomic.LoadInt32(&calls) == 0 {
		t.Fatal("valid yaml after bad should trigger onChange")
	}
}
