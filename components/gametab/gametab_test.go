package gametab

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTable(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name+".json"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLoadAndGet(t *testing.T) {
	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1,"name":"sword"}]`)

	g := New(dir, nil)
	if err := g.OnInit(nil); err != nil {
		t.Fatalf("oninit: %v", err)
	}
	if _, ok := g.Get("items"); !ok {
		t.Fatal("items table not loaded")
	}

	type Item struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	}
	items, err := Get[[]Item](g, "items")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(items) != 1 || items[0].Name != "sword" {
		t.Fatalf("unexpected items: %+v", items)
	}
}

func TestReloadFailKeepsOld(t *testing.T) {
	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1}]`)

	g := New(dir, nil)
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	// 写入非法 JSON，Reload 应失败并保留旧表。
	writeTable(t, dir, "items", `not-json`)
	if err := g.Reload(); err == nil {
		t.Fatal("want reload error on invalid JSON")
	}
	if _, ok := g.Get("items"); !ok {
		t.Fatal("old table lost after failed reload")
	}
}

func TestValidateHookRejects(t *testing.T) {
	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1}]`)

	g := New(dir, func(s Snapshot) error {
		if string(s["items"]) != `[{"id":1}]` {
			return errValidate
		}
		return nil
	})
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	writeTable(t, dir, "items", `[{"id":2}]`)
	if err := g.Reload(); err == nil {
		t.Fatal("want validate error")
	}
	if string(mustGet(t, g, "items")) != `[{"id":1}]` {
		t.Fatal("old table not preserved after rejected reload")
	}
}

func TestHotReload(t *testing.T) {
	dir := t.TempDir()
	writeTable(t, dir, "items", `[{"id":1}]`)

	g := New(dir, nil)
	if err := g.OnInit(nil); err != nil {
		t.Fatal(err)
	}
	if err := g.OnStart(nil); err != nil {
		t.Fatal(err)
	}
	defer g.OnStop(nil)

	writeTable(t, dir, "items", `[{"id":2}]`)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if string(mustGet(t, g, "items")) == `[{"id":2}]` {
			return // 热更成功
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("hot reload did not pick up change")
}

var errValidate = &validateErr{}

type validateErr struct{}

func (*validateErr) Error() string { return "validate failed" }

func mustGet(t *testing.T, g *Gametab, name string) []byte {
	t.Helper()
	data, ok := g.Get(name)
	if !ok {
		t.Fatalf("table %s not found", name)
	}
	return data
}
