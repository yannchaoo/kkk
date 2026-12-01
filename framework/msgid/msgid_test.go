package msgid

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAllocateIdempotent(t *testing.T) {
	r := New()
	a := r.Allocate("game.bag.QueryItem")
	b := r.Allocate("game.bag.QueryItem")
	if a != b {
		t.Fatalf("same name should return same id: %d vs %d", a, b)
	}
	c := r.Allocate("game.bag.DropItem")
	if c == a {
		t.Fatalf("different names should get different ids")
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	r := New()
	r.Allocate("game.bag.QueryItem")
	r.Allocate("game.bag.DropItem")
	r.Allocate("scene.war.CastSkill")

	dir := t.TempDir()
	path := filepath.Join(dir, "msgid.lock")
	if err := r.Save(path); err != nil {
		t.Fatalf("save: %v", err)
	}

	got, err := Load(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	for name := range map[string]bool{
		"game.bag.QueryItem": true, "game.bag.DropItem": true, "scene.war.CastSkill": true,
	} {
		if _, ok := got.Lookup(name); !ok {
			t.Fatalf("name %q lost after round-trip", name)
		}
	}

	// 重新分配相同名字应复用旧号。
	orig, _ := r.Lookup("game.bag.QueryItem")
	re := got.Allocate("game.bag.QueryItem")
	if re != orig {
		t.Fatalf("id not preserved: %d", re)
	}
}

func TestLoadNonexistent(t *testing.T) {
	r, err := Load(filepath.Join(t.TempDir(), "nope.lock"))
	if err != nil {
		t.Fatalf("load nonexistent: %v", err)
	}
	if r.Len() != 0 {
		t.Fatalf("want empty registry")
	}
}

func TestLoadDuplicateID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "msgid.lock")
	if err := os.WriteFile(path, []byte("1 a.b.C\n1 x.y.Z\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("want duplicate-id error")
	}
}
