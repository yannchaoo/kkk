package config

import (
	"os"
	"path/filepath"
	"testing"
)

const sampleYAML = `
process:
  name: n1
  grpc_addr: 0.0.0.0:9001
worlds:
  - id: 1
    watch_worlds: [9001]
    services:
      - id: 1000001
        name: gate
        session_ttl: 120s
      - id: 1000002
        name: game
        mailbox_size: 8096
`

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "node.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadOK(t *testing.T) {
	c, err := Load(writeTemp(t, sampleYAML))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(c.Worlds) != 1 || len(c.Worlds[0].Services) != 2 {
		t.Fatalf("unexpected worlds: %+v", c.Worlds)
	}
	s, w, ok := c.FindService("game")
	if !ok || s.ID != 1000002 || w.ID != 1 {
		t.Fatalf("find game failed: %+v %+v", s, w)
	}
	if s.MailboxSize != 8096 {
		t.Fatalf("mailbox_size want 8096, got %d", s.MailboxSize)
	}
}

func TestDuplicateServiceID(t *testing.T) {
	y := `
process: {grpc_addr: 0.0.0.0:1}
worlds:
  - id: 1
    services:
      - {id: 1, name: a}
      - {id: 1, name: b}
`
	if _, err := Load(writeTemp(t, y)); err == nil {
		t.Fatal("want duplicate service_id error")
	}
}

func TestMissingGRPCAddr(t *testing.T) {
	if _, err := Load(writeTemp(t, "process: {name: n}\n")); err == nil {
		t.Fatal("want missing grpc_addr error")
	}
}

func TestZeroWorldID(t *testing.T) {
	y := `
process: {grpc_addr: x}
worlds:
  - id: 0
    services: [{id: 1, name: a}]
`
	if _, err := Load(writeTemp(t, y)); err == nil {
		t.Fatal("want zero world id error")
	}
}

func TestRequiresComponent(t *testing.T) {
	ok := `
process: {grpc_addr: x}
components: [mongo]
worlds:
  - id: 1
    services:
      - {id: 1, name: game, requires: [mongo]}
`
	if _, err := Load(writeTemp(t, ok)); err != nil {
		t.Fatalf("want ok with mongo loaded, got %v", err)
	}

	missing := `
process: {grpc_addr: x}
components: []
worlds:
  - id: 1
    services:
      - {id: 1, name: game, requires: [mongo]}
`
	if _, err := Load(writeTemp(t, missing)); err == nil {
		t.Fatal("want missing component error")
	}

	unknown := `
process: {grpc_addr: x}
components: [bogus]
`
	if _, err := Load(writeTemp(t, unknown)); err == nil {
		t.Fatal("want unknown component error")
	}

	builtin := `
process: {grpc_addr: x}
components: [config, broadcast, metrics, timer, log]
worlds:
  - id: 1
    services:
      - {id: 1, name: a, requires: [config, broadcast, metrics]}
`
	if _, err := Load(writeTemp(t, builtin)); err != nil {
		t.Fatalf("builtin components should be allowed: %v", err)
	}
}
