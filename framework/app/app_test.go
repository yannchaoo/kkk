package app_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/service"
)

const testYAML = `
process:
  name: t
  id: 100
  grpc_addr: 127.0.0.1:0
components: []
worlds:
  - id: 7
    services:
      - id: 200
        name: echo
        mailbox_size: 16
      - id: 201
        name: nofactory
`

func TestRunSpawnsAndStops(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "node.yaml")
	if err := os.WriteFile(p, []byte(testYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	disc := discovery.NewMemory()
	var gotID, gotMailbox uint64
	var mailbox int

	a, err := app.Run(app.Options{
		ConfigPath: p,
		Discovery:  disc,
		SkipInfra:  true,
		Spawn: map[string]app.Spawn{
			"echo": func(cfg *config.ServiceConfig, _ *config.WorldConfig, _ *app.App) (*service.Service, any, error) {
				gotID = cfg.ID
				mailbox = cfg.MailboxSize
				return service.NewService(cfg.Name, cfg.ID, service.WithMailboxSize(cfg.MailboxSize)), nil, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	_ = gotMailbox

	if gotID != 200 {
		t.Fatalf("spawn got id %d, want 200", gotID)
	}
	if mailbox != 16 {
		t.Fatalf("spawn got mailbox %d, want 16", mailbox)
	}
	if _, ok := disc.Get(200); !ok {
		t.Fatal("service 200 not registered")
	}
	// 没有 factory 的服务应被跳过（不注册）。
	if _, ok := disc.Get(201); ok {
		t.Fatal("service 201 should be skipped")
	}

	a.Stop()
	if _, ok := disc.Get(200); ok {
		t.Fatal("service 200 not deregistered after stop")
	}
}
