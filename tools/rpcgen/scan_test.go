package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestScanModule(t *testing.T) {
	dir := t.TempDir()
	bagDir := filepath.Join(dir, "bag")
	if err := os.MkdirAll(bagDir, 0o755); err != nil {
		t.Fatal(err)
	}
	api := `package bag

import "github.com/kkk/gameserver/framework/service"

type QueryItemReq struct{ ItemID int64 }
type QueryItemResp struct{ ItemID int64; Count int64 }

type BagAPI interface {
	QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
	DropItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
}
`
	if err := os.WriteFile(filepath.Join(bagDir, "api.go"), []byte(api), 0o644); err != nil {
		t.Fatal(err)
	}

	mod, err := scanModule(bagDir, "example.com/x/bag")
	if err != nil {
		t.Fatalf("scanModule: %v", err)
	}
	if mod == nil {
		t.Fatal("nil module")
	}
	if mod.Name != "bag" || mod.PkgName != "bag" {
		t.Fatalf("unexpected module meta: %+v", mod)
	}
	if len(mod.Ifaces) != 1 || mod.Ifaces[0] != "BagAPI" {
		t.Fatalf("unexpected ifaces: %v", mod.Ifaces)
	}
	if len(mod.Methods) != 2 {
		t.Fatalf("want 2 methods, got %d", len(mod.Methods))
	}
	m := mod.Methods[0]
	if m.Name != "QueryItem" || m.ReqType != "QueryItemReq" || m.RespType != "QueryItemResp" {
		t.Fatalf("unexpected method: %+v", m)
	}
}

func TestScanModuleNoAPI(t *testing.T) {
	dir := t.TempDir()
	// 无 api.go 的目录应返回 nil（非模块）。
	mod, err := scanModule(dir, "example.com/x/foo")
	if err != nil {
		t.Fatalf("scanModule: %v", err)
	}
	if mod != nil {
		t.Fatalf("want nil for dir without api.go, got %+v", mod)
	}
}
