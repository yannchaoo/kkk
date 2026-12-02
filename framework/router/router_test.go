package router_test

import (
	"testing"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// TestStopDeregistersAndStops 验证优雅停机：注销发现 + 停止服务。
func TestStopDeregistersAndStops(t *testing.T) {
	disc := discovery.NewMemory()
	r := router.New(1, "", disc, transport.NewGRPC())
	_ = rpc.NewManager(r)

	svc := service.NewService("a", 1)
	if err := r.Register(svc, 1); err != nil {
		t.Fatalf("register: %v", err)
	}
	if _, ok := disc.Get(1); !ok {
		t.Fatal("service not registered in discovery")
	}

	r.Stop()

	if _, ok := disc.Get(1); ok {
		t.Fatal("service not deregistered after Stop")
	}
}

// TestStopIdempotent 验证多次 Stop 不 panic。
func TestStopIdempotent(t *testing.T) {
	r := router.New(1, "", discovery.NewMemory(), transport.NewGRPC())
	_ = rpc.NewManager(r)
	r.Stop()
	r.Stop()
}
