package broadcast_test

import (
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/broadcast"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// TestCrossProcessBroadcast 验证跨进程频道广播：进程 A 发布，进程 B 订阅者收到。
func TestCrossProcessBroadcast(t *testing.T) {
	disc := discovery.NewMemory()

	// 进程 A
	transA := transport.NewGRPC()
	routerA := router.New(1, "127.0.0.1:19301", disc, transA)
	_ = rpc.NewManager(routerA)
	svcA := service.NewService("a", 1)
	if err := routerA.Register(svcA, 1); err != nil {
		t.Fatal(err)
	}
	if err := routerA.Start(); err != nil {
		t.Fatal(err)
	}
	bcA := broadcast.New(routerA)

	// 进程 B
	transB := transport.NewGRPC()
	routerB := router.New(2, "127.0.0.1:19302", disc, transB)
	_ = rpc.NewManager(routerB)
	svcB := service.NewService("b", 2)
	got := make(chan string, 1)
	svcB.RegisterHandler(1, func(c *service.Context) { got <- string(c.Env().Payload) })
	if err := routerB.Register(svcB, 1); err != nil {
		t.Fatal(err)
	}
	bcB := broadcast.New(routerB)
	bcB.Subscribe("ch", 2)
	if err := routerB.Start(); err != nil {
		t.Fatal(err)
	}

	time.Sleep(150 * time.Millisecond)

	bcA.Publish("ch", 1, 0, []byte("hi"), 1)

	select {
	case v := <-got:
		if v != "hi" {
			t.Fatalf("want hi, got %q", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cross-process broadcast not delivered")
	}

	svcA.Stop()
	svcB.Stop()
	_ = transA.Close()
	_ = transB.Close()
}

// TestLocalFanout 验证本进程 fanout（不依赖跨进程）。
func TestLocalFanout(t *testing.T) {
	r := router.New(1, "", discovery.NewMemory(), transport.NewGRPC())
	_ = rpc.NewManager(r)
	svc := service.NewService("a", 1)
	got := make(chan string, 1)
	svc.RegisterHandler(1, func(c *service.Context) { got <- string(c.Env().Payload) })
	if err := r.Register(svc, 1); err != nil {
		t.Fatal(err)
	}
	bc := broadcast.New(r)
	bc.Subscribe("ch", 1)

	bc.Publish("ch", 1, 0, []byte("local"), 1)

	select {
	case v := <-got:
		if v != "local" {
			t.Fatalf("want local, got %q", v)
		}
	case <-time.After(time.Second):
		t.Fatal("local fanout not delivered")
	}
	svc.Stop()
}
