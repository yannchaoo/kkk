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

// TestCenterMode 验证广播中心模式（spec §5.6）：
// 成员发布只发给 center，由 center 统一转发给其余成员（每进程恰好一次，不回送来源）。
func TestCenterMode(t *testing.T) {
	disc := discovery.NewMemory()
	const (
		centerAddr = "127.0.0.1:19411"
		memberAAddr = "127.0.0.1:19412"
		memberBAddr = "127.0.0.1:19413"
	)

	type node struct {
		r   *router.Router
		tr  transport.Transport
		svc *service.Service
		bc  *broadcast.Broadcaster
		got chan string
	}
	start := func(selfID, svcID uint64, addr, svcName string) *node {
		tr := transport.NewGRPC()
		r := router.New(selfID, addr, disc, tr)
		_ = rpc.NewManager(r)
		svc := service.NewService(svcName, svcID)
		n := &node{r: r, tr: tr, svc: svc, got: make(chan string, 16)}
		svc.RegisterHandler(1, func(c *service.Context) { n.got <- string(c.Env().Payload) })
		if err := r.Register(svc, 1); err != nil {
			t.Fatal(err)
		}
		n.bc = broadcast.New(r)
		n.bc.Subscribe("ch", svcID)
		r.SetBroadcastCenter(centerAddr)
		if err := r.Start(); err != nil {
			t.Fatal(err)
		}
		return n
	}

	center := start(100, 100, centerAddr, "center")
	a := start(101, 1, memberAAddr, "a")
	b := start(102, 2, memberBAddr, "b")
	defer func() {
		center.svc.Stop()
		a.svc.Stop()
		b.svc.Stop()
		_ = center.tr.Close()
		_ = a.tr.Close()
		_ = b.tr.Close()
	}()
	time.Sleep(150 * time.Millisecond)

	// 成员 A 发布：center 转发给 B；A 本地 fanout；每进程恰好收到一次。
	a.bc.Publish("ch", 1, 0, []byte("from-a"), 1)
	for name, ch := range map[string]chan string{"center": center.got, "a": a.got, "b": b.got} {
		select {
		case v := <-ch:
			if v != "from-a" {
				t.Fatalf("%s got %q want from-a", name, v)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not receive broadcast", name)
		}
	}
	select {
	case v := <-a.got:
		t.Fatalf("duplicate delivery at sender: %q", v)
	case v := <-b.got:
		t.Fatalf("duplicate delivery at member b: %q", v)
	case v := <-center.got:
		t.Fatalf("duplicate delivery at center: %q", v)
	case <-time.After(300 * time.Millisecond):
	}

	// 中心自身发布：直接 fanout 给所有成员，每进程恰好一次。
	center.bc.Publish("ch", 1, 0, []byte("from-center"), 100)
	for name, ch := range map[string]chan string{"center": center.got, "a": a.got, "b": b.got} {
		select {
		case v := <-ch:
			if v != "from-center" {
				t.Fatalf("%s got %q want from-center", name, v)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not receive center broadcast", name)
		}
	}
	select {
	case v := <-a.got:
		t.Fatalf("duplicate center delivery at a: %q", v)
	case v := <-b.got:
		t.Fatalf("duplicate center delivery at b: %q", v)
	case <-time.After(300 * time.Millisecond):
	}
}
