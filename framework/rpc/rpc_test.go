package rpc

import (
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// newTestEnv 构造内存 discovery + 真实 router + rpc manager，注册 scene(game) 两个服务。
func newTestEnv(t *testing.T) (*Manager, *service.Service, *service.Service) {
	t.Helper()
	disc := discovery.NewMemory()
	trans := transport.NewTCP()
	r := router.New(100, "", disc, trans)
	mgr := NewManager(r)

	scene := service.NewService("scene", 200)
	scene.RegisterHandler(1, func(ctx *service.Context) {
		ctx.Reply([]byte("pong"), envelope.CodeOK)
	})
	if err := r.Register(scene, 1); err != nil {
		t.Fatalf("register scene: %v", err)
	}

	game := service.NewService("game", 100)
	if err := r.Register(game, 1); err != nil {
		t.Fatalf("register game: %v", err)
	}
	return mgr, game, scene
}

func TestCallReply(t *testing.T) {
	mgr, game, scene := newTestEnv(t)
	defer game.Stop()
	defer scene.Stop()

	done := make(chan struct{})
	var gotCode int32
	var gotPayload []byte
	err := mgr.ForService(100).Call(200, 1, 0, []byte("ping"), 2*time.Second,
		func(payload []byte, code int32) {
			gotCode = code
			gotPayload = payload
			close(done)
		})
	if err != nil {
		t.Fatalf("call: %v", err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("call timeout")
	}
	if gotCode != envelope.CodeOK || string(gotPayload) != "pong" {
		t.Fatalf("unexpected reply: code=%d payload=%q", gotCode, gotPayload)
	}
}

func TestCallInstanceGone(t *testing.T) {
	mgr, game, scene := newTestEnv(t)
	defer game.Stop()
	defer scene.Stop()

	// 目标 service_id 999 不存在 → 投递立即失败返回 ErrInstanceGone。
	err := mgr.ForService(100).Call(999, 1, 0, nil, time.Second,
		func(_ []byte, code int32) {})
	if err != router.ErrInstanceGone {
		t.Fatalf("want ErrInstanceGone, got %v", err)
	}
}

func TestCallTimeout(t *testing.T) {
	mgr, game, scene := newTestEnv(t)
	defer game.Stop()
	defer scene.Stop()

	// route 3 的 handler 不回复，触发超时。
	scene.RegisterHandler(3, func(ctx *service.Context) { /* intentionally no reply */ })

	done := make(chan struct{})
	var gotCode int32
	err := mgr.ForService(100).Call(200, 3, 0, nil, 100*time.Millisecond,
		func(_ []byte, code int32) {
			gotCode = code
			close(done)
		})
	if err != nil {
		t.Fatalf("call: %v", err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout callback not fired")
	}
	if gotCode != envelope.CodeTimeout {
		t.Fatalf("want CodeTimeout, got %d", gotCode)
	}
}

func TestSendNoReply(t *testing.T) {
	mgr, game, scene := newTestEnv(t)
	defer game.Stop()
	defer scene.Stop()

	got := make(chan string, 1)
	scene.RegisterHandler(2, func(ctx *service.Context) {
		got <- string(ctx.Env().Payload)
	})
	if err := mgr.ForService(100).Send(200, 2, 0, []byte("fire-and-forget")); err != nil {
		t.Fatalf("send: %v", err)
	}
	select {
	case v := <-got:
		if v != "fire-and-forget" {
			t.Fatalf("unexpected payload %q", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send not delivered")
	}
}
