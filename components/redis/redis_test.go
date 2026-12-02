package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// TestRedisIntegration 用 miniredis 起真实 Redis 协议服务，验证组件连接/读写/锁。
func TestRedisIntegration(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	defer mr.Close()

	r := New(mr.Addr(), "", 0)
	if err := r.OnStart(nil); err != nil {
		t.Fatalf("onstart: %v", err)
	}
	defer r.OnStop(nil)

	ctx := context.Background()
	if err := r.Client().Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}
	v, err := r.Client().Get(ctx, "k").Result()
	if err != nil || v != "v" {
		t.Fatalf("get: %q %v", v, err)
	}

	// 分布式锁：第一次成功，第二次失败。
	ok, err := r.Lock(ctx, "lock:1", time.Second)
	if err != nil || !ok {
		t.Fatalf("first lock: %v %v", ok, err)
	}
	ok2, err := r.Lock(ctx, "lock:1", time.Second)
	if err != nil {
		t.Fatalf("second lock err: %v", err)
	}
	if ok2 {
		t.Fatal("second lock should fail")
	}
	if err := r.Unlock(ctx, "lock:1"); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	ok3, err := r.Lock(ctx, "lock:1", time.Second)
	if err != nil || !ok3 {
		t.Fatalf("lock after unlock: %v %v", ok3, err)
	}
}
