package room

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/cross/store"
)

// TestRoomStatePersistence 验证房间成员状态持久化到 Redis 后，新模块实例（重启/另一进程）可恢复。
func TestRoomStatePersistence(t *testing.T) {
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer cli.Close()

	st := store.NewRedisRoomStore(cli)
	m1 := NewRoomModule()
	m1.SetStore(st)
	var ctx *service.Context
	if _, err := m1.EnterRoom(ctx, &EnterRoomReq{Uid: 1}); err != nil {
		t.Fatal(err)
	}

	// 新模块实例（模拟进程重启/另一进程），共享同一 Redis。
	m2 := NewRoomModule()
	m2.SetStore(st)
	if _, err := m2.EnterRoom(ctx, &EnterRoomReq{Uid: 2}); err != nil {
		t.Fatal(err)
	}

	got, found, err := st.Load(context.Background(), 1)
	if err != nil || !found {
		t.Fatalf("load room: found=%v err=%v", found, err)
	}
	if len(got.Players) != 2 || got.Players[0] != 1 || got.Players[1] != 2 {
		t.Fatalf("persisted players want [1 2], got %v", got.Players)
	}
}
