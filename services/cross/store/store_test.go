package store

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newMiniRedisClient(t *testing.T) redis.Cmdable {
	t.Helper()
	mr := miniredis.RunT(t)
	cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func TestRankStore(t *testing.T) {
	ctx := context.Background()
	stores := map[string]RankStore{
		"memory": NewMemoryRank(),
		"redis":  NewRedisRank(newMiniRedisClient(t)),
	}
	for name, s := range stores {
		t.Run(name, func(t *testing.T) {
			if err := s.Add(ctx, "k", 1, 100); err != nil {
				t.Fatal(err)
			}
			if err := s.Add(ctx, "k", 2, 300); err != nil {
				t.Fatal(err)
			}
			if err := s.Add(ctx, "k", 3, 200); err != nil {
				t.Fatal(err)
			}
			top, err := s.Top(ctx, "k", 2)
			if err != nil {
				t.Fatal(err)
			}
			if len(top) != 2 || top[0].UID != 2 || top[0].Score != 300 || top[1].UID != 3 || top[1].Score != 200 {
				t.Fatalf("unexpected top: %+v", top)
			}
			rank, score, err := s.Get(ctx, "k", 3)
			if err != nil {
				t.Fatal(err)
			}
			if rank != 2 || score != 200 {
				t.Fatalf("get uid 3 want rank 2 score 200, got %d %d", rank, score)
			}
			// 未上榜。
			rank, score, err = s.Get(ctx, "k", 99)
			if err != nil || rank != 0 || score != 0 {
				t.Fatalf("not ranked want 0,0,nil got %d %d %v", rank, score, err)
			}
			// 覆盖最新分并重排。
			if err := s.Add(ctx, "k", 1, 400); err != nil {
				t.Fatal(err)
			}
			rank, score, err = s.Get(ctx, "k", 1)
			if err != nil || rank != 1 || score != 400 {
				t.Fatalf("after update want rank 1 score 400, got %d %d %v", rank, score, err)
			}
		})
	}
}

func TestRoomStore(t *testing.T) {
	ctx := context.Background()
	stores := map[string]RoomStore{
		"memory": NewMemoryRoomStore(),
		"redis":  NewRedisRoomStore(newMiniRedisClient(t)),
	}
	for name, s := range stores {
		t.Run(name, func(t *testing.T) {
			st := &RoomState{ID: 7, Players: []int64{1, 2}}
			if err := s.Save(ctx, st); err != nil {
				t.Fatal(err)
			}
			got, found, err := s.Load(ctx, 7)
			if err != nil || !found {
				t.Fatalf("load: found=%v err=%v", found, err)
			}
			if got.ID != 7 || len(got.Players) != 2 || got.Players[0] != 1 || got.Players[1] != 2 {
				t.Fatalf("unexpected room state: %+v", got)
			}
			if _, found, err := s.Load(ctx, 99); err != nil || found {
				t.Fatalf("missing room should not be found: found=%v err=%v", found, err)
			}
			if err := s.Delete(ctx, 7); err != nil {
				t.Fatal(err)
			}
			if _, found, err := s.Load(ctx, 7); err != nil || found {
				t.Fatalf("deleted room should not be found: found=%v err=%v", found, err)
			}
		})
	}
}
