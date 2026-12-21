package rank

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/cross/store"
)

func TestRankModule(t *testing.T) {
	run := func(t *testing.T, newStore func() store.RankStore) {
		m := NewRankModule()
		m.SetStore(newStore())
		var ctx *service.Context

		r1, err := m.ReportScore(ctx, &ReportScoreReq{Season: 1, Uid: 1, Score: 100})
		if err != nil {
			t.Fatal(err)
		}
		if r1.Rank != 1 {
			t.Fatalf("uid1 rank want 1, got %d", r1.Rank)
		}
		if _, err := m.ReportScore(ctx, &ReportScoreReq{Season: 1, Uid: 2, Score: 300}); err != nil {
			t.Fatal(err)
		}
		if _, err := m.ReportScore(ctx, &ReportScoreReq{Season: 1, Uid: 3, Score: 200}); err != nil {
			t.Fatal(err)
		}
		// 赛季隔离。
		if _, err := m.ReportScore(ctx, &ReportScoreReq{Season: 2, Uid: 9, Score: 999}); err != nil {
			t.Fatal(err)
		}

		q, err := m.QueryRank(ctx, &QueryRankReq{Season: 1, Uid: 1, TopN: 2})
		if err != nil {
			t.Fatal(err)
		}
		if q.Rank != 3 || q.Score != 100 {
			t.Fatalf("uid1 want rank 3 score 100, got %d %d", q.Rank, q.Score)
		}
		if len(q.Top) != 2 || q.Top[0].Uid != 2 || q.Top[0].Score != 300 || q.Top[1].Uid != 3 {
			t.Fatalf("unexpected top: %+v", q.Top)
		}
		q2, _ := m.QueryRank(ctx, &QueryRankReq{Season: 2, Uid: 9, TopN: 10})
		if len(q2.Top) != 1 || q2.Top[0].Score != 999 {
			t.Fatalf("season 2 isolation broken: %+v", q2.Top)
		}
	}

	t.Run("memory", func(t *testing.T) { run(t, func() store.RankStore { return store.NewMemoryRank() }) })
	t.Run("redis", func(t *testing.T) {
		run(t, func() store.RankStore {
			mr := miniredis.RunT(t)
			cli := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { _ = cli.Close() })
			return store.NewRedisRank(cli)
		})
	})
}
