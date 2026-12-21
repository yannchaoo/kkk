package match

import (
	"testing"

	"github.com/kkk/gameserver/framework/service"
)

func snap(uid int64) []byte {
	if uid == 1 {
		return []byte(`{"uid":1,"components":{"wallet":{"gold":40}}}`)
	}
	return []byte(`{"uid":` + itoa(uid) + `,"components":{"wallet":{"gold":10}}}`)
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func TestEnqueueValidation(t *testing.T) {
	m := NewMatchModule()
	var ctx *service.Context

	// 缺快照 → 拒绝。
	if _, err := m.Enqueue(ctx, &EnqueueReq{Uid: 1, Mode: 1, TableVersion: 1}); err == nil {
		t.Fatal("missing snapshot should be rejected")
	}
	// 快照 uid 不一致 → 拒绝。
	if _, err := m.Enqueue(ctx, &EnqueueReq{Uid: 2, Mode: 1, TableVersion: 1, Snapshot: snap(1)}); err == nil {
		t.Fatal("snapshot uid mismatch should be rejected")
	}
	// 缺版本号 → 拒绝。
	if _, err := m.Enqueue(ctx, &EnqueueReq{Uid: 1, Mode: 1, Snapshot: snap(1)}); err == nil {
		t.Fatal("missing table_version should be rejected")
	}
	// 合法入队。
	resp, err := m.Enqueue(ctx, &EnqueueReq{Uid: 1, Mode: 1, Score: 100, TableVersion: 1, Snapshot: snap(1)})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if !resp.Queued || resp.TicketId == 0 {
		t.Fatalf("unexpected enqueue resp: %+v", resp)
	}
	// 重复入队返回同一 ticket。
	resp2, err := m.Enqueue(ctx, &EnqueueReq{Uid: 1, Mode: 1, Score: 120, TableVersion: 1, Snapshot: snap(1)})
	if err != nil {
		t.Fatal(err)
	}
	if resp2.TicketId != resp.TicketId {
		t.Fatalf("requeue ticket changed: %d -> %d", resp.TicketId, resp2.TicketId)
	}
}

func TestPollPairsClosestScore(t *testing.T) {
	m := NewMatchModule()
	var ctx *service.Context
	enq := func(uid int64, score, ver int32) {
		t.Helper()
		// 用独立快照函数处理任意 uid
		s := []byte(`{"uid":` + itoa(uid) + `,"components":{"wallet":{"gold":1}}}`)
		if _, err := m.Enqueue(ctx, &EnqueueReq{Uid: uid, Mode: 1, Score: score, TableVersion: ver, Snapshot: s}); err != nil {
			t.Fatalf("enqueue %d: %v", uid, err)
		}
	}
	enq(1, 100, 1)
	enq(2, 300, 1)
	enq(3, 110, 1)

	// 1 与 3 分差最小 → 应配对（而不是先到先配 1&2）。
	r1, err := m.Poll(ctx, &PollReq{Uid: 1, Mode: 1, TableVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !r1.Matched || len(r1.Players) != 2 {
		t.Fatalf("want matched pair, got %+v", r1)
	}
	if !(r1.Players[0] == 1 && r1.Players[1] == 3) {
		t.Fatalf("want pair [1 3], got %v", r1.Players)
	}
	// 2 还在队列未匹配。
	r2, err := m.Poll(ctx, &PollReq{Uid: 2, Mode: 1, TableVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if r2.Matched {
		t.Fatalf("uid 2 should stay unmatched, got %+v", r2)
	}
	// 新来 4(290) 与 2(300) 配对，同房间号一致。
	enq(4, 290, 1)
	r2b, err := m.Poll(ctx, &PollReq{Uid: 2, Mode: 1, TableVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !r2b.Matched || r2b.RoomId == r1.RoomId || len(r2b.Players) != 2 {
		t.Fatalf("unexpected second match: %+v", r2b)
	}
	// 结果消费后不再重复返回。
	rAgain, _ := m.Poll(ctx, &PollReq{Uid: 2, Mode: 1, TableVersion: 1})
	if rAgain.Matched {
		t.Fatal("matched result should be consumed once")
	}
}

func TestPollTableVersionIsolation(t *testing.T) {
	m := NewMatchModule()
	var ctx *service.Context
	enq := func(uid int64, ver int32) {
		s := []byte(`{"uid":` + itoa(uid) + `,"components":{"wallet":{"gold":1}}}`)
		if _, err := m.Enqueue(ctx, &EnqueueReq{Uid: uid, Mode: 2, Score: 1, TableVersion: ver, Snapshot: s}); err != nil {
			t.Fatal(err)
		}
	}
	enq(1, 1)
	enq(2, 2)
	resp, err := m.Poll(ctx, &PollReq{Uid: 1, Mode: 2, TableVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Matched {
		t.Fatal("different table versions must not be matched together")
	}
}
