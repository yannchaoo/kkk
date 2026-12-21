package group

import (
	"testing"

	"github.com/kkk/gameserver/framework/service"
)

func TestGroupLifecycle(t *testing.T) {
	m := NewGroupModule()
	var ctx *service.Context

	cr, err := m.CreateGroup(ctx, &CreateGroupReq{OwnerUid: 1, Name: "raid", Capacity: 2, Season: 3})
	if err != nil || !cr.Ok || cr.GroupId == 0 {
		t.Fatalf("create: %+v err=%v", cr, err)
	}
	if j, _ := m.JoinGroup(ctx, &JoinGroupReq{GroupId: cr.GroupId, Uid: 2}); !j.Ok || j.Size != 2 {
		t.Fatalf("join uid2: %+v", j)
	}
	// 满员拒绝。
	if j, _ := m.JoinGroup(ctx, &JoinGroupReq{GroupId: cr.GroupId, Uid: 3}); j.Ok || j.Size != 2 {
		t.Fatalf("join uid3 should fail when full: %+v", j)
	}
	// 重复加入幂等。
	if j, _ := m.JoinGroup(ctx, &JoinGroupReq{GroupId: cr.GroupId, Uid: 2}); !j.Ok || j.Size != 2 {
		t.Fatalf("duplicate join: %+v", j)
	}
	g, err := m.GetGroup(ctx, &GetGroupReq{GroupId: cr.GroupId})
	if err != nil || !g.Found || g.Name != "raid" || g.OwnerUid != 1 || g.Capacity != 2 || g.Season != 3 || len(g.Members) != 2 {
		t.Fatalf("get group: %+v err=%v", g, err)
	}

	// 队长离开 → 队长转移给剩下成员。
	l, _ := m.LeaveGroup(ctx, &LeaveGroupReq{GroupId: cr.GroupId, Uid: 1})
	if !l.Ok || l.Size != 1 {
		t.Fatalf("leave owner: %+v", l)
	}
	g, _ = m.GetGroup(ctx, &GetGroupReq{GroupId: cr.GroupId})
	if g.OwnerUid != 2 || len(g.Members) != 1 || g.Members[0] != 2 {
		t.Fatalf("after owner leave: %+v", g)
	}

	// 最后一人离开 → 编组解散。
	l, _ = m.LeaveGroup(ctx, &LeaveGroupReq{GroupId: cr.GroupId, Uid: 2})
	if !l.Ok || l.Size != 0 {
		t.Fatalf("leave last: %+v", l)
	}
	g, _ = m.GetGroup(ctx, &GetGroupReq{GroupId: cr.GroupId})
	if g.Found {
		t.Fatal("empty group should be disbanded")
	}
}
