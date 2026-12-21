package group

import (
	"errors"
	"sync"

	"github.com/kkk/gameserver/framework/service"
)

const defaultCapacity = 4

type groupState struct {
	id      int64
	name    string
	owner   int64
	season  int64
	cap     int
	members []int64
	set     map[int64]struct{}
}

// GroupModule 跨服编组模块实现。
type GroupModule struct {
	mu     sync.Mutex
	groups map[int64]*groupState
	nextID int64
}

// NewGroupModule 创建编组模块。
func NewGroupModule() *GroupModule {
	return &GroupModule{groups: make(map[int64]*groupState), nextID: 1}
}

// CreateGroup 创建编组。
func (m *GroupModule) CreateGroup(_ *service.Context, req *CreateGroupReq) (*CreateGroupResp, error) {
	if req.OwnerUid <= 0 {
		return nil, errors.New("group: owner_uid required")
	}
	capacity := int(req.Capacity)
	if capacity <= 0 {
		capacity = defaultCapacity
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID
	m.nextID++
	name := req.Name
	if name == "" {
		name = "group"
	}
	m.groups[id] = &groupState{
		id:      id,
		name:    name,
		owner:   req.OwnerUid,
		season:  req.Season,
		cap:     capacity,
		members: []int64{req.OwnerUid},
		set:     map[int64]struct{}{req.OwnerUid: {}},
	}
	return &CreateGroupResp{GroupId: id, Ok: true}, nil
}

// JoinGroup 加入编组。
func (m *GroupModule) JoinGroup(_ *service.Context, req *JoinGroupReq) (*JoinGroupResp, error) {
	if req.Uid <= 0 {
		return nil, errors.New("group: uid required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.groups[req.GroupId]
	if !ok {
		return &JoinGroupResp{GroupId: req.GroupId, Ok: false}, nil
	}
	if _, already := g.set[req.Uid]; already {
		return &JoinGroupResp{GroupId: g.id, Ok: true, Size: int32(len(g.members))}, nil
	}
	if len(g.members) >= g.cap {
		return &JoinGroupResp{GroupId: g.id, Ok: false, Size: int32(len(g.members))}, nil
	}
	g.set[req.Uid] = struct{}{}
	g.members = append(g.members, req.Uid)
	return &JoinGroupResp{GroupId: g.id, Ok: true, Size: int32(len(g.members))}, nil
}

// LeaveGroup 离开编组。
func (m *GroupModule) LeaveGroup(_ *service.Context, req *LeaveGroupReq) (*LeaveGroupResp, error) {
	if req.Uid <= 0 {
		return nil, errors.New("group: uid required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.groups[req.GroupId]
	if !ok {
		return &LeaveGroupResp{GroupId: req.GroupId, Ok: false}, nil
	}
	if _, in := g.set[req.Uid]; !in {
		return &LeaveGroupResp{GroupId: g.id, Ok: false, Size: int32(len(g.members))}, nil
	}
	delete(g.set, req.Uid)
	for i, uid := range g.members {
		if uid == req.Uid {
			g.members = append(g.members[:i], g.members[i+1:]...)
			break
		}
	}
	// 空组自动解散；队长离开队长转给剩下一人。
	if len(g.members) == 0 {
		delete(m.groups, req.GroupId)
		return &LeaveGroupResp{GroupId: req.GroupId, Ok: true, Size: 0}, nil
	}
	if g.owner == req.Uid {
		g.owner = g.members[0]
	}
	return &LeaveGroupResp{GroupId: g.id, Ok: true, Size: int32(len(g.members))}, nil
}

// GetGroup 查询编组。
func (m *GroupModule) GetGroup(_ *service.Context, req *GetGroupReq) (*GetGroupResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.groups[req.GroupId]
	if !ok {
		return &GetGroupResp{GroupId: req.GroupId, Found: false}, nil
	}
	return &GetGroupResp{
		GroupId:  g.id,
		Name:     g.name,
		OwnerUid: g.owner,
		Members:  append([]int64(nil), g.members...),
		Capacity: int32(g.cap),
		Season:   g.season,
		Found:    true,
	}, nil
}
