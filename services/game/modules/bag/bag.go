package bag

import "github.com/kkk/gameserver/framework/service"

// BagModule 背包模块实现，实现 BagAPI。
type BagModule struct {
	// 内存态道具表：itemID -> count。
	items map[int64]int64
}

// NewBagModule 创建背包模块。
func NewBagModule() *BagModule {
	return &BagModule{items: map[int64]int64{1: 100, 2: 50}}
}

// QueryItem 查询道具数量。
func (m *BagModule) QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error) {
	return &QueryItemResp{ItemId: req.ItemId, Count: m.items[req.ItemId]}, nil
}

// DropItem 删除道具。
func (m *BagModule) DropItem(ctx *service.Context, req *DropItemReq) (*DropItemResp, error) {
	cur := m.items[req.ItemId]
	if cur < req.Count {
		cur = 0
	} else {
		cur -= req.Count
	}
	m.items[req.ItemId] = cur
	return &DropItemResp{ItemId: req.ItemId, Remain: cur}, nil
}
