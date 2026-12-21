package player

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/kkk/gameserver/framework/entity"
	"github.com/kkk/gameserver/framework/wal"
)

func init() {
	entity.RegisterFactory("wallet", func() entity.Component { return newWalletComp() })
}

// walletComp 钱包组件（轻充血：纯数据方法，无 IO、不依赖其他组件）。
type walletComp struct {
	entity.Base
	Gold       int64    `json:"gold"`
	AppliedOps []string `json:"applied_ops"` // 幂等标记：已生效的 opID
}

func newWalletComp() *walletComp { return &walletComp{} }

func (c *walletComp) Name() string { return "wallet" }

// ApplyAddGold 加金币（幂等：同一 opID 只生效一次）。纯数据方法。
func (c *walletComp) ApplyAddGold(opID string, amount int64) bool {
	for _, id := range c.AppliedOps {
		if id == opID {
			return false
		}
	}
	c.Gold += amount
	c.AppliedOps = append(c.AppliedOps, opID)
	c.MarkDirty()
	return true
}

// GoldOf 查询金币（纯数据方法）。
func (c *walletComp) GoldOf() int64 { return c.Gold }

// AddGold 加金币：WAL 一致性操作（写流水 → 改内存并落库 → 标 applied）。
func (m *Manager) AddGold(ctx context.Context, uid uint64, amount int64, opID string) error {
	if m.InCross(uid) {
		return ErrInCross
	}
	params, err := json.Marshal(amount)
	if err != nil {
		return err
	}
	if err := m.wal.Begin(ctx, wal.Op{OpID: opID, UID: uid, Type: "add_gold", Params: params}); err != nil {
		return err
	}
	e, err := m.Load(ctx, uid)
	if err != nil {
		return err
	}
	w, ok := e.Get("wallet")
	if !ok {
		return fmt.Errorf("player %d: wallet component missing", uid)
	}
	w.(*walletComp).ApplyAddGold(opID, amount)
	if err := m.flush(ctx, e); err != nil {
		return err
	}
	return m.wal.MarkApplied(ctx, opID)
}

// Gold 查询玩家金币。
func (m *Manager) Gold(ctx context.Context, uid uint64) (int64, error) {
	e, err := m.Load(ctx, uid)
	if err != nil {
		return 0, err
	}
	w, _ := e.Get("wallet")
	return w.(*walletComp).GoldOf(), nil
}

// registerWALHandlers 注册各操作类型的幂等重放处理器。
func (m *Manager) registerWALHandlers() {
	m.replayer.Register("add_gold", func(ctx context.Context, op wal.Op) error {
		if m.InCross(op.UID) {
			return ErrInCross // 冻结中延后修复，解冻后下一轮再重放
		}
		var amount int64
		if err := json.Unmarshal(op.Params, &amount); err != nil {
			return err
		}
		e, err := m.Load(ctx, op.UID)
		if err != nil {
			return err
		}
		w, ok := e.Get("wallet")
		if !ok {
			return fmt.Errorf("player %d: wallet component missing", op.UID)
		}
		// 幂等：重放时若 opID 已生效则跳过。
		w.(*walletComp).ApplyAddGold(op.OpID, amount)
		return m.flush(ctx, e)
	})
}
