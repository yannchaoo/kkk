package match

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/kkk/gameserver/framework/service"
)

type queueEntry struct {
	uid          int64
	score        int32
	tableVersion int32
	ticketID     int64
}

type matchResult struct {
	roomID  int64
	players []int64
}

// MatchModule 跨服匹配模块实现。
type MatchModule struct {
	mu         sync.Mutex
	queues     map[int32]map[int64]*queueEntry // mode -> uid -> entry
	results    map[int64]*matchResult          // uid -> 已配对结果（Poll 消费后移除）
	nextTicket int64
	nextRoom   int64
}

// NewMatchModule 创建匹配模块。
func NewMatchModule() *MatchModule {
	return &MatchModule{
		queues:     make(map[int32]map[int64]*queueEntry),
		results:    make(map[int64]*matchResult),
		nextTicket: 1,
		nextRoom:   1,
	}
}

// validateSnapshot 准入校验（spec §14.3，方案：本服带只读快照）：快照必须存在、
// uid 与请求一致、且至少带有一个组件数据（非空 CrossSnapshot）。
func validateSnapshot(uid int64, snapshot []byte) error {
	if len(snapshot) == 0 {
		return errors.New("match: snapshot required (home world must carry read-only snapshot)")
	}
	var v struct {
		UID        int64                     `json:"uid"`
		Components map[string]json.RawMessage `json:"components"`
	}
	if err := json.Unmarshal(snapshot, &v); err != nil {
		return fmt.Errorf("match: invalid snapshot: %w", err)
	}
	if v.UID != uid {
		return fmt.Errorf("match: snapshot uid %d != req uid %d", v.UID, uid)
	}
	if len(v.Components) == 0 {
		return errors.New("match: snapshot has no components")
	}
	return nil
}

// Enqueue 加入匹配队列（重复入队则更新分数/版本并保持 ticket）。
func (m *MatchModule) Enqueue(_ *service.Context, req *EnqueueReq) (*EnqueueResp, error) {
	if req.Uid <= 0 {
		return nil, errors.New("match: uid required")
	}
	if req.TableVersion <= 0 {
		return nil, errors.New("match: table_version required (cross-world table version alignment)")
	}
	if err := validateSnapshot(req.Uid, req.Snapshot); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.queues[req.Mode]
	if !ok {
		q = make(map[int64]*queueEntry)
		m.queues[req.Mode] = q
	}
	if e, ok := q[req.Uid]; ok {
		e.score = req.Score
		e.tableVersion = req.TableVersion
		delete(m.results, req.Uid) // 重新入队作废旧结果
		return &EnqueueResp{TicketId: e.ticketID, Queued: true}, nil
	}
	id := m.nextTicket
	m.nextTicket++
	q[req.Uid] = &queueEntry{uid: req.Uid, score: req.Score, tableVersion: req.TableVersion, ticketID: id}
	return &EnqueueResp{TicketId: id, Queued: true}, nil
}

// Poll 查询匹配结果；若未匹配则尝试在当前模式/版本内配对（分数差最小优先）。
func (m *MatchModule) Poll(_ *service.Context, req *PollReq) (*PollResp, error) {
	if req.Uid <= 0 {
		return nil, errors.New("match: uid required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if res, ok := m.results[req.Uid]; ok {
		delete(m.results, req.Uid)
		return &PollResp{RoomId: res.roomID, Matched: true, Players: append([]int64(nil), res.players...)}, nil
	}
	m.tryMatchLocked(req.Mode, req.TableVersion)
	if res, ok := m.results[req.Uid]; ok {
		delete(m.results, req.Uid)
		return &PollResp{RoomId: res.roomID, Matched: true, Players: append([]int64(nil), res.players...)}, nil
	}
	return &PollResp{Matched: false}, nil
}

func absDiff(a, b int32) int64 {
	d := int64(a) - int64(b)
	if d < 0 {
		return -d
	}
	return d
}

// tryMatchLocked 在同模式、同策划表版本的队列成员中选出分数差最小的一对。
func (m *MatchModule) tryMatchLocked(mode, version int32) {
	q := m.queues[mode]
	if len(q) < 2 {
		return
	}
	entries := make([]*queueEntry, 0, len(q))
	for _, e := range q {
		if e.tableVersion == version {
			entries = append(entries, e)
		}
	}
	if len(entries) < 2 {
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].score != entries[j].score {
			return entries[i].score < entries[j].score
		}
		return entries[i].uid < entries[j].uid
	})
	best := 0
	bestDiff := absDiff(entries[0].score, entries[1].score)
	for i := 1; i+1 < len(entries); i++ {
		if d := absDiff(entries[i].score, entries[i+1].score); d < bestDiff {
			bestDiff = d
			best = i
		}
	}
	a, b := entries[best], entries[best+1]
	delete(q, a.uid)
	delete(q, b.uid)
	if len(q) == 0 {
		delete(m.queues, mode)
	}
	roomID := m.nextRoom
	m.nextRoom++
	players := []int64{a.uid, b.uid}
	m.results[a.uid] = &matchResult{roomID: roomID, players: players}
	m.results[b.uid] = &matchResult{roomID: roomID, players: players}
}
