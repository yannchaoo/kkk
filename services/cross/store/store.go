// Package store 提供跨服玩法的存储实现：排行（内存 / Redis ZSET）与房间状态（内存 / Redis）。
//
// 对应 spec §14.2 的落地选择：
//   - 跨服排行：Redis ZSET（生产）/ 内存（单机与测试），以 season 为 key 隔离赛季；
//   - 跨服房间状态：可持久化到 Redis（JSON），房间重连/进程重启后可恢复成员列表；
//   - 编组数据：随跨服 world 进程生命周期（赛季 = 新 world 新进程），见 modules/group。
package store

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"sync"

	"github.com/redis/go-redis/v9"
)

// RankEntry 排行条目。
type RankEntry struct {
	UID   int64
	Score int64
}

// RankStore 跨服排行存储抽象（按 key 隔离，如 cross:rank:{season}）。
type RankStore interface {
	// Add 上报分数（覆盖为最新分）。
	Add(ctx context.Context, key string, uid int64, score int64) error
	// Top 返回前 n 名（按分数降序，同分按 uid 升序保证稳定）。
	Top(ctx context.Context, key string, n int) ([]RankEntry, error)
	// Get 返回某玩家排名（1 起，0=未上榜）与分数。
	Get(ctx context.Context, key string, uid int64) (rank int64, score int64, err error)
}

// MemoryRank 内存排行实现（单机/测试）。
type MemoryRank struct {
	mu   sync.RWMutex
	data map[string]map[int64]int64
}

// NewMemoryRank 创建内存排行存储。
func NewMemoryRank() *MemoryRank {
	return &MemoryRank{data: make(map[string]map[int64]int64)}
}

func (m *MemoryRank) Add(_ context.Context, key string, uid, score int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bucket, ok := m.data[key]
	if !ok {
		bucket = make(map[int64]int64)
		m.data[key] = bucket
	}
	bucket[uid] = score
	return nil
}

func (m *MemoryRank) sortedLocked(key string) []RankEntry {
	bucket := m.data[key]
	out := make([]RankEntry, 0, len(bucket))
	for uid, score := range bucket {
		out = append(out, RankEntry{UID: uid, Score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].UID < out[j].UID
	})
	return out
}

func (m *MemoryRank) Top(_ context.Context, key string, n int) ([]RankEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	all := m.sortedLocked(key)
	if n > 0 && len(all) > n {
		all = all[:n]
	}
	return all, nil
}

func (m *MemoryRank) Get(_ context.Context, key string, uid int64) (int64, int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	all := m.sortedLocked(key)
	for i, e := range all {
		if e.UID == uid {
			return int64(i + 1), e.Score, nil
		}
	}
	return 0, 0, nil
}

// RedisRank 基于 Redis ZSET 的排行实现（生产，跨进程共享）。
type RedisRank struct {
	cli redis.Cmdable
}

// NewRedisRank 创建 Redis 排行存储（传入 go-redis client 或其 Cmdable 接口）。
func NewRedisRank(cli redis.Cmdable) *RedisRank {
	return &RedisRank{cli: cli}
}

func rankMember(uid int64) string { return strconv.FormatInt(uid, 10) }

func (r *RedisRank) Add(ctx context.Context, key string, uid, score int64) error {
	return r.cli.ZAdd(ctx, key, redis.Z{Score: float64(score), Member: rankMember(uid)}).Err()
}

func (r *RedisRank) Top(ctx context.Context, key string, n int) ([]RankEntry, error) {
	if n <= 0 {
		n = 10
	}
	zs, err := r.cli.ZRevRangeWithScores(ctx, key, 0, int64(n-1)).Result()
	if err != nil {
		return nil, err
	}
	out := make([]RankEntry, 0, len(zs))
	for _, z := range zs {
		uid, _ := strconv.ParseInt(leaderMember(z.Member), 10, 64)
		out = append(out, RankEntry{UID: uid, Score: int64(z.Score)})
	}
	return out, nil
}

func leaderMember(m any) string {
	switch v := m.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return ""
	}
}

func (r *RedisRank) Get(ctx context.Context, key string, uid int64) (int64, int64, error) {
	member := rankMember(uid)
	rank, err := r.cli.ZRevRank(ctx, key, member).Result()
	if errors.Is(err, redis.Nil) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	score, err := r.cli.ZScore(ctx, key, member).Result()
	if errors.Is(err, redis.Nil) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return rank + 1, int64(score), nil
}

// RoomState 跨服房间状态（可持久化）。
type RoomState struct {
	ID      int64   `json:"id"`
	Players []int64 `json:"players"`
}

// RoomStore 跨服房间状态存储抽象。
type RoomStore interface {
	Save(ctx context.Context, st *RoomState) error
	Load(ctx context.Context, id int64) (*RoomState, bool, error)
	Delete(ctx context.Context, id int64) error
}

// MemoryRoomStore 内存房间状态存储。
type MemoryRoomStore struct {
	mu    sync.RWMutex
	rooms map[int64]*RoomState
}

// NewMemoryRoomStore 创建内存房间状态存储。
func NewMemoryRoomStore() *MemoryRoomStore {
	return &MemoryRoomStore{rooms: make(map[int64]*RoomState)}
}

func cloneRoom(st *RoomState) *RoomState {
	cp := &RoomState{ID: st.ID, Players: append([]int64(nil), st.Players...)}
	return cp
}

func (m *MemoryRoomStore) Save(_ context.Context, st *RoomState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rooms[st.ID] = cloneRoom(st)
	return nil
}

func (m *MemoryRoomStore) Load(_ context.Context, id int64) (*RoomState, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.rooms[id]
	if !ok {
		return nil, false, nil
	}
	return cloneRoom(st), true, nil
}

func (m *MemoryRoomStore) Delete(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rooms, id)
	return nil
}

// RedisRoomStore 基于 Redis（JSON 字符串）的房间状态存储。
type RedisRoomStore struct {
	cli    redis.Cmdable
	prefix string
}

// NewRedisRoomStore 创建 Redis 房间状态存储。
func NewRedisRoomStore(cli redis.Cmdable) *RedisRoomStore {
	return &RedisRoomStore{cli: cli, prefix: "cross:room:"}
}

func (r *RedisRoomStore) key(id int64) string {
	return r.prefix + strconv.FormatInt(id, 10)
}

func (r *RedisRoomStore) Save(ctx context.Context, st *RoomState) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return r.cli.Set(ctx, r.key(st.ID), data, 0).Err()
}

func (r *RedisRoomStore) Load(ctx context.Context, id int64) (*RoomState, bool, error) {
	data, err := r.cli.Get(ctx, r.key(id)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var st RoomState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, false, err
	}
	return &st, true, nil
}

func (r *RedisRoomStore) Delete(ctx context.Context, id int64) error {
	return r.cli.Del(ctx, r.key(id)).Err()
}
