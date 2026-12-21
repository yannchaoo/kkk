package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
)

const (
	defaultPrefix = "/serviceids/"
	worldPrefix   = "/worlds/" // /worlds/{worldID}/services/{id}：按 world 组织的查询视图
	leaseTTL      = 10          // 秒，与 spec §6.1 一致
)

// worldKey 生成 world 索引 key。
func (d *Discovery) worldKey(world int64, id uint64) string {
	return worldPrefix + strconv.FormatInt(world, 10) + "/services/" + strconv.FormatUint(id, 10)
}

// Discovery 基于 etcd 的 discovery.Discovery 实现。
//
// 每个服务实例一个 key：/serviceids/{service_id} -> Info(JSON)，附 lease（TTL 10s）
// KeepAlive 续租；watch 该前缀增量维护本地扁平路由表 service_id -> Info。
type Discovery struct {
	client *clientv3.Client
	prefix string

	mu     sync.RWMutex
	local  map[uint64]discovery.Info // 本地路由表（全量 + watch 维护）
	leases map[uint64]clientv3.LeaseID
	cancel context.CancelFunc
}

// NewDiscovery 创建 etcd 发现实现，并启动 watch 维护本地路由表。
func NewDiscovery(client *clientv3.Client) (*Discovery, error) {
	if client == nil {
		return nil, fmt.Errorf("etcd discovery: nil client")
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &Discovery{
		client: client,
		prefix: defaultPrefix,
		local:  make(map[uint64]discovery.Info),
		leases: make(map[uint64]clientv3.LeaseID),
		cancel: cancel,
	}
	if err := d.snapshot(ctx); err != nil {
		cancel()
		return nil, err
	}
	go d.watchLoop(ctx)
	return d, nil
}

// snapshot 全量加载现有服务实例。
func (d *Discovery) snapshot(ctx context.Context) error {
	resp, err := d.client.Get(ctx, d.prefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, kv := range resp.Kvs {
		var info discovery.Info
		if err := json.Unmarshal(kv.Value, &info); err != nil {
			continue
		}
		d.local[info.ID] = info
	}
	return nil
}

// watchLoop 增量维护本地路由表。
func (d *Discovery) watchLoop(ctx context.Context) {
	wch := d.client.Watch(ctx, d.prefix, clientv3.WithPrefix())
	for wr := range wch {
		for _, ev := range wr.Events {
			switch ev.Type {
			case clientv3.EventTypePut:
				var info discovery.Info
				if err := json.Unmarshal(ev.Kv.Value, &info); err != nil {
					log.Error.Printf("etcd discovery: bad value: %v", err)
					continue
				}
				d.mu.Lock()
				d.local[info.ID] = info
				d.mu.Unlock()
			case clientv3.EventTypeDelete:
				id := idFromKey(string(ev.Kv.Key), d.prefix)
				d.mu.Lock()
				delete(d.local, id)
				d.mu.Unlock()
			}
		}
	}
}

// Register 注册服务实例：etcd 事务双写（/serviceids/ 全局占位 + /worlds/ 索引，原子）
// + lease 保活。
func (d *Discovery) Register(info discovery.Info) error {
	idsKey := d.prefix + strconv.FormatUint(info.ID, 10)
	worldKey := d.worldKey(info.World, info.ID)
	val, err := json.Marshal(info)
	if err != nil {
		return err
	}

	lease, err := d.client.Grant(context.Background(), leaseTTL)
	if err != nil {
		return err
	}

	// 事务：两个 key 都不存在才同时 put，保证撞号时两边都不写入（一致性）。
	resp, err := d.client.Txn(context.Background()).
		If(
			clientv3.Compare(clientv3.CreateRevision(idsKey), "=", 0),
			clientv3.Compare(clientv3.CreateRevision(worldKey), "=", 0),
		).
		Then(
			clientv3.OpPut(idsKey, string(val), clientv3.WithLease(lease.ID)),
			clientv3.OpPut(worldKey, string(val), clientv3.WithLease(lease.ID)),
		).
		Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return fmt.Errorf("service_id %d already taken", info.ID)
	}

	d.mu.Lock()
	d.leases[info.ID] = lease.ID
	d.local[info.ID] = info
	d.mu.Unlock()

	// 后台保活（断线自愈）。
	go d.keepAlive(info, lease.ID)
	return nil
}

// keepAlive 持续续租；lease 失效（通道关闭）时重新 Grant + 重新占位（自愈）。
func (d *Discovery) keepAlive(info discovery.Info, leaseID clientv3.LeaseID) {
	for {
		ch, err := d.client.KeepAlive(context.Background(), leaseID)
		if err != nil {
			log.Warn.Printf("etcd discovery: keepalive %d error: %v, retrying", info.ID, err)
			time.Sleep(time.Second)
			continue
		}
		for range ch { // 正常续租期间丢弃响应
		}

		// 通道关闭：lease 丢失，重新占位。
		log.Warn.Printf("etcd discovery: lease for %d lost, re-registering", info.ID)
		newLease, err := d.client.Grant(context.Background(), leaseTTL)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		val, err := json.Marshal(info)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}
		idsKey := d.prefix + strconv.FormatUint(info.ID, 10)
		worldKey := d.worldKey(info.World, info.ID)
		if _, err := d.client.Txn(context.Background()).
			Then(
				clientv3.OpPut(idsKey, string(val), clientv3.WithLease(newLease.ID)),
				clientv3.OpPut(worldKey, string(val), clientv3.WithLease(newLease.ID)),
			).Commit(); err != nil {
			log.Warn.Printf("etcd discovery: re-register %d failed: %v", info.ID, err)
			time.Sleep(time.Second)
			continue
		}
		d.mu.Lock()
		d.leases[info.ID] = newLease.ID
		d.local[info.ID] = info
		d.mu.Unlock()
		leaseID = newLease.ID
		log.Info.Printf("etcd discovery: service %d re-registered (lease %d)", info.ID, newLease.ID)
	}
}

// Deregister 注销服务实例：事务双删 /serviceids/ 与 /worlds/ 索引。
func (d *Discovery) Deregister(id uint64) error {
	d.mu.Lock()
	leaseID, ok := d.leases[id]
	info, hasInfo := d.local[id]
	delete(d.leases, id)
	delete(d.local, id)
	d.mu.Unlock()

	// Revoke lease 会级联删除绑定的两个 key；再显式删一次兜底（lease 可能已过期）。
	if ok {
		_, _ = d.client.Revoke(context.Background(), leaseID)
	}
	ops := []clientv3.Op{clientv3.OpDelete(d.prefix + strconv.FormatUint(id, 10))}
	if hasInfo {
		ops = append(ops, clientv3.OpDelete(d.worldKey(info.World, id)))
	}
	_, err := d.client.Txn(context.Background()).Then(ops...).Commit()
	return err
}

// Get 按 service_id 查询本地路由表。
func (d *Discovery) Get(id uint64) (discovery.Info, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	info, ok := d.local[id]
	return info, ok
}

// List 返回本地路由表快照。
func (d *Discovery) List() []discovery.Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]discovery.Info, 0, len(d.local))
	for _, info := range d.local {
		out = append(out, info)
	}
	return out
}

// ListWorld 返回指定 world 的实例快照。
func (d *Discovery) ListWorld(world int64) []discovery.Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []discovery.Info
	for _, info := range d.local {
		if info.World == world {
			out = append(out, info)
		}
	}
	return out
}

// Instances 返回指定服务名的实例（world != 0 时仅该 world；world == 0 不限）。
func (d *Discovery) Instances(name string, world int64) []discovery.Info {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []discovery.Info
	for _, info := range d.local {
		if info.Name == name && (world == 0 || info.World == world) {
			out = append(out, info)
		}
	}
	return out
}

// Close 停止 watch。
func (d *Discovery) Close() {
	if d.cancel != nil {
		d.cancel()
	}
}

func idFromKey(key, prefix string) uint64 {
	idStr := strings.TrimPrefix(key, prefix)
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		return 0
	}
	return id
}

// WatchWorlds 监听 /worlds/ 前缀的服务实例变更（跨 world 发现）。
// worlds 为空表示监听全部；ctx 取消时停止。
func (d *Discovery) WatchWorlds(ctx context.Context, worlds []int64, fn func(discovery.WorldEvent)) error {
	accept := worldFilter(worlds)
	wch := d.client.Watch(ctx, worldPrefix, clientv3.WithPrefix())
	go func() {
		for wr := range wch {
			for _, ev := range wr.Events {
				switch ev.Type {
				case clientv3.EventTypePut:
					var info discovery.Info
					if err := json.Unmarshal(ev.Kv.Value, &info); err != nil {
						log.Warn.Printf("etcd discovery: bad world value: %v", err)
						continue
					}
					if accept(info.World) {
						safeCall(fn, discovery.WorldEvent{World: info.World, Info: info, Added: true})
					}
				case clientv3.EventTypeDelete:
					world, id := parseWorldKey(string(ev.Kv.Key))
					if accept(world) {
						safeCall(fn, discovery.WorldEvent{
							World: world,
							Info:  discovery.Info{ID: id, World: world},
							Added: false,
						})
					}
				}
			}
		}
	}()
	return nil
}

// parseWorldKey 解析 /worlds/{worldID}/services/{id}。
func parseWorldKey(key string) (world int64, id uint64) {
	rest := strings.TrimPrefix(key, worldPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return 0, 0
	}
	w, _ := strconv.ParseInt(parts[0], 10, 64)
	i, _ := strconv.ParseUint(parts[2], 10, 64)
	return w, i
}

// worldFilter 生成 world 过滤函数：空列表接受全部。
func worldFilter(worlds []int64) func(int64) bool {
	if len(worlds) == 0 {
		return func(int64) bool { return true }
	}
	set := make(map[int64]struct{}, len(worlds))
	for _, w := range worlds {
		set[w] = struct{}{}
	}
	return func(w int64) bool {
		_, ok := set[w]
		return ok
	}
}

func safeCall(fn func(discovery.WorldEvent), ev discovery.WorldEvent) {
	defer func() { _ = recover() }()
	fn(ev)
}
