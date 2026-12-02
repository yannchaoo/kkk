package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
)

const (
	defaultPrefix = "/serviceids/"
	leaseTTL      = 10 // 秒，与 spec §6.1 一致
)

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

// Register 注册服务实例：etcd 事务占位（撞号 fail-fast）+ lease 保活。
func (d *Discovery) Register(info discovery.Info) error {
	key := d.prefix + strconv.FormatUint(info.ID, 10)
	val, err := json.Marshal(info)
	if err != nil {
		return err
	}

	lease, err := d.client.Grant(context.Background(), leaseTTL)
	if err != nil {
		return err
	}

	// 事务：key 不存在才 put（service_id 全局唯一占位）。
	resp, err := d.client.Txn(context.Background()).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(val), clientv3.WithLease(lease.ID))).
		Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return fmt.Errorf("service_id %d already taken", info.ID)
	}

	// 保活续租。
	ch, err := d.client.KeepAlive(context.Background(), lease.ID)
	if err != nil {
		return err
	}
	go func() {
		for range ch { // 丢弃响应，KeepAlive 持续续租。
		}
	}()

	d.mu.Lock()
	d.leases[info.ID] = lease.ID
	d.local[info.ID] = info
	d.mu.Unlock()
	return nil
}

// Deregister 注销服务实例。
func (d *Discovery) Deregister(id uint64) error {
	d.mu.Lock()
	leaseID, ok := d.leases[id]
	delete(d.leases, id)
	delete(d.local, id)
	d.mu.Unlock()

	if ok {
		_, _ = d.client.Revoke(context.Background(), leaseID)
	}
	_, err := d.client.Delete(context.Background(), d.prefix+strconv.FormatUint(id, 10))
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
