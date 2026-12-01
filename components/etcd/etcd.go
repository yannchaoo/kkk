// Package etcd 封装 etcd client/v3，实现 container.Component（spec §4.2、§6），
// 并提供基于 etcd 的服务发现实现（lease 保活 + watch 本地路由表）。
package etcd

import (
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kkk/gameserver/framework/container"
)

// Etcd etcd 组件。
type Etcd struct {
	Endpoints   []string
	DialTimeout time.Duration

	client *clientv3.Client
}

// New 创建 etcd 组件（尚未连接）。
func New(endpoints []string) *Etcd {
	return &Etcd{Endpoints: endpoints, DialTimeout: 5 * time.Second}
}

// Name 组件名。
func (e *Etcd) Name() string { return "etcd" }

// OnInit 读取配置（连接参数经 New 传入）。
func (e *Etcd) OnInit(_ *container.Context) error { return nil }

// OnStart 建立连接。
func (e *Etcd) OnStart(_ *container.Context) error {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   e.Endpoints,
		DialTimeout: e.DialTimeout,
	})
	if err != nil {
		return err
	}
	e.client = cli
	return nil
}

// OnStop 关闭连接。
func (e *Etcd) OnStop(_ *container.Context) error {
	if e.client != nil {
		return e.client.Close()
	}
	return nil
}

// Client 返回底层 client。
func (e *Etcd) Client() *clientv3.Client { return e.client }
