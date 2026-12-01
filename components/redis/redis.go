// Package redis 封装 go-redis 连接池，实现 container.Component（spec §4.2）。
// 提供缓存与分布式锁能力。OnStart 阶段 ping 验证，失败 fail-fast。
package redis

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/kkk/gameserver/framework/container"
)

// Redis redis 组件。
type Redis struct {
	Addr     string
	Password string
	DB       int

	client *redis.Client
}

// New 创建 redis 组件（尚未连接）。
func New(addr, password string, db int) *Redis {
	return &Redis{Addr: addr, Password: password, DB: db}
}

// Name 组件名。
func (r *Redis) Name() string { return "redis" }

// OnInit 读取配置（连接参数经 New 传入）。
func (r *Redis) OnInit(_ *container.Context) error { return nil }

// OnStart 建立连接池并 ping 验证。
func (r *Redis) OnStart(_ *container.Context) error {
	r.client = redis.NewClient(&redis.Options{
		Addr:     r.Addr,
		Password: r.Password,
		DB:       r.DB,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return r.client.Ping(ctx).Err()
}

// OnStop 关闭连接池。
func (r *Redis) OnStop(_ *container.Context) error {
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

// Client 返回底层 client（业务侧使用）。
func (r *Redis) Client() *redis.Client { return r.client }

// Lock 获取分布式锁（SET NX EX）。返回是否获取成功。
func (r *Redis) Lock(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, key, 1, ttl).Result()
}

// Unlock 释放锁。
func (r *Redis) Unlock(ctx context.Context, key string) error {
	return r.client.Del(ctx, key).Err()
}
