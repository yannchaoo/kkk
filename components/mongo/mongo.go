// Package mongo 封装 mongo-driver 连接池，实现 container.Component（spec §4.2、§7）。
// 主存储组件，提供 Database/Collection 句柄供逐组件分表使用。
package mongo

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/kkk/gameserver/framework/container"
)

// Mongo mongo 组件。
type Mongo struct {
	URI      string
	Database string

	client *mongo.Client
	db     *mongo.Database
}

// New 创建 mongo 组件（尚未连接）。
func New(uri, database string) *Mongo {
	return &Mongo{URI: uri, Database: database}
}

// Name 组件名。
func (m *Mongo) Name() string { return "mongo" }

// OnInit 读取配置（连接参数经 New 传入）。
func (m *Mongo) OnInit(_ *container.Context) error { return nil }

// OnStart 建立连接并 ping 验证。
func (m *Mongo) OnStart(_ *container.Context) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(m.URI))
	if err != nil {
		return err
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return err
	}
	m.client = client
	m.db = client.Database(m.Database)
	return nil
}

// OnStop 断开连接。
func (m *Mongo) OnStop(_ *container.Context) error {
	if m.client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return m.client.Disconnect(ctx)
	}
	return nil
}

// Client 返回底层 client。
func (m *Mongo) Client() *mongo.Client { return m.client }

// DB 返回数据库句柄。
func (m *Mongo) DB() *mongo.Database { return m.db }

// Collection 返回集合句柄（逐组件分表：组件 -> 集合映射）。
func (m *Mongo) Collection(name string) *mongo.Collection {
	return m.db.Collection(name)
}
