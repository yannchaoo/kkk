// Package mongostore 基于 mongo 实现 store.Repository（spec §7.1 逐组件分表）。
//
// 每个组件一个集合（组件名 = 集合名），文档结构 {_id: uid, data: bytes}，
// 按 uid 索引；加载按组件批量 find、保存按组件 upsert。
package mongostore

import (
	"context"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/kkk/gameserver/framework/store"
)

// Mongo 基于 mongo 的 Repository 实现。
type Mongo struct {
	db *mongo.Database
}

var _ store.Repository = (*Mongo)(nil)

// New 创建 mongo Repository。
func New(db *mongo.Database) *Mongo {
	return &Mongo{db: db}
}

type compDoc struct {
	ID   uint64 `bson:"_id"`
	Data []byte `bson:"data"`
}

// Load 按 uid 加载指定组件（不存在则跳过）。
func (m *Mongo) Load(ctx context.Context, uid uint64, comps []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(comps))
	for _, c := range comps {
		var doc compDoc
		err := m.db.Collection(c).FindOne(ctx, bson.M{"_id": uid}).Decode(&doc)
		if err == mongo.ErrNoDocuments {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[c] = doc.Data
	}
	return out, nil
}

// Save 保存指定组件（按组件 upsert）。
func (m *Mongo) Save(ctx context.Context, uid uint64, data map[string][]byte) error {
	for c, d := range data {
		doc := compDoc{ID: uid, Data: d}
		_, err := m.db.Collection(c).ReplaceOne(ctx, bson.M{"_id": uid}, doc,
			options.Replace().SetUpsert(true))
		if err != nil {
			return err
		}
	}
	return nil
}

// Delete 删除指定组件。
func (m *Mongo) Delete(ctx context.Context, uid uint64, comps []string) error {
	for _, c := range comps {
		if _, err := m.db.Collection(c).DeleteOne(ctx, bson.M{"_id": uid}); err != nil {
			return err
		}
	}
	return nil
}
