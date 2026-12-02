package wal

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Mongo 基于 mongo 集合的 WAL 实现（生产用）。
//
// 文档 _id = op_id，天然幂等去重；status 区分 init/applied；按 at 升序重放。
type Mongo struct {
	coll *mongo.Collection
}

var _ WAL = (*Mongo)(nil)

// opDoc 流水的 mongo 文档。
type opDoc struct {
	OpID   string    `bson:"_id"`
	UID    uint64    `bson:"uid"`
	Type   string    `bson:"type"`
	Params []byte    `bson:"params"`
	Status int       `bson:"status"`
	At     time.Time `bson:"at"`
}

// NewMongo 创建 mongo WAL，并确保对账所需索引存在。
func NewMongo(ctx context.Context, coll *mongo.Collection) (*Mongo, error) {
	m := &Mongo{coll: coll}
	// status+at：全局对账扫描；uid+status：单玩家重放。
	_, err := coll.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "status", Value: 1}, {Key: "at", Value: 1}}},
		{Keys: bson.D{{Key: "uid", Value: 1}, {Key: "status", Value: 1}}},
	})
	if err != nil {
		return nil, fmt.Errorf("wal: create indexes: %w", err)
	}
	return m, nil
}

// Begin 写 init 流水；op_id 重复返回 ErrDuplicate（幂等）。
func (m *Mongo) Begin(ctx context.Context, op Op) error {
	if op.At.IsZero() {
		op.At = time.Now()
	}
	doc := opDoc{
		OpID:   op.OpID,
		UID:    op.UID,
		Type:   op.Type,
		Params: op.Params,
		Status: int(StatusInit),
		At:     op.At,
	}
	if _, err := m.coll.InsertOne(ctx, doc); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return ErrDuplicate
		}
		return err
	}
	return nil
}

// MarkApplied 标记流水完成。
func (m *Mongo) MarkApplied(ctx context.Context, opID string) error {
	res, err := m.coll.UpdateOne(ctx,
		bson.M{"_id": opID},
		bson.M{"$set": bson.M{"status": int(StatusApplied)}})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("wal: op %q not found", opID)
	}
	return nil
}

// Pending 返回所有未完成流水（按 at 升序）。
func (m *Mongo) Pending(ctx context.Context) ([]Op, error) {
	return m.query(ctx, bson.M{"status": int(StatusInit)})
}

// PendingByUID 返回指定玩家未完成流水。
func (m *Mongo) PendingByUID(ctx context.Context, uid uint64) ([]Op, error) {
	return m.query(ctx, bson.M{"status": int(StatusInit), "uid": uid})
}

func (m *Mongo) query(ctx context.Context, filter bson.M) ([]Op, error) {
	opts := options.Find().SetSort(bson.D{{Key: "at", Value: 1}})
	cur, err := m.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cur.Close(ctx)

	var docs []opDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]Op, len(docs))
	for i, d := range docs {
		out[i] = Op{
			OpID:   d.OpID,
			UID:    d.UID,
			Type:   d.Type,
			Params: d.Params,
			Status: Status(d.Status),
			At:     d.At,
		}
	}
	return out, nil
}
