package timer

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Mongo Mongo Store（生产用，timers 集合）。
type Mongo struct {
	coll *mongo.Collection
}

var _ Store = (*Mongo)(nil)

// timerDoc timers 集合文档。
type timerDoc struct {
	ID     string    `bson:"_id"`
	ExecAt time.Time `bson:"exec_at"`
	Target uint64    `bson:"target_service"`
	Op     int32     `bson:"op"`
	UID    int64     `bson:"uid"`
	Params []byte    `bson:"params"`
	Status int       `bson:"status"`
}

// NewMongo 创建 Mongo Store，并确保 {status,exec_at} 索引存在。
func NewMongo(ctx context.Context, coll *mongo.Collection) (*Mongo, error) {
	if _, err := coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "exec_at", Value: 1}},
	}); err != nil {
		return nil, fmt.Errorf("timer: create index: %w", err)
	}
	return &Mongo{coll: coll}, nil
}

// Add 写入任务。
func (m *Mongo) Add(ctx context.Context, t Timer) error {
	doc := timerDoc{
		ID:     t.ID,
		ExecAt: t.ExecAt,
		Target: t.TargetService,
		Op:     t.Op,
		UID:    t.UID,
		Params: t.Params,
		Status: int(t.Status),
	}
	if _, err := m.coll.InsertOne(ctx, doc); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return fmt.Errorf("timer %q already exists", t.ID)
		}
		return err
	}
	return nil
}

// Due 返回到期任务（exec_at <= now 且 pending，按 exec_at 升序）。
func (m *Mongo) Due(ctx context.Context, now time.Time, limit int) ([]Timer, error) {
	filter := bson.M{
		"status":  int(StatusPending),
		"exec_at": bson.M{"$lte": now},
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "exec_at", Value: 1}}).
		SetLimit(int64(limit))
	cur, err := m.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cur.Close(ctx) }()

	var docs []timerDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]Timer, len(docs))
	for i, d := range docs {
		out[i] = Timer{
			ID:            d.ID,
			ExecAt:        d.ExecAt,
			TargetService: d.Target,
			Op:            d.Op,
			UID:           d.UID,
			Params:        d.Params,
			Status:        Status(d.Status),
		}
	}
	return out, nil
}

// MarkDone 标记完成。
func (m *Mongo) MarkDone(ctx context.Context, id string) error {
	res, err := m.coll.UpdateOne(ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{"status": int(StatusDone)}})
	if err != nil {
		return err
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("timer %q not found", id)
	}
	return nil
}
