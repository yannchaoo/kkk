package service_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/service"
)

func recordMax(cur, max *int32) {
	n := atomic.AddInt32(cur, 1)
	for {
		old := atomic.LoadInt32(max)
		if n <= old || atomic.CompareAndSwapInt32(max, old, n) {
			return
		}
	}
}

// TestShardsSerialPerUID 同一 uid 的消息固定分片，绝不并行（串行无锁语义保留）。
func TestShardsSerialPerUID(t *testing.T) {
	svc := service.NewService("t", 1, service.WithShards(4))
	var cur, maxC int32
	svc.RegisterHandler(1, func(_ *service.Context) {
		recordMax(&cur, &maxC)
		time.Sleep(2 * time.Millisecond)
		atomic.AddInt32(&cur, -1)
	})
	svc.Start()
	defer svc.Stop()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = svc.Deliver(&service.Message{
				Source: service.SourceCall,
				Env:    &envelope.Envelope{UID: 1, Route: 1, SrcID: 99},
			})
		}()
	}
	wg.Wait()
	time.Sleep(250 * time.Millisecond)

	if mc := atomic.LoadInt32(&maxC); mc > 1 {
		t.Fatalf("same uid must be serial, but max concurrent = %d", mc)
	}
}

// TestShardsParallelAcrossUID 不同 uid 落到不同分片，可并行执行。
func TestShardsParallelAcrossUID(t *testing.T) {
	svc := service.NewService("t", 1, service.WithShards(4))
	var cur, maxC int32
	svc.RegisterHandler(1, func(_ *service.Context) {
		recordMax(&cur, &maxC)
		time.Sleep(30 * time.Millisecond)
		atomic.AddInt32(&cur, -1)
	})
	svc.Start()
	defer svc.Stop()

	var wg sync.WaitGroup
	for uid := int64(0); uid < 4; uid++ {
		wg.Add(1)
		go func(uid int64) {
			defer wg.Done()
			_ = svc.Deliver(&service.Message{
				Source: service.SourceCall,
				Env:    &envelope.Envelope{UID: uid, Route: 1, SrcID: 99},
			})
		}(uid)
	}
	wg.Wait()
	time.Sleep(200 * time.Millisecond)

	if mc := atomic.LoadInt32(&maxC); mc < 2 {
		t.Fatalf("different uids should run in parallel, but max concurrent = %d", mc)
	}
}

// TestSingleShardStaysSerial 默认单分片（shards=0/1）仍为单协程串行。
func TestSingleShardStaysSerial(t *testing.T) {
	svc := service.NewService("t", 1) // 默认 1
	var cur, maxC int32
	svc.RegisterHandler(1, func(_ *service.Context) {
		recordMax(&cur, &maxC)
		time.Sleep(2 * time.Millisecond)
		atomic.AddInt32(&cur, -1)
	})
	svc.Start()
	defer svc.Stop()

	var wg sync.WaitGroup
	for uid := int64(0); uid < 8; uid++ {
		wg.Add(1)
		go func(uid int64) {
			defer wg.Done()
			_ = svc.Deliver(&service.Message{
				Source: service.SourceCall,
				Env:    &envelope.Envelope{UID: uid, Route: 1, SrcID: 99},
			})
		}(uid)
	}
	wg.Wait()
	time.Sleep(200 * time.Millisecond)

	if mc := atomic.LoadInt32(&maxC); mc > 1 {
		t.Fatalf("single shard must be serial, but max concurrent = %d", mc)
	}
}
