package etcd

import (
	"context"
	"errors"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// CampaignOptions 选主参数。
type CampaignOptions struct {
	Key        string // 选举 key（如 /election/wal-repair/{worldID}）
	Value      string // 当选者标识（如 service_id / addr，用于排查是谁在当 leader）
	SessionTTL int    // 会话 TTL（秒），默认 10
}

// Leader 选主结果：持有 etcd 会话（lease 保活）；进程崩溃/会话过期后自动让位重新选主。
type Leader struct {
	election *concurrency.Election
	session  *concurrency.Session
	key      string
	value    string
}

// Campaign 阻塞参与 etcd 选主，直到当选（或 ctx 取消）。
// 多进程调用同一 Key：只有一个会返回 Leader，其余阻塞等待；
// 当前 leader Resign 或进程崩溃（lease 过期）后，等待者自动接任。
func Campaign(ctx context.Context, cli *clientv3.Client, opts CampaignOptions) (*Leader, error) {
	if cli == nil {
		return nil, errors.New("etcd leader: nil client")
	}
	if opts.Key == "" {
		return nil, errors.New("etcd leader: empty key")
	}
	ttl := opts.SessionTTL
	if ttl <= 0 {
		ttl = 10
	}
	s, err := concurrency.NewSession(cli, concurrency.WithTTL(ttl), concurrency.WithContext(ctx))
	if err != nil {
		return nil, err
	}
	e := concurrency.NewElection(s, opts.Key)
	if err := e.Campaign(ctx, opts.Value); err != nil {
		_ = s.Close()
		return nil, err
	}
	return &Leader{election: e, session: s, key: opts.Key, value: opts.Value}, nil
}

// Resign 主动放弃领导权并关闭会话（退出前调用）。
func (l *Leader) Resign(ctx context.Context) error {
	var err error
	if l.election != nil {
		err = l.election.Resign(ctx)
	}
	if l.session != nil {
		_ = l.session.Close()
	}
	return err
}

// LeaderKey 选举 key。
func (l *Leader) LeaderKey() string { return l.key }

// LeaderValue 当选者标识。
func (l *Leader) LeaderValue() string { return l.value }

// RunWithLeader 选主成功后执行 fn，直到 ctx 取消或 fn 返回；未当选前阻塞等待。
//
// 典型用法（spec §14.8）：WAL 对账修复 job 只应有一个进程执行——
//
//	etcd.RunWithLeader(ctx, cli, etcd.CampaignOptions{Key: "/election/wal-repair/1", Value: addr},
//	    func(ctx context.Context) error { return replayer.Run(ctx, time.Second) })
func RunWithLeader(ctx context.Context, cli *clientv3.Client, opts CampaignOptions, fn func(ctx context.Context) error) error {
	l, err := Campaign(ctx, cli, opts)
	if err != nil {
		return err
	}
	lctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- fn(lctx) }()

	select {
	case err := <-errCh:
		_ = l.Resign(context.Background())
		return err
	case <-ctx.Done():
		cancel()
		<-errCh
		_ = l.Resign(context.Background())
		return ctx.Err()
	}
}
