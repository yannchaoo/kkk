// Package gametab 实现策划配置表组件：从 JSON 文件目录加载配置为内存快照，
// fsnotify 监听文件变化热更（或经 etcd 信号触发热更），原子切换，失败保留旧表（spec §4.2、§10）。
//
// 性能：重载按文件 mtime+size 增量进行，未变化的表直接复用旧快照字节，不重复读盘/校验（spec §14.5）。
package gametab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/kkk/gameserver/framework/container"
	"github.com/kkk/gameserver/framework/log"
)

// DefaultSignalKey 策划配置热更信号的默认 etcd key。
const DefaultSignalKey = "/gametab/signal"

// ErrNotFound 表不存在。
var ErrNotFound = errors.New("gametab: table not found")

// Snapshot 配置快照：表名（文件名去 .json）-> 原始 JSON 内容。
// 快照一旦发布即不可变，读侧无锁。
type Snapshot map[string][]byte

type fileMeta struct {
	modTime int64 // UnixNano
	size    int64
}

// Gametab 配置表组件，实现 container.Component。
type Gametab struct {
	dir string

	watcher  *fsnotify.Watcher
	watchFS  bool
	cur      atomic.Value // Snapshot
	onReload func(Snapshot) error

	reloadMu  sync.Mutex
	meta      map[string]fileMeta // 上次加载的文件状态（增量重载用）
	lastRead  atomic.Int64        // 最近一次 Reload 实际重读的文件数
	timerMu   sync.Mutex
	reloadTimer *time.Timer
	closed    chan struct{}
	closeOnce sync.Once

	// etcd 热更信号（etcd_signal 配置）。
	sigMu     sync.Mutex
	etcdCli   *clientv3.Client
	etcdKey   string
	sigCancel context.CancelFunc
	started   bool
}

// New 创建配置表组件（尚未加载）。onReload 可选：加载成功后的校验/回调钩子。
func New(dir string, onReload func(Snapshot) error) *Gametab {
	g := &Gametab{
		dir:      dir,
		onReload: onReload,
		watchFS:  true,
		etcdKey:  DefaultSignalKey,
		closed:   make(chan struct{}),
	}
	g.cur.Store(Snapshot{})
	return g
}

// Name 组件名。
func (g *Gametab) Name() string { return "gametab" }

// SetFSWatch 是否启用 fsnotify 文件监听（默认 true；须在 OnInit 前调用）。
func (g *Gametab) SetFSWatch(enabled bool) {
	g.timerMu.Lock()
	g.watchFS = enabled
	g.timerMu.Unlock()
}

// EnableEtcdSignal 启用 etcd 热更信号：监听 key，收到 Put 即触发重载。
// 可在 OnInit/OnStart 前后任意时刻调用（已启动则立即开始监听）。
func (g *Gametab) EnableEtcdSignal(cli *clientv3.Client, key string) {
	if cli == nil {
		return
	}
	if key == "" {
		key = DefaultSignalKey
	}
	g.sigMu.Lock()
	g.etcdCli = cli
	g.etcdKey = key
	started := g.started
	g.sigMu.Unlock()
	if started {
		g.startSignalWatch()
	}
}

// SignalReload 向 etcd 写入一次热更信号（把 key 置为新值），通知所有监听该 key 的进程重载。
func (g *Gametab) SignalReload(ctx context.Context) error {
	g.sigMu.Lock()
	cli, key := g.etcdCli, g.etcdKey
	g.sigMu.Unlock()
	if cli == nil {
		return errors.New("gametab: etcd signal not enabled")
	}
	_, err := cli.Put(ctx, key, time.Now().Format(time.RFC3339Nano))
	return err
}

// LastReloadReadFiles 返回最近一次 Reload 实际重读的文件数（增量重载观测）。
func (g *Gametab) LastReloadReadFiles() int {
	return int(g.lastRead.Load())
}

// OnInit 首次加载 + 初始化 watcher。
func (g *Gametab) OnInit(_ *container.Context) error {
	if g.dir == "" {
		return errors.New("gametab: empty dir")
	}
	g.timerMu.Lock()
	watchFS := g.watchFS
	g.timerMu.Unlock()
	if watchFS {
		w, err := fsnotify.NewWatcher()
		if err != nil {
			return err
		}
		if err := w.Add(g.dir); err != nil {
			_ = w.Close()
			return err
		}
		g.watcher = w
	}

	// 首次加载：失败即启动失败（fail-fast）。
	if err := g.Reload(); err != nil {
		if g.watcher != nil {
			_ = g.watcher.Close()
			g.watcher = nil
		}
		return err
	}
	return nil
}

// OnStart 启动热更监听（文件 / etcd 信号）。
func (g *Gametab) OnStart(_ *container.Context) error {
	if g.watcher != nil {
		go g.watchLoop()
	}
	g.sigMu.Lock()
	g.started = true
	hasEtcd := g.etcdCli != nil
	g.sigMu.Unlock()
	if hasEtcd {
		g.startSignalWatch()
	}
	return nil
}

// OnStop 停止监听。
func (g *Gametab) OnStop(_ *container.Context) error {
	g.sigMu.Lock()
	g.started = false
	if g.sigCancel != nil {
		g.sigCancel()
		g.sigCancel = nil
	}
	g.sigMu.Unlock()

	g.closeOnce.Do(func() { close(g.closed) })
	if g.watcher != nil {
		return g.watcher.Close()
	}
	return nil
}

// startSignalWatch 启动 etcd key 监听（幂等：先取消旧监听）。
func (g *Gametab) startSignalWatch() {
	g.sigMu.Lock()
	cli, key := g.etcdCli, g.etcdKey
	if cli == nil {
		g.sigMu.Unlock()
		return
	}
	if g.sigCancel != nil {
		g.sigCancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	g.sigCancel = cancel
	g.sigMu.Unlock()

	go func() {
		wch := cli.Watch(ctx, key)
		for wr := range wch {
			for _, ev := range wr.Events {
				if ev.Type == clientv3.EventTypePut {
					g.scheduleReload()
				}
			}
		}
	}()
}

// Reload 从目录重新加载 JSON 并原子切换；未变化的文件（mtime+size 一致）复用旧快照字节。
// 失败保留旧快照并返回错误。
func (g *Gametab) Reload() error {
	g.reloadMu.Lock()
	defer g.reloadMu.Unlock()

	entries, err := os.ReadDir(g.dir)
	if err != nil {
		return err
	}
	prev := g.cur.Load().(Snapshot)
	next := make(Snapshot, len(entries))
	nextMeta := make(map[string]fileMeta, len(entries))
	readCount := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		meta := fileMeta{modTime: info.ModTime().UnixNano(), size: info.Size()}
		name := strings.TrimSuffix(e.Name(), ".json")
		// 增量：文件未变化且旧快照中有该表 → 复用，跳过读盘与 JSON 校验。
		if old, ok := g.meta[name]; ok && old == meta {
			if data, ok := prev[name]; ok {
				next[name] = data
				nextMeta[name] = meta
				continue
			}
		}
		data, err := os.ReadFile(filepath.Join(g.dir, e.Name()))
		if err != nil {
			return err
		}
		if !json.Valid(data) {
			return fmt.Errorf("gametab: %s is not valid JSON", e.Name())
		}
		next[name] = data
		nextMeta[name] = meta
		readCount++
	}
	if g.onReload != nil {
		if err := g.onReload(next); err != nil {
			return fmt.Errorf("gametab: validate: %w", err)
		}
	}
	g.cur.Store(next)
	g.meta = nextMeta
	g.lastRead.Store(int64(readCount))
	log.Info.Printf("gametab: loaded %d tables from %s (reread %d)", len(next), g.dir, readCount)
	return nil
}

// Snapshot 返回当前快照。
func (g *Gametab) Snapshot() Snapshot {
	return g.cur.Load().(Snapshot)
}

// Get 返回某表原始 JSON 内容。
func (g *Gametab) Get(name string) ([]byte, bool) {
	data, ok := g.Snapshot()[name]
	return data, ok
}

func (g *Gametab) watchLoop() {
	for {
		select {
		case <-g.closed:
			return
		case ev, ok := <-g.watcher.Events:
			if !ok {
				return
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) != 0 {
				g.scheduleReload()
			}
		case err, ok := <-g.watcher.Errors:
			if !ok {
				return
			}
			log.Error.Printf("gametab: watcher error: %v", err)
		}
	}
}

// scheduleReload 防抖合并短时间内的多次文件事件 / 信号。
func (g *Gametab) scheduleReload() {
	g.timerMu.Lock()
	defer g.timerMu.Unlock()
	if g.reloadTimer != nil {
		g.reloadTimer.Stop()
	}
	g.reloadTimer = time.AfterFunc(100*time.Millisecond, func() {
		if err := g.Reload(); err != nil {
			log.Error.Printf("gametab: reload: %v", err)
		}
	})
}

// Get 泛型便捷方法：把某表反序列化为指定类型。
func Get[T any](g *Gametab, name string) (T, error) {
	var zero T
	data, ok := g.Get(name)
	if !ok {
		return zero, ErrNotFound
	}
	if err := json.Unmarshal(data, &zero); err != nil {
		return zero, fmt.Errorf("gametab: unmarshal %s: %w", name, err)
	}
	return zero, nil
}
