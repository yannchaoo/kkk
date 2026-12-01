// Package gametab 实现策划配置表组件：从 JSON 文件目录加载配置为内存快照，
// fsnotify 监听文件变化热更，原子切换，失败保留旧表（spec §4.2、§10）。
package gametab

import (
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

	"github.com/kkk/gameserver/framework/container"
	"github.com/kkk/gameserver/framework/log"
)

// ErrNotFound 表不存在。
var ErrNotFound = errors.New("gametab: table not found")

// Snapshot 配置快照：表名（文件名去 .json）-> 原始 JSON 内容。
// 快照一旦发布即不可变，读侧无锁。
type Snapshot map[string][]byte

// Gametab 配置表组件，实现 container.Component。
type Gametab struct {
	dir string

	watcher     *fsnotify.Watcher
	cur         atomic.Value // Snapshot
	onReload    func(Snapshot) error
	mu          sync.Mutex
	reloadTimer *time.Timer
	closed      chan struct{}
}

// New 创建配置表组件（尚未加载）。onReload 可选：加载成功后的校验/回调钩子。
func New(dir string, onReload func(Snapshot) error) *Gametab {
	g := &Gametab{
		dir:      dir,
		onReload: onReload,
		closed:   make(chan struct{}),
	}
	g.cur.Store(Snapshot{})
	return g
}

// Name 组件名。
func (g *Gametab) Name() string { return "gametab" }

// OnInit 首次加载 + 初始化 watcher。
func (g *Gametab) OnInit(_ *container.Context) error {
	if g.dir == "" {
		return errors.New("gametab: empty dir")
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	if err := w.Add(g.dir); err != nil {
		_ = w.Close()
		return err
	}
	g.watcher = w

	// 首次加载：失败即启动失败（fail-fast）。
	if err := g.Reload(); err != nil {
		_ = w.Close()
		return err
	}
	return nil
}

// OnStart 启动热更监听。
func (g *Gametab) OnStart(_ *container.Context) error {
	go g.watchLoop()
	return nil
}

// OnStop 停止监听。
func (g *Gametab) OnStop(_ *container.Context) error {
	close(g.closed)
	if g.watcher != nil {
		return g.watcher.Close()
	}
	return nil
}

// Reload 从目录重新加载全部 JSON，原子切换。失败保留旧快照并返回错误。
func (g *Gametab) Reload() error {
	snap, err := loadDir(g.dir)
	if err != nil {
		return err
	}
	if g.onReload != nil {
		if err := g.onReload(snap); err != nil {
			return fmt.Errorf("gametab: validate: %w", err)
		}
	}
	g.cur.Store(snap)
	log.Info.Printf("gametab: loaded %d tables from %s", len(snap), g.dir)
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

// scheduleReload 防抖合并短时间内的多次文件事件。
func (g *Gametab) scheduleReload() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reloadTimer != nil {
		g.reloadTimer.Stop()
	}
	g.reloadTimer = time.AfterFunc(100*time.Millisecond, func() {
		if err := g.Reload(); err != nil {
			log.Error.Printf("gametab: reload: %v", err)
		}
	})
}

// loadDir 加载目录下所有 .json 文件。
func loadDir(dir string) (Snapshot, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	snap := make(Snapshot)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		if !json.Valid(data) {
			return nil, fmt.Errorf("gametab: %s is not valid JSON", e.Name())
		}
		name := strings.TrimSuffix(e.Name(), ".json")
		snap[name] = data
	}
	return snap, nil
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
