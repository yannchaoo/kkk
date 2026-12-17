package config

import (
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/kkk/gameserver/framework/log"
)

// Watch 监听配置文件变化：文件内容变化且解析成功时调用 onChange（新配置原子替换）；
// 解析失败保留旧配置并告警，不中断监听。返回的 stop 用于停止监听。
func Watch(path string, onChange func(*NodeConfig)) (stop func(), err error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dir, base := filepath.Dir(abs), filepath.Base(abs)

	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if err := w.Add(dir); err != nil {
		_ = w.Close()
		return nil, err
	}

	done := make(chan struct{})
	var mu sync.Mutex
	var debounce *time.Timer
	var closed bool

	go func() {
		defer func() { _ = w.Close() }()
		for {
			select {
			case <-done:
				return
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				if filepath.Base(ev.Name) != base {
					continue
				}
				if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
					continue
				}
				mu.Lock()
				if closed {
					mu.Unlock()
					return
				}
				// 防抖：短时间多次事件合并为一次重载。
				if debounce != nil {
					debounce.Stop()
				}
				debounce = time.AfterFunc(100*time.Millisecond, func() { reload(path, onChange) })
				mu.Unlock()
			case err, ok := <-w.Errors:
				if !ok {
					return
				}
				log.Warn.Printf("config: watch error: %v", err)
			}
		}
	}()

	return func() {
		mu.Lock()
		closed = true
		if debounce != nil {
			debounce.Stop()
		}
		mu.Unlock()
		close(done)
	}, nil
}

// reload 重新加载配置：成功才回调（原子替换），失败保留旧配置。
func reload(path string, onChange func(*NodeConfig)) {
	cfg, err := Load(path)
	if err != nil {
		log.Warn.Printf("config: reload %s failed (keep old): %v", path, err)
		return
	}
	log.Info.Printf("config: reloaded %s", path)
	onChange(cfg)
}
