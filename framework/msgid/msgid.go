// Package msgid 实现消息号中央注册表（spec §5.4）。
//
// 消息号由 msgid.lock 统一分配并纳入版本库，全局查重、已分配号永不回收。
// 文本格式便于 git diff 审查；rpcgen 通过本包分配「服务.模块.方法」的消息号。
package msgid

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Registry 消息号注册表。
type Registry struct {
	mu     sync.Mutex
	byName map[string]int32 // "game.bag.QueryItem" -> msgid
	byID   map[int32]string // msgid -> "game.bag.QueryItem"
	next   int32            // 下一个可分配号
}

// New 创建空注册表，从 1 开始分配。
func New() *Registry {
	return &Registry{
		byName: make(map[string]int32),
		byID:   make(map[int32]string),
		next:   1,
	}
}

// Load 从 lock 文件加载注册表；文件不存在时返回空注册表（新项目）。
func Load(path string) (*Registry, error) {
	r := New()
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return r, nil
		}
		return nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) != 2 {
			return nil, fmt.Errorf("msgid.lock:%d: invalid line %q", lineNo, line)
		}
		id, err := strconv.ParseInt(parts[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("msgid.lock:%d: bad id %q", lineNo, parts[0])
		}
		name := parts[1]
		if _, dup := r.byID[int32(id)]; dup {
			return nil, fmt.Errorf("msgid.lock:%d: duplicate id %d", lineNo, id)
		}
		if _, dup := r.byName[name]; dup {
			return nil, fmt.Errorf("msgid.lock:%d: duplicate name %q", lineNo, name)
		}
		r.byID[int32(id)] = name
		r.byName[name] = int32(id)
		if int32(id) >= r.next {
			r.next = int32(id) + 1
		}
	}
	return r, sc.Err()
}

// Allocate 分配消息号：name 已存在则返回已有号（幂等），否则分配新号。
func (r *Registry) Allocate(name string) int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id, ok := r.byName[name]; ok {
		return id
	}
	for {
		if _, used := r.byID[r.next]; !used {
			break
		}
		r.next++
	}
	id := r.next
	r.next++
	r.byName[name] = id
	r.byID[id] = name
	return id
}

// Lookup 按名字查消息号。
func (r *Registry) Lookup(name string) (int32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byName[name]
	return id, ok
}

// Name 按消息号查名字。
func (r *Registry) Name(id int32) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	name, ok := r.byID[id]
	return name, ok
}

// Len 返回已分配数量。
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byID)
}

// Save 持久化到 lock 文件（按消息号升序，稳定输出）。
func (r *Registry) Save(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	ids := make([]int, 0, len(r.byID))
	for id := range r.byID {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)

	var sb strings.Builder
	sb.WriteString("# msgid lock file - 已分配号永不回收，仅追加\n")
	for _, id := range ids {
		sb.WriteString(strconv.Itoa(id))
		sb.WriteByte(' ')
		sb.WriteString(r.byID[int32(id)])
		sb.WriteByte('\n')
	}
	return os.WriteFile(path, []byte(sb.String()), 0o644)
}
