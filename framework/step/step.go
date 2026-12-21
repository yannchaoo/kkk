// Package step 实现顺序异步流程编排（设计文档附录 C）：
// 多步"查库 → 校验 → 写库 → 回包"用链式编排消除回调嵌套。
//
// 语义约定：
//   - Run 应在所属 Service 的 dispatch 协程中调用；同步步骤（Then）也在 dispatch 协程执行；
//   - 异步步骤（ThenAsync）可把慢 IO 放到后台协程，完成后调用 done(err)——
//     框架会把后续续作通过 PostCallback 重新投入 mailbox，回到 dispatch 协程执行，
//     从而保证业务状态修改始终串行（spec §4.3、§5.2）；
//   - 任一步返回错误：停止后续步骤，执行 OnFail（在 dispatch 协程执行）。
package step

import (
	"fmt"
	"sync"

	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/service"
)

// State 步骤间共享状态（在 dispatch 协程内读写，无需加锁）。
type State struct {
	// Ctx 链所属的业务上下文（可选：仅当链从 handler 内启动时非 nil）。
	Ctx  *service.Context
	data map[string]any
}

// Set 写入一个步骤间共享值。
func (s *State) Set(key string, v any) {
	if s.data == nil {
		s.data = make(map[string]any)
	}
	s.data[key] = v
}

// Get 读取步骤间共享值。
func (s *State) Get(key string) (any, bool) {
	v, ok := s.data[key]
	return v, ok
}

type stepFunc struct {
	sync func(*State) error
	async func(*State, func(error))
}

// Chain 顺序异步流程链。
type Chain struct {
	state  *State
	steps  []stepFunc
	onFail func(error)
	svc    *service.Service
}

// New 创建一条流程链。ctx 可为 nil（无 Context 场景只支持同步步骤，或由调用方保证续作回到 dispatch）。
func New(ctx *service.Context) *Chain {
	c := &Chain{state: &State{}}
	if ctx != nil {
		c.state.Ctx = ctx
		c.svc = ctx.Service()
	}
	return c
}

// State 返回链的共享状态（可在 Run 前预填输入参数，或 Run 后读取结果）。
func (c *Chain) State() *State { return c.state }

// Then 追加一个同步步骤（在 dispatch 协程执行）。
func (c *Chain) Then(fn func(*State) error) *Chain {
	c.steps = append(c.steps, stepFunc{sync: fn})
	return c
}

// ThenAsync 追加一个异步步骤：fn 可拉起后台协程做慢 IO，完成后必须调用 done(err)；
// done 可从任意协程调用，后续步骤会自动回到 dispatch 协程继续执行。
func (c *Chain) ThenAsync(fn func(*State, func(error))) *Chain {
	c.steps = append(c.steps, stepFunc{async: fn})
	return c
}

// OnFail 设置失败处理（在 dispatch 协程执行）。未设置时仅记录 error 日志。
func (c *Chain) OnFail(fn func(error)) *Chain {
	c.onFail = fn
	return c
}

// Run 从第一步开始执行（应在 dispatch 协程内调用）。
func (c *Chain) Run() {
	c.next(0, nil)
}

// next 执行第 i 步；err != nil 表示上游失败。
func (c *Chain) next(i int, err error) {
	if err != nil {
		c.fail(err)
		return
	}
	if i >= len(c.steps) {
		return
	}
	st := c.steps[i]
	if st.sync != nil {
		if e := callSync(st.sync, c.state); e != nil {
			c.fail(e)
			return
		}
		c.next(i+1, nil)
		return
	}
	if st.async != nil {
		var once sync.Once
		callAsync(st.async, c.state, func(e error) {
			once.Do(func() {
				// 已在 dispatch 协程（异步步骤同步调用 done）→ 直接续作；
				// 否则通过 PostCallback 回到 dispatch 协程续作（保持串行）。
				if service.IsDispatchGoroutine() || c.svc == nil {
					c.next(i+1, e)
					return
				}
				if perr := c.svc.PostCallback(func() { c.next(i+1, e) }); perr != nil {
					log.Error.Printf("step: post continuation failed: %v", perr)
				}
			})
		})
	}
}

func (c *Chain) fail(err error) {
	if c.onFail != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Error.Printf("step: OnFail panic: %v", r)
				}
			}()
			c.onFail(err)
		}()
		return
	}
	log.Error.Printf("step: chain failed: %v", err)
}

func callSync(fn func(*State) error, st *State) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("step panic: %v", r)
		}
	}()
	return fn(st)
}

func callAsync(fn func(*State, func(error)), st *State, done func(error)) {
	defer func() {
		if r := recover(); r != nil {
			done(fmt.Errorf("step async panic: %v", r))
		}
	}()
	fn(st, done)
}
