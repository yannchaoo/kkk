package service

import (
	"fmt"

	"github.com/kkk/gameserver/framework/log"
)

// AsyncCall 泛型异步任务（spec §5.2 / 设计文档附录 C）：
//
// 把慢 IO（DB/Redis 等不允许阻塞 dispatch 协程的操作）放到后台协程执行；
// work 完成后把回调作为 SourceCallback 消息重新投入本服务 mailbox，
// 回调在 dispatch 协程串行执行——业务状态修改仍然只发生在 dispatch 协程。
//
// 用法（handler 内）：
//
//	service.AsyncCall(ctx, func() (int64, error) {
//	    return repo.LoadGold(ctx2, uid)
//	}, func(gold int64, err error) {
//	    // 回到 dispatch 协程执行
//	    ...
//	})
func AsyncCall[T any](ctx *Context, work func() (T, error), cb func(T, error)) {
	svc := ctx.Service()
	go func() {
		var (
			v   T
			err error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("async work panic: %v", r)
				}
			}()
			v, err = work()
		}()
		if e := svc.PostCallback(func() { cb(v, err) }); e != nil {
			log.Warn.Printf("service %s: async callback dropped: %v", svc.Name(), e)
		}
	}()
}
