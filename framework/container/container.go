// Package container 实现基础设施组件容器（spec §4.1）。
//
// 组件按 Add 顺序 Init → Start，退出时逆序 Stop；依赖通过 Context.GetComponent
// 获取，OnInit 阶段做缺失检查。M1 不实现自动依赖拓扑排序，依赖顺序由声明顺序保证
//（与设计文档"按配置顺序加载"一致）。
package container

import (
	"fmt"
	"sync"

	"github.com/kkk/gameserver/framework/log"
)

// Context 组件生命周期上下文，提供依赖查找。
type Context struct {
	c *Container
}

// GetComponent 按名字获取组件（仅能查到已注册组件）。
func (ctx *Context) GetComponent(name string) (Component, bool) {
	return ctx.c.get(name)
}

// Component 基础设施组件接口。
type Component interface {
	// Name 组件名（唯一标识）。
	Name() string
	// OnInit 读取配置、注入依赖、做缺失检查。
	OnInit(ctx *Context) error
	// OnStart 建立连接、启动监听。
	OnStart(ctx *Context) error
	// OnStop 优雅关闭。
	OnStop(ctx *Context) error
}

// Container 组件容器。
type Container struct {
	mu         sync.Mutex
	components []Component
	byName     map[string]Component
	initialized map[string]bool
	started    bool
}

// New 创建空容器。
func New() *Container {
	return &Container{
		byName:      make(map[string]Component),
		initialized: make(map[string]bool),
	}
}

// GetComponent 按名字获取已注册组件。
func (c *Container) GetComponent(name string) (Component, bool) { return c.get(name) }

// Add 注册组件（按顺序）。同名组件重复注册返回错误。
func (c *Container) Add(comp Component) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.byName[comp.Name()]; exists {
		return fmt.Errorf("component %q already registered", comp.Name())
	}
	c.components = append(c.components, comp)
	c.byName[comp.Name()] = comp
	return nil
}

// Init 依次调用各组件 OnInit。
func (c *Container) Init() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, comp := range c.components {
		ctx := &Context{c: c}
		if err := comp.OnInit(ctx); err != nil {
			return fmt.Errorf("component %q OnInit: %w", comp.Name(), err)
		}
		c.initialized[comp.Name()] = true
		log.Info.Printf("component %q initialized", comp.Name())
	}
	return nil
}

// Start 依次调用各组件 OnStart。
func (c *Container) Start() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, comp := range c.components {
		ctx := &Context{c: c}
		if err := comp.OnStart(ctx); err != nil {
			return fmt.Errorf("component %q OnStart: %w", comp.Name(), err)
		}
	}
	c.started = true
	return nil
}

// Stop 逆序调用各组件 OnStop。
func (c *Container) Stop() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.components) - 1; i >= 0; i-- {
		comp := c.components[i]
		ctx := &Context{c: c}
		if err := comp.OnStop(ctx); err != nil {
			log.Error.Printf("component %q OnStop: %v", comp.Name(), err)
		}
	}
	c.started = false
	return nil
}

func (c *Container) get(name string) (Component, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	comp, ok := c.byName[name]
	return comp, ok
}
