// Package app 是配置驱动的启动装配层：读 node.yaml → 初始化组件 → 按配置创建并注册服务
// → 启动路由与组件 → 统一优雅停机（spec §10）。
//
// 业务只需为每个服务名注册一个 Spawn 工厂；服务如何构造（gate/game/...）由业务决定，
// 框架负责生命周期编排。
package app

import (
	"fmt"

	"github.com/kkk/gameserver/components/etcd"
	"github.com/kkk/gameserver/components/gametab"
	"github.com/kkk/gameserver/components/mongo"
	"github.com/kkk/gameserver/components/redis"
	"github.com/kkk/gameserver/framework/broadcast"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/container"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/transport"
)

// Spawn 服务工厂：根据配置创建一个服务实例，并可选返回一个额外对象（如 *gate.Gate
// 需要额外 Start/Stop），通过 App.Extra(name) 取回。
type Spawn func(cfg *config.ServiceConfig, world *config.WorldConfig, a *App) (*service.Service, any, error)

// Options 装配选项。
type Options struct {
	ConfigPath string
	Spawn      map[string]Spawn
	// Discovery 为 nil 时用内存实现；也可传入基于 etcd 的实现。
	Discovery discovery.Discovery
	// Transport 为 nil 时用 gRPC。
	Transport transport.Transport
	// SkipInfra 为 true 时不加载基础设施组件（demo/测试用，避免连真实 mongo/redis/etcd）。
	SkipInfra bool
}

// App 装配完成的应用。
type App struct {
	Cfg       *config.NodeConfig
	Container *container.Container
	Router    *router.Router
	RPC       *rpc.Manager
	Broadcast *broadcast.Broadcaster

	services []*service.Service
	extras   map[string]any
}

// Run 装配并启动应用。
func Run(opts Options) (*App, error) {
	cfg, err := config.Load(opts.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("app: load config: %w", err)
	}

	// 1. 基础设施组件。
	cont := container.New()
	if !opts.SkipInfra {
		if err := loadComponents(cfg, cont); err != nil {
			return nil, err
		}
		if err := cont.Init(); err != nil {
			return nil, fmt.Errorf("app: init components: %w", err)
		}
	}

	// 2. 发现与传输。
	disc := opts.Discovery
	if disc == nil {
		disc = discovery.NewMemory()
	}
	trans := opts.Transport
	if trans == nil {
		trans = transport.NewGRPC()
	}

	// 3. 路由 / 调用 / 广播。
	r := router.New(cfg.Process.ID, cfg.Process.GRPCAddr, disc, trans)
	mgr := rpc.NewManager(r)
	bc := broadcast.New(r)

	a := &App{
		Cfg:       cfg,
		Container: cont,
		Router:    r,
		RPC:       mgr,
		Broadcast: bc,
		extras:    make(map[string]any),
	}

	// 4. 按配置创建并注册服务。
	for wi := range cfg.Worlds {
		w := &cfg.Worlds[wi]
		for si := range w.Services {
			sc := &w.Services[si]
			spawn, ok := opts.Spawn[sc.Name]
			if !ok {
				log.Warn.Printf("app: skip service %q (no spawn registered)", sc.Name)
				continue
			}
			svc, extra, err := spawn(sc, w, a)
			if err != nil {
				return nil, fmt.Errorf("app: spawn %q: %w", sc.Name, err)
			}
			if err := r.Register(svc, w.ID); err != nil {
				return nil, fmt.Errorf("app: register %q: %w", sc.Name, err)
			}
			a.services = append(a.services, svc)
			if extra != nil {
				a.extras[sc.Name] = extra
			}
		}
	}

	// 5. 启动组件与传输。
	if err := cont.Start(); err != nil {
		return nil, fmt.Errorf("app: start components: %w", err)
	}
	if err := r.Start(); err != nil {
		return nil, fmt.Errorf("app: start router: %w", err)
	}

	log.Info.Printf("app: %q started (%d services)", cfg.Process.Name, len(a.services))
	return a, nil
}

// Extra 返回某服务的额外对象（Spawn 的第二返回值）。
func (a *App) Extra(name string) any { return a.extras[name] }

// Stop 优雅停机：先停路由（注销发现 + 逆序停服务 + 关传输），再停组件。
// 业务侧若有额外资源（如 gate 的 network server），应在调用本方法前先停。
func (a *App) Stop() {
	a.Router.Stop()
	if err := a.Container.Stop(); err != nil {
		log.Error.Printf("app: stop components: %v", err)
	}
	log.Info.Printf("app: stopped")
}

// loadComponents 按配置声明加载真实基础设施组件（log 无需实例，跳过）。
func loadComponents(cfg *config.NodeConfig, cont *container.Container) error {
	for _, name := range cfg.Components {
		var err error
		switch name {
		case "log":
			// 无组件实例
		case "mongo":
			err = cont.Add(mongo.New(cfg.Mongo.URI, cfg.Mongo.Database))
		case "redis":
			err = cont.Add(redis.New(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB))
		case "etcd":
			err = cont.Add(etcd.New(cfg.Etcd.Endpoints))
		case "gametab":
			err = cont.Add(gametab.New(cfg.Gametab.Dir, nil))
		default:
			return fmt.Errorf("app: unknown component %q", name)
		}
		if err != nil {
			return fmt.Errorf("app: add component %q: %w", name, err)
		}
	}
	return nil
}
