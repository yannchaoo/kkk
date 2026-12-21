// Package app 是配置驱动的启动装配层：读 node.yaml → 初始化组件 → 按配置创建并注册服务
// → 启动路由与组件 → 统一优雅停机（spec §10）。
//
// 业务只需为每个服务名注册一个 Spawn 工厂；服务如何构造（gate/game/...）由业务决定，
// 框架负责生命周期编排。
package app

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/kkk/gameserver/components/etcd"
	"github.com/kkk/gameserver/components/gametab"
	"github.com/kkk/gameserver/components/mongo"
	"github.com/kkk/gameserver/components/mysql"
	"github.com/kkk/gameserver/components/redis"
	"github.com/kkk/gameserver/framework/broadcast"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/container"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/metrics"
	"github.com/kkk/gameserver/framework/router"
	"github.com/kkk/gameserver/framework/rpc"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/framework/timer"
	"github.com/kkk/gameserver/framework/transport"
)

// Spawn 服务工厂：根据配置创建一个服务实例，并可选返回一个额外对象（如 *gate.Gate
// 需要额外 Start/Stop），通过 App.Extra(name) 取回。
type Spawn func(cfg *config.ServiceConfig, world *config.WorldConfig, a *App) (*service.Service, any, error)

// Options 装配选项。
type Options struct {
	ConfigPath string
	Spawn      map[string]Spawn
	// Discovery 为 nil 时：配置含 etcd 组件则用 etcd 发现，否则用内存实现。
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

	ctx         context.Context
	disc        discovery.Discovery
	discOwned   bool // discovery 由 app 创建（需负责关闭）
	sched       *timer.Scheduler
	cancel      context.CancelFunc
	configStop  func()
	watchMu     sync.Mutex
	watchCancel context.CancelFunc // 当前 watch_worlds 监听的取消函数（热重载时重建）
	services    []*service.Service
	extras      map[string]any
}

// Run 装配并启动应用。
func Run(opts Options) (*App, error) {
	cfg, err := config.Load(opts.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("app: load config: %w", err)
	}

	// 1. 基础设施组件：先 Init + Start，让 etcd client 就绪。
	cont := container.New()
	var etcdComp *etcd.Etcd
	if !opts.SkipInfra {
		etcdComp, err = loadComponents(cfg, cont)
		if err != nil {
			return nil, err
		}
		if err := cont.Init(); err != nil {
			return nil, fmt.Errorf("app: init components: %w", err)
		}
		if err := cont.Start(); err != nil {
			return nil, fmt.Errorf("app: start components: %w", err)
		}
		// etcd 信号接线：etcd client 启动后，gametab 监听 /gametab/signal 触发热更。
		if cfg.Gametab.EtcdSignal && etcdComp != nil && etcdComp.Client() != nil {
			if comp, ok := cont.GetComponent("gametab"); ok {
				if gt, ok := comp.(*gametab.Gametab); ok {
					gt.EnableEtcdSignal(etcdComp.Client(), gametab.DefaultSignalKey)
				}
			}
		}
	}

	// 2. 服务发现：显式传入优先；否则含 etcd 则用 etcd，否则内存。
	disc := opts.Discovery
	discOwned := false
	if disc == nil {
		if etcdComp != nil && etcdComp.Client() != nil {
			d, err := etcd.NewDiscovery(etcdComp.Client())
			if err != nil {
				_ = cont.Stop()
				return nil, fmt.Errorf("app: etcd discovery: %w", err)
			}
			disc = d
		} else {
			disc = discovery.NewMemory()
		}
		discOwned = true
	}

	// 3. 传输。
	trans := opts.Transport
	if trans == nil {
		trans = transport.NewGRPC()
	}

	// 4. 路由 / 调用 / 广播。
	r := router.New(cfg.Process.ID, cfg.Process.GRPCAddr, disc, trans)
	r.SetBroadcastCenter(cfg.Broadcast.CenterAddr) // 空 = 直接 fanout；非空 = 中心统一转发
	mgr := rpc.NewManager(r)
	bc := broadcast.New(r)

	a := &App{
		Cfg:       cfg,
		Container: cont,
		Router:    r,
		RPC:       mgr,
		Broadcast: bc,
		disc:      disc,
		discOwned: discOwned,
		extras:    make(map[string]any),
	}

	// 生命周期 ctx（timer 等后台任务的取消源）。
	ctx, cancel := context.WithCancel(context.Background())
	a.cancel = cancel
	a.ctx = ctx

	// 内存定时调度器（支持未来某刻触发 / 固定间隔 / 每日某点）。
	a.sched = timer.NewScheduler(func(t *timer.Timer) {
		_ = mgr.Send(t.Target, t.Op, t.UID, t.Params)
	})

	// 5. 按配置创建并注册服务。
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
				a.rollback()
				return nil, fmt.Errorf("app: spawn %q: %w", sc.Name, err)
			}
			if err := r.Register(svc, w.ID); err != nil {
				a.rollback()
				return nil, fmt.Errorf("app: register %q: %w", sc.Name, err)
			}
			a.services = append(a.services, svc)
			if extra != nil {
				a.extras[sc.Name] = extra
			}
		}
	}

	// 6. 启动路由（transport 监听）。
	if err := r.Start(); err != nil {
		a.rollback()
		return nil, fmt.Errorf("app: start router: %w", err)
	}

	// 7. 启动定时调度器与 metrics 端点。
	go a.sched.Run(ctx)

	// 8. 跨 world 发现：按 world.watch_worlds 监听其他 world 的服务变更（配置热更后重建）。
	a.applyWatchWorlds(cfg)
	if cfg.Metrics.Addr != "" {
		go serveMetrics(cfg.Metrics.Addr)
	}

	// 9. 配置热加载：文件变化后重新解析，成功则原子替换 a.Cfg，并重建 watch_worlds 监听。
	if opts.ConfigPath != "" {
		stop, werr := config.Watch(opts.ConfigPath, func(newCfg *config.NodeConfig) {
			a.Cfg = newCfg
			a.applyWatchWorlds(newCfg)
			log.Info.Printf("app: config reloaded (process=%s, worlds=%d)", newCfg.Process.Name, len(newCfg.Worlds))
		})
		if werr != nil {
			log.Warn.Printf("app: config watch: %v", werr)
		} else {
			a.configStop = stop
		}
	}

	log.Info.Printf("app: %q started (%d services, discovery=%T)", cfg.Process.Name, len(a.services), disc)
	return a, nil
}

// applyWatchWorlds 按配置重建跨 world 发现监听：先取消旧监听，再按新的
// world.watch_worlds 重新订阅（配置热更后热生效，spec §9 / §14.7）。
func (a *App) applyWatchWorlds(cfg *config.NodeConfig) {
	a.watchMu.Lock()
	defer a.watchMu.Unlock()

	if a.watchCancel != nil {
		a.watchCancel()
		a.watchCancel = nil
	}
	if a.ctx == nil || a.ctx.Err() != nil {
		return
	}
	wctx, cancel := context.WithCancel(a.ctx)
	started := 0
	for i := range cfg.Worlds {
		worlds := cfg.Worlds[i].WatchWorlds
		if len(worlds) == 0 {
			continue
		}
		if err := a.disc.WatchWorlds(wctx, worlds, func(ev discovery.WorldEvent) {
			log.Info.Printf("discovery: world %d service %d(%s) added=%v",
				ev.World, ev.Info.ID, ev.Info.Name, ev.Added)
		}); err != nil {
			log.Warn.Printf("app: watch worlds %v: %v", worlds, err)
			continue
		}
		started++
	}
	if started > 0 {
		a.watchCancel = cancel
	} else {
		cancel()
	}
}

// Extra 返回某服务的额外对象（Spawn 的第二返回值）。
func (a *App) Extra(name string) any { return a.extras[name] }

// Discovery 返回当前使用的服务发现实现。
func (a *App) Discovery() discovery.Discovery { return a.disc }

// Stop 优雅停机：先停路由（注销发现 + 逆序停服务 + 关传输）→ 关闭自建发现 → 停组件。
// 业务侧若有额外资源（如 gate 的 network server），应在调用本方法前先停。
func (a *App) Stop() {
	if a.cancel != nil {
		a.cancel() // 先停后台任务（scheduler）
	}
	if a.configStop != nil {
		a.configStop()
	}
	a.watchMu.Lock()
	if a.watchCancel != nil {
		a.watchCancel()
		a.watchCancel = nil
	}
	a.watchMu.Unlock()
	if a.sched != nil {
		a.sched.Stop()
	}
	a.Router.Stop()
	if a.discOwned {
		if c, ok := a.disc.(interface{ Close() error }); ok {
			if err := c.Close(); err != nil {
				log.Warn.Printf("app: close discovery: %v", err)
			}
		}
	}
	if err := a.Container.Stop(); err != nil {
		log.Error.Printf("app: stop components: %v", err)
	}
	log.Info.Printf("app: stopped")
}

// rollback 装配中途失败时的回滚。
func (a *App) rollback() {
	if a.discOwned {
		if c, ok := a.disc.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	}
	_ = a.Container.Stop()
}

// loadComponents 按配置声明加载真实基础设施组件（log 无需实例，跳过）。
// 返回 etcd 组件（若有），供构造 etcd 服务发现。
func loadComponents(cfg *config.NodeConfig, cont *container.Container) (*etcd.Etcd, error) {
	var etcdComp *etcd.Etcd
	for _, name := range cfg.Components {
		switch name {
		case "log", "config", "broadcast", "metrics", "timer":
			// 内置组件（app 直接创建/管理），配置中声明即视为已加载，无需独立实例。
		case "mongo":
			if err := cont.Add(mongo.New(cfg.Mongo.URI, cfg.Mongo.Database)); err != nil {
				return nil, fmt.Errorf("app: add mongo: %w", err)
			}
		case "redis":
			if err := cont.Add(redis.New(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)); err != nil {
				return nil, fmt.Errorf("app: add redis: %w", err)
			}
		case "mysql":
			my := mysql.New(cfg.MySQL.DSN)
			if cfg.MySQL.MaxOpenConns > 0 {
				my.MaxOpenConns = cfg.MySQL.MaxOpenConns
			}
			if cfg.MySQL.MaxIdleConns > 0 {
				my.MaxIdleConns = cfg.MySQL.MaxIdleConns
			}
			if d := parseDuration(cfg.MySQL.ConnMaxLifetime); d > 0 {
				my.ConnMaxLifetime = d
			}
			if err := cont.Add(my); err != nil {
				return nil, fmt.Errorf("app: add mysql: %w", err)
			}
		case "etcd":
			etcdComp = etcd.New(cfg.Etcd.Endpoints)
			if d := parseDuration(cfg.Etcd.DialTimeout); d > 0 {
				etcdComp.DialTimeout = d
			}
			if err := cont.Add(etcdComp); err != nil {
				return nil, fmt.Errorf("app: add etcd: %w", err)
			}
		case "gametab":
			gt := gametab.New(cfg.Gametab.Dir, nil)
			gt.SetFSWatch(cfg.Gametab.Watch)
			if err := cont.Add(gt); err != nil {
				return nil, fmt.Errorf("app: add gametab: %w", err)
			}
		default:
			return nil, fmt.Errorf("app: unknown component %q", name)
		}
	}
	return etcdComp, nil
}

// serveMetrics 启动 /metrics HTTP 端点。
func serveMetrics(addr string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	log.Info.Printf("app: metrics on %s/metrics", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Error.Printf("app: metrics server: %v", err)
	}
}

func parseDuration(s string) time.Duration {
	if s == "" {
		return 0
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0
	}
	return d
}
