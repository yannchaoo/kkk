// Package config 定义并加载 node.yaml 节点配置（spec §10）。
package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// NodeConfig 一个进程的节点配置。
type NodeConfig struct {
	Process    ProcessConfig `yaml:"process"`
	Components []string      `yaml:"components"`
	Worlds     []WorldConfig `yaml:"worlds"`
	Etcd       EtcdConfig    `yaml:"etcd"`
	Mongo      MongoConfig   `yaml:"mongo"`
	Redis      RedisConfig   `yaml:"redis"`
	MySQL      MySQLConfig   `yaml:"mysql"`
	Gametab    GametabConfig `yaml:"gametab"`
	Metrics    MetricsConfig `yaml:"metrics"`
	Broadcast  BroadcastConfig `yaml:"broadcast"`
}

// BroadcastConfig 频道广播配置（spec §5.6）。
type BroadcastConfig struct {
	// CenterAddr 广播中心地址（对应 center 进程的 process.grpc_addr）。
	// 空 = 未部署 center，各进程直接 fanout；填本进程地址 = 本进程是中心；
	// 填其他进程地址 = 广播先发给中心，由中心统一转发。
	CenterAddr string `yaml:"center_addr"`
}

// MetricsConfig prometheus 指标端点配置。
type MetricsConfig struct {
	Addr string `yaml:"addr"` // /metrics 监听地址，空则不启用
}

// ProcessConfig 进程级配置。
type ProcessConfig struct {
	Name     string `yaml:"name"`
	ID       uint64 `yaml:"id"`        // 进程代表 ID（router selfID）
	GRPCAddr string `yaml:"grpc_addr"` // 跨进程 gRPC 监听地址
}

// WorldConfig 一个 world 的服务编排。
type WorldConfig struct {
	ID          int64           `yaml:"id"`
	WatchWorlds []int64         `yaml:"watch_worlds"`
	Services    []ServiceConfig `yaml:"services"`
}

// ServiceConfig 一个服务实例配置。
type ServiceConfig struct {
	ID           uint64            `yaml:"id"`
	Name         string            `yaml:"name"`
	Listen       map[string]string `yaml:"listen"`
	MailboxSize  int               `yaml:"mailbox_size"`
	Shards       int               `yaml:"shards"` // dispatch 分片数（默认 1）
	SessionTTL   string            `yaml:"session_ttl"`
	ReplayBuffer int               `yaml:"replay_buffer"`
	// Requires 该服务依赖的基础设施组件名；缺组件在启动校验期 fail-fast（spec §10）。
	Requires []string `yaml:"requires"`
}

// knownComponents 可声明的组件名集合：log/mongo/redis/mysql/etcd/gametab 是容器加载的
// 基础设施组件；config/broadcast/metrics/timer 为 app 内置组件（无独立实例，声明即视为已加载）。
var knownComponents = map[string]bool{
	"log": true, "mongo": true, "redis": true, "mysql": true, "etcd": true, "gametab": true,
	"config": true, "broadcast": true, "metrics": true, "timer": true,
}

// EtcdConfig etcd 连接配置。
type EtcdConfig struct {
	Endpoints   []string `yaml:"endpoints"`
	DialTimeout string   `yaml:"dial_timeout"`
}

// MongoConfig mongo 连接配置。
type MongoConfig struct {
	URI      string `yaml:"uri"`
	Database string `yaml:"database"`
}

// RedisConfig redis 连接配置。
type RedisConfig struct {
	Addr     string `yaml:"addr"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

// MySQLConfig mysql 连接配置（可选）。
type MySQLConfig struct {
	DSN             string `yaml:"dsn"`
	MaxOpenConns    int    `yaml:"max_open_conns"`
	MaxIdleConns    int    `yaml:"max_idle_conns"`
	ConnMaxLifetime string `yaml:"conn_max_lifetime"`
}

// GametabConfig 策划配置组件。
type GametabConfig struct {
	Dir        string `yaml:"dir"`
	Watch      bool   `yaml:"watch"`
	EtcdSignal bool   `yaml:"etcd_signal"`
}

// Load 读取并解析 node.yaml，解析后做校验。
func Load(path string) (*NodeConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c NodeConfig
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate 校验配置：service_id 全局唯一、world id 非零、必填项存在。
// 撞号在启动期 fail-fast（spec §5.5）。
func (c *NodeConfig) Validate() error {
	if c.Process.GRPCAddr == "" {
		return fmt.Errorf("config: process.grpc_addr required")
	}
	for _, comp := range c.Components {
		if !knownComponents[comp] {
			return fmt.Errorf("config: unknown component %q", comp)
		}
	}
	seen := make(map[uint64]string)
	for _, w := range c.Worlds {
		if w.ID == 0 {
			return fmt.Errorf("config: world id must be non-zero")
		}
		for _, s := range w.Services {
			if s.ID == 0 {
				return fmt.Errorf("config: service id must be non-zero (world %d, %q)", w.ID, s.Name)
			}
			if s.Name == "" {
				return fmt.Errorf("config: service name empty (service_id %d)", s.ID)
			}
			if prev, dup := seen[s.ID]; dup {
				return fmt.Errorf("config: duplicate service_id %d (%q and %q)", s.ID, prev, s.Name)
			}
			seen[s.ID] = s.Name
			// 组件依赖 fail-fast：服务声明依赖的组件必须在 components 中加载（spec §10）。
			for _, req := range s.Requires {
				if !knownComponents[req] {
					return fmt.Errorf("config: service %q requires unknown component %q", s.Name, req)
				}
				if !c.HasComponent(req) {
					return fmt.Errorf("config: service %q (id %d) requires component %q not loaded", s.Name, s.ID, req)
				}
			}
		}
	}
	return nil
}

// FindService 按名字查本节点服务配置。
func (c *NodeConfig) FindService(name string) (*ServiceConfig, *WorldConfig, bool) {
	for i := range c.Worlds {
		w := &c.Worlds[i]
		for j := range w.Services {
			if w.Services[j].Name == name {
				return &w.Services[j], w, true
			}
		}
	}
	return nil, nil, false
}

// HasComponent 判断配置是否声明了某组件。
func (c *NodeConfig) HasComponent(name string) bool {
	for _, comp := range c.Components {
		if comp == name {
			return true
		}
	}
	return false
}
