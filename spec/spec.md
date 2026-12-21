# Go 游戏服务端框架 — 技术规格（Spec）

- 版本：v0.1（由设计文档 v0.11 提炼）
- 来源：`doc/game-server-design.md`（v0.11）
- 状态：待评审
- 用途：驱动框架实现与验收，是设计文档的**可执行压缩版**。任何实现偏离本 spec 或与设计文档冲突时，以设计文档为准，并回写修订本 spec。

---

## 1. 定位与目标

### 1.1 定位

**自研薄框架 + 组装成熟开源组件**：框架核心（container / actor 服务模型 / 路由 / 服务发现 / 广播 / 异步编排）自研，约 2500 行；网络、存储、配置、日志等全部组装成熟开源库。路线依据为对 due / mqant / pitaya 的代码级评估（设计文档附录 A）。

### 1.2 核心目标（需求 → 方案映射）

| 需求 | 方案 | 验收要点 |
| --- | --- | --- |
| 基础设施组件化 | Component 容器 + 生命周期 | 按配置加载组件，依赖注入 + 缺失检查 |
| 业务逻辑组件化 | Service 挂 Module，业务代码注册 | Module 接口声明导出方法，编译期校验 |
| 单进程多服务 | 进程 = 容器，服务 = 可配置实例 | 一份代码多份配置 = 不同角色进程 |
| 每服务一协程、业务串行 | Actor（mailbox + 单 dispatch 协程） | 无锁，任意来源消息统一入队 |
| 服务间 gRPC、同进程不走网络 | 路由层透明分发 | 同进程 channel 直投零序列化 |
| 断线重连 | Gate 会话保留 + token + 序号补发 | 默认同 gate，TTL 120s |
| etcd 服务发现 | lease 保活 + watch 本地路由表 | 扁平 `service_id → endpoint` |
| 跨服广播 | 框架内频道式广播 | 消息量 = 进程数 |
| 跨服玩法 | 跨服 = 普通 world | `watch_worlds` 白名单发现 + service_id 寻址 |
| MongoDB 主存储 | mongo-driver 封装标准组件 | 逐组件分表 |
| 策划配置热更 | 自研 JSON 表 + 内存表 + fsnotify | 原子切换、失败保留旧表 |

### 1.3 非目标

- 代码级热更新（代码走滚动重启）。
- 框架级"跨服"设施（域、分组、编组、管理后台）——全部下沉为普通 world。
- 隐式负载均衡 / 哈希分流——目标实例由业务显式选择。
- 保证必达的广播——广播为尽力投递。
- `await` 式异步写法（Go 共享 dispatch 协程挂起代价大于收益）。

---

## 2. 术语表

| 术语 | 定义 |
| --- | --- |
| Process（进程） | 部署单元，一个 OS 进程，承载一个或多个 Service |
| Service（服务） | 进程内可配置启动的 Actor 实例（gate/game/scene/room…） |
| Module（模块） | 挂在 Service 下的业务逻辑单元，代码期注册 |
| Component（组件） | 基础设施组件（mongo/redis/etcd/gametab…），按配置加载 |
| Entity（实体） | 玩家实体，组件容器，由 game 服务持有 |
| dispatch 协程 | 每个 Service 唯一的业务协程，串行消费 mailbox |
| mailbox | Service 的业务消息队列（buffered channel，默认 8096） |
| service_id | 服务实例的全局唯一数字 ID（uint64），唯一寻址句柄 |
| world | 逻辑分区概念：单服是 world，跨服战场也是 world |
| WAL 流水 | 道具/货币操作流水，跨组件一致性与审计设施 |

---

## 3. 架构总览

### 3.1 三层模型

```
进程 Process
 ├─ Service 层：gate / game / scene / room …（每个 = 1 mailbox + 1 dispatch 协程）
 │    └─ Module（业务模块，挂载）
 ├─ Router 层：消息路由器（本进程 channel 直投 / 跨进程 gRPC，对业务透明）
 └─ Component 层：mongo / redis / etcd / gametab …（按需加载）
```

### 3.2 集群拓扑

- 客户端经 TCP/WebSocket/KCP 接入 gate。
- 进程间唯一通信方式为 gRPC；进程内服务间走 channel。
- 外部依赖：etcd（服务发现）、MongoDB（主存储）、Redis（缓存/锁/可选）。
- 容量基线：**单进程 2000 在线玩家**。

---

## 4. 核心抽象（接口规格）

### 4.1 Component 接口

```go
type Component interface {
    Name() string
    OnInit(ctx *Context) error   // 依赖注入、读取配置
    OnStart(ctx *Context) error  // 建立连接、启动监听
    OnStop(ctx *Context) error   // 优雅关闭（超时可控）
}
```

- 容器按配置顺序 Init → Start，退出信号后逆序 Stop。
- 依赖通过 `ctx.GetComponent("redis")` 获取，Init 阶段做依赖排序与缺失检查。
- 关闭时先将自身发现状态置 `hang`（不再接新流量），排空后断开。

### 4.2 基础设施组件清单

| 组件 | 开源选型 | 说明 |
| --- | --- | --- |
| config | yaml.v3 + fsnotify | YAML，支持热加载（`config.Watch`：fsnotify 监听 + 防抖 + 原子替换，解析失败保留旧配置） |
| log | 标准库 log（zap 可选后端） | 结构化日志；默认标准库，`log.SetupZap` 可切 zap |
| mysql | database/sql + go-sql-driver/mysql | 可选保留组件，默认不加载 |
| mongo | go.mongodb.org/mongo-driver | **主存储** |
| redis | redis/go-redis | 连接池、缓存、分布式锁 |
| etcd | go.etcd.io/etcd/client/v3 | 服务发现 + 可选配置中心 |
| rpc | google.golang.org/grpc | 跨进程传输 |
| metrics | prometheus/client_golang | 可选 |
| timer | 框架内置 | 投递回 mailbox 保证串行 |
| broadcast | 框架内置 | 频道广播 |
| gametab | 自研薄层（JSON 表） | 策划配置，fsnotify 热更 |

### 4.3 Service（Actor）模型

```go
type Service struct {
    name        string
    id          uint64            // service_id
    shards      int               // dispatch 分片数（默认 1）
    mailboxes   []chan *Message   // 每分片一个 mailbox（默认 8096/片）
    modules     []Module
    handlers    map[int32]Handler
    invoker     Invoker           // 服务间调用（由 rpc.Manager 注入）
}
```

- 启动：创建分片 mailbox → 启动 `shards` 个 dispatch 协程 → 向进程内路由表注册。
- **分片语义**：`shards = 1`（默认）为单协程串行；`shards = N` 时按 `uid % N` 路由到固定分片，同一 uid 仍串行无锁、不同 uid 并行。
- **异常隔离**：dispatch 循环对每条消息执行 `recover`——handler panic → 记日志（含 trace_id、消息号）→ Call 场景回 `ErrInternal` → 继续下一条。进程级致命错误（初始化失败）仍 fail-fast。

**mailbox 满的背压分级策略（满即非阻塞投递失败，按来源区分）：**

| 消息来源 | 满时行为 |
| --- | --- |
| 客户端上行（gate 转发） | 回错误码并断开该玩家连接 |
| 服务间 Call | 立即回调 `ErrBusy`，业务自行重试/降级 |
| 服务间 Send | 丢弃 + warn 日志 |
| 定时器/内部事件 | 丢弃 + error 日志 |
| AsyncCall 回调 | 不允许丢——阻塞工作协程直到投递成功（回压 worker 池） |

### 4.4 Module 接口与导出方法

```go
type Module interface {
    OnInit(s *service.Service) error
    OnDestroy() error
}
```

- **接口即导出清单**：可被远程调用的方法写在 `services/{svc}/modules/{mod}/api.go` 的接口里，编译期强制实现，未声明不导出。

```go
// services/game/modules/bag/api.go
type BagAPI interface {
    QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
    DropItem(ctx *service.Context, req *DropItemReq) (*DropItemResp, error)
}

// services/game/modules/bag/bag.go
func (m *BagModule) QueryItem(ctx *service.Context, req *QueryItemReq) (*QueryItemResp, error)
```

- **rpcgen 生成注册胶水**：扫描 `modules/*/api.go`，生成 `services/{svc}/gen/` 下的 `exports_gen.go`（路由常量 + `RegisterGame` 注册函数，handler 内 `decode`/`encode` + 请求对象池）、`routes_gen.go`、`client_gen.go`、`names_gen.go`。
- **服务装配（业务代码 / spawn 函数）**，模块名不入 yaml：

```go
svc := service.NewService("game", cfg.ID, service.WithShards(cfg.Shards))
gen.RegisterGame(svc, bag.NewBagModule(), user.NewUserModule(cfg.ID, secret))
```

- 模块名仅用于可读名（`game.bag.QueryItem`，见 `names_gen.go`）与日志/监控，**不参与寻址**。
- Module 所有 handler 在宿主 Service 的 dispatch 协程执行，天然串行。

### 4.5 Entity + 组件（轻充血）

- 玩家实体是组件容器：BagComp / AttrComp / QuestComp 等各为一组件。
- **轻充血约定**：组件可携带维护自身不变量的纯数据方法（如 `BagComp.AddItem`），两条军规——**不做 IO、不依赖其他组件**；跨组件编排放 Module。
- 组件间联动走**实体内事件总线**（如 `EquipChanged`），不出实体边界、不跨协程。
- 实体由 game 服务持有，所有访问在 dispatch 协程上，无锁。

### 4.6 Discovery 接口

```go
type Info struct {
    ID    uint64 // service_id，全局唯一
    Name  string // 服务名（gate/game/room/...）
    Addr  string // 跨进程地址 host:port
    World int64  // 所属 world ID
    State State  // StateOnline / StateHang / StateOffline
}

type WorldEvent struct {
    World int64
    Info  Info
    Added bool // true=新增/更新，false=移除
}

type Discovery interface {
    Register(info Info) error
    Deregister(id uint64) error
    Get(id uint64) (Info, bool)
    List() []Info
    ListWorld(world int64) []Info
    Instances(name string) []Info
    WatchWorlds(ctx context.Context, worlds []int64, fn func(WorldEvent)) error
}
```

- etcd 是其中一个实现（lease 10s 保活 + `/serviceids/` 与 `/worlds/` 事务双写 + watch 维护本地路由表），后续可替换 Consul/Nacos 不动框架其他部分。
- `WatchWorlds` 跨 world 发现：事件来自 watch `/worlds/` 前缀；`worlds` 为空监听全部。

### 4.7 network.Server / Conn 接口

```go
type Conn interface {
    Read() ([]byte, error)    // 读取一帧负载（阻塞）
    Write(data []byte) error  // 写入一帧（并发安全）
    Close() error
    RemoteAddr() string
}

type Server interface {
    Listen(addr string) error
    OnConnect(fn func(Conn))
    OnClose(fn func(Conn))
    Close() error
}
```

- 数据由上层循环调用 `Conn.Read()` 主动拉取（无 `OnMessage` 回调）；读空闲超时由 `idle` 参数控制。
- TCP（标准库 net + 4B 长度包头）、WebSocket（gorilla/websocket，一条 WS 二进制消息 = 一帧）、KCP（xtaci/kcp-go，复用长度包头）三实现，对上层产出完全一致的连接抽象。

---

## 5. 通信与寻址

### 5.1 统一消息信封 Envelope

```protobuf
message Envelope {
    uint64 src_id      = 1;   // 来源服务实例 ID
    uint64 dst_id      = 2;   // 目标服务实例 ID（广播为 0）
    int32  route       = 3;   // 消息号/方法号
    int64  seq         = 4;   // 请求序号（响应配对）
    int64  uid         = 5;   // 关联玩家
    bytes  payload     = 6;   // protobuf 序列化业务消息
    int32  reply_code  = 7;   // 响应错误码
    uint64 trace_id    = 8;   // 链路追踪 ID（gate 收到上行时生成，贯穿后续）
}

service Transport {
    rpc Deliver(Envelope) returns (Envelope);           // Call（请求-响应）
    rpc Push(Envelope) returns (google.protobuf.Empty); // Send（单向）
}
```

- 服务名**不上 wire**，仅显示用；寻址只有数字 service_id。

### 5.2 业务侧 API（异步回调，进程内/跨进程透明）

- 服务间调用**禁止阻塞**（会卡死 dispatch 协程），主 API 为异步回调，回调在调用方自己的 dispatch 协程执行。
- **client 粒度是服务不是模块**：rpcgen 把一个服务下所有模块接口聚合成一个 client，模块作分组字段；client 是无状态代理，`OnInit` 创建一次持有。

```go
m.game.To(player.gameID).Bag.QueryItem(req, func(resp *QueryItemResp, err error) { ... })
m.game.To(player.gameID).Mail.Query(req, cb)   // 同名方法由分组字段隔离
m.room.To(roomID).War.CastSkill(req, cb)       // 跨服目标同样是另一个 service_id
insts := m.scene.Instances()                    // 当前发现的实例 ID 列表
```

- 显式寻址：目标来自①响应带回的句柄、②`Instances()` 列举、③匹配/调度下发；框架不做隐式分流。
- 目标下线：路由表查无此 ID → 立即回调 `ErrInstanceGone`。
- **受管制阻塞变体 `SyncCall`**：仅限非 dispatch 协程，`petermattis/goid` 检测，dispatch 中调用即 panic。已实现：`service.IsDispatchGoroutine()` + `Invoker.SyncCall` / `rpc.Manager.SyncCall`（同步等待，超时返回 `CodeTimeout`）。
- **慢 IO 范式（附录 C）已实现**：`service.AsyncCall[T]` 把工作放后台协程、完成后经 `SourceCallback` 消息回到 dispatch 协程执行回调；多步流程用 `framework/step` 链（`Then` / `ThenAsync` / `OnFail` / `Run`），异步步骤的续作自动 `PostCallback` 回 dispatch 协程，保证状态修改串行。
- `Instances` 带 world 过滤参数（`Instances(name, world)`，world=0 表示全部），避免跨 world 同名服务混淆。

### 5.3 路由分发逻辑

```
stub.To(service_id).Module.Method(req, cb)
  → 封装 Envelope，cb 挂入 pending map（键=seq）
  → 查本地路由表：dst_id → 地址/所在进程
  → 本进程：投目标服务 mailbox（零序列化，传结构体指针）
    跨进程：gRPC client 发送（连接池复用）
  → 响应按 seq 配对，作为 Message 投回调用方 mailbox
```

- pending map 带超时清理，超时回调收到 `ErrTimeout`。

### 5.4 方法路由与消息号（代码生成）

- `service.module.method` 方法路由，业务不接触消息号。
- rpcgen 扫 `services/{service}/modules/*/api.go` 导出接口，生成四产物：消息号常量、按服务聚合的调用方 stub、`svc.Export` 注册胶水、可读名映射表。
- 消息号由中央注册表 `msgid.lock` 自动分配 + 全局查重，纳入版本库，**已分配号永不回收**。
- 方法号唯一性单位是「导出接口.方法」；wire 格式仍为 int32。
- 客户端上行不走方法路由，仍用消息号（与 rpcgen 共用注册表）。

### 5.5 service_id（全局唯一数字）

- uint64，所有寻址唯一句柄。**配置规划 + etcd 事务占位**（不走框架分配器）。
- 号段约定（非强制）：`service_id = worldID × 1,000,000 + 服务序号`。
- 全局唯一保证：注册时 `Txn: if notExists("/serviceids/{service_id}") then put ...`，撞号 → 事务失败 → 启动 fail-fast。

### 5.6 框架内广播（频道式）

- 频道 = 字符串 ID（`chat.world`、`guild.1001`、`cross.room.88`）。
- 订阅关系各进程本地维护，不全局同步。
- 消息量 = 进程数（一条广播每进程一份，本地扇出）。
- 发起方任意；未部署 center 时路由层向所有注册进程 fanout，部署 center 时统一转发。
- **center 模式已实现**：`broadcast.center_addr` 配置——空 = 未部署 center，各进程直接 fanout（按 addr 去重，消息量 = 进程数）；等于本进程 `grpc_addr` = 本进程是广播中心；填其他进程地址 = 发布时只发给 center，center 本地 fanout 后统一转发给除来源外的其余进程（不回送来源，避免重复投递）。来源通过 `SrcID → discovery.Addr` 识别。
- 尽力投递，不保证必达（可靠/有序广播不提供，需要时用 Call/Push 替代，见 §14.4）。

---

## 6. 服务发现（etcd）

### 6.1 key 布局

```
/worlds/{worldID}/services/{serviceName}/{processName} → {"sid","addr","state"}
/worlds/{worldID}/gates/{processName}                  → {"sid","addr","client_addr"}
/serviceids/{service_id}                               → {"world","name","addr","state"}
```

- 框架只有 world 一个概念，跨服也是 world，注册结构同构。
- 每 key 附 lease（TTL 10s，KeepAlive 续租）；宕机 → lease 过期 → 记录与占位一并删除。
- 优雅停机：state → `hang` → 排空 → 注销。

### 6.2 路由表

- watch 清单 = 本进程承载每个 world 前缀 + 各 world `watch_worlds` 前缀 + 全局 `/serviceids/`。
- 增量维护扁平路由表 `service_id → {addr, world, name, state}`（service_id 全局唯一使其成立）。
- 调未 watch 的 world 服务 → 查无 ID → `ErrInstanceGone` fail-fast。

---

## 7. 数据模型（MongoDB 主存储）

### 7.1 逐组件分表（组件 → 集合映射）

- 每个需持久化组件映射一个集合（bag / wallet / quest / mail…），按 `uid` 索引。
- **不是所有组件都落库**：战斗 buff、场景位置等运行时组件不注册存储映射。
- 收益：写放大最小、按需加载、单文档有界；代价：跨组件写非单文档原子（由 WAL 保证）。

### 7.2 写路径

- 业务改内存态 → 组件标脏 → `AsyncCall` 批量异步落库（定时刷 + 下线刷 + 关键操作即时刷），不阻塞 dispatch 协程。

### 7.3 跨组件一致性（WAL 流水 + 幂等重放 + 对账修复）

```
① 写流水 {op_id, type, params, status:init}
② flush 相关组件文档
③ 批量更新流水 status=applied
崩溃在 ①② 之间 → 修复 job 补平
```

两条军规：

1. **流水先于业务数据落库，记录"操作语义"（op type + params）而非结果**。
2. **操作语义幂等**：重放先查已处理标记（如 `mail.claimed`），扣货币用条件更新（`{gold:{$gte:n}}`）。

- 修复 job：扫 `status=init` 超时流水 → 重放 → 补平；流水集合 append-only，按天分片归档。
- 原则：**多发可接受（对账可查），少发绝不允许**（永远先落实玩家得利侧）。
- 流水同时是审计/客服查证设施（一物两用）。

### 7.4 实体生命周期

- 登录：核心组件加载走 `player.Manager.Load`（singleflight 合并同一 uid 并发加载，`repo.Load(ctx, uid, coreComponents)` 批量读核心组件）+ `GetLoaded` 对未加载实体返回 `ErrNotLoaded`（不静默重载）。
- 非核心组件（邮件/战报）懒加载：`entity.LoadComponent(ctx, name)` 首次访问时经 loader 从存储恢复并缓存。
- 离线/闲置：脏组件刷库后由 `EvictIdle`/`RunEvictor` 驱逐（先落库再移除）。
- **跨服冻结（`in_cross`）已实现**：`player.EnterCross` 生成已加载组件的只读快照（`CrossSnapshot{uid, components}` JSON）并标记实体冻结；冻结期间 `AddGold` 等写操作、`Flush`、`Unload` 返回 `ErrInCross`，`EvictIdle` 跳过该实体；结算回传后 `ExitCross` 解冻，再由本服唯一写点走 WAL 落库发奖。快照随 `match.Enqueue` 带给跨服，room 只操作快照不写本服库。

### 7.5 定时调度（内存，非持久化）

- 框架内置 `timer.Scheduler`：内存最小堆 + 单调度循环，**任务不落库**。
- 支持两类语义：
  - **一次性**：在指定未来时刻触发一次（`At`）；
  - **周期性**：按固定间隔触发（`Every`），或每日固定时刻触发（`DailyAt(hour, minute)`，即"每日 h 点触发、间隔 24h"，首次为下一个该时刻）。
- 触发投递回目标服务 mailbox（`rpc.Send`），op 需幂等（调度可能因 GC/负载略有延迟）。
- **不跨进程重启存活**：进程重启后内存任务失效。需要跨重启的定时业务（每日重置、活动周期）应改为"可重算"——把 `next_at` 持久化到业务数据，进程启动时按当前时间重算下次触发点再重新注册。
- 全服事件如需严格单次执行，由业务先用 `components/etcd.RunWithLeader`（campaign + lease 选主）确保 world 内只有一个 leader，再在 leader 上注册/触发（避免每个进程各触发一遍）。

---

## 8. 接入层与关键流程

### 8.1 客户端消息协议

```
| 4B 包长 | 4B 消息号(route) | 8B 序号(seq) | protobuf 负载 |
```

- seq 客户端单调递增；服务端下行也带 seq（每连接独立下行序号）。

### 8.2 登录与鉴权

- gate 是轻量接入层，**不做账号校验**；校验由 game.user 模块负责。

```
客户端 → gate → game.user：①校验账号/凭证 ②顶号检查 ③加载实体
        ④建立会话绑定（uid ↔ gate/game 双向） ⑤签发 token 返回客户端
```

- token = `HMAC(uid + gateID + 过期时间 + 随机盐)`，绑定 uid 与 gate，防伪造/跨 gate 误用。
- 登录请求 Envelope 携带 gate 的 `src_id`，game 据此建立下行绑定。

### 8.3 会话绑定与上下行路由

- 上行（gate → game）：登录成功 game 返回 service_id，gate 记 `uid → gameID`，此后直接 `.To(gameID)` 转发。
- 下行（game → gate）：game 记 `uid → gateID`，推送 `.To(gateID).Push(...)`。
- 双向绑定为内存态，零额外存储。

### 8.4 上行消息重发去重

- 按 `uid + 上行 seq` 维护已处理序号窗口（环形缓冲，默认 256）。
- `seq > 最大已处理`：正常处理，推进窗口。
- `seq ≤ 最大已处理且在窗口内`：查重命中 → 回上次结果，不重复执行。
- `seq 过旧（窗口外）`：按新消息处理，但钱物类操作拒绝并提示客户端全量同步。
- 钱物操作（购买/领取/强化/交易）**必须有此层去重**；最终幂等由 WAL 兜底。

### 8.5 断线重连（默认同 gate）

```
正常：客户端 → Gate（绑定会话）→ GameService
断线：Gate 检测关闭 → 会话标记 offline（保留 TTL 120s）
      → 通知 GameService Disconnect → 保留下行缓存（环形 256 条）
重连：客户端（token + uid + lastRecvSeq）→ 同一 Gate
      校验 token → 成功：重绑连接 + 补发 seq > lastRecvSeq 的缓存 + Reconnect 事件
      失败：按新登录流程
```

- 默认同 gate；原 gate 宕机走全新登录，不做跨 gate 会话迁移（初版简化）。
- 下行消息窗口内可补发，窗口外丢弃，业务需容忍（状态类消息由业务全量同步兜底）。

### 8.6 顶号与重复登录

- **game 服务为唯一在线点仲裁**：新登录查 uid 是否已有在线实体。
- 有 → 顶号：①game 标记旧会话 `kicked`，通知旧 gate `Kick(uid)`；②旧实体下线收尾（刷库）；③新会话建立，重绑新 gate。
- 会话切换期间以"会话版本号"为准，旧连接迟到消息直接丢弃。
- gate 宕机：game watch 到 gate 下线 → 其绑定会话转 offline（保留 TTL），实体 TTL 内不回收。

---

## 9. 跨服玩法（框架无跨服概念）

- 跨服 = 普通 world（一组进程 + 一个 etcd 前缀 `/worlds/{worldID}/`），框架只提供两个通用能力：`watch_worlds` 与全局唯一 service_id（已实现：`discovery.WatchWorlds`，watch `/worlds/` 前缀，事件 `WorldEvent{World, Info, Added}`）。
- 赛季制 = 新赛季开新 world，旧 world 进程停掉、前缀随 lease 消失。`watch_worlds` 变更经 config 热加载后**自动取消旧监听并按新配置重建**（`app.applyWatchWorlds`，无需重启）。
- **玩家跨服接入 = 本服代理转发（方案 A）**：玩家连接保持在本服 gate，本服 game 代理转发到跨服 room；断线重连逻辑完全复用。
- 跨服期间：本服生成数据快照（只读副本）随调用带给跨服 room；本服该玩家标记 `in_cross` 冻结；结算由跨服 room 回传本服 game 落库发奖（**奖励发放以本服为唯一写点**，走 WAL）。
- 跨服广播复用 §5.6 频道机制（频道名带 world 号段）。
- **已实现的跨服业务模块（`services/cross/modules`）**：
  - `room`：跨服房间（进房/结算；房间状态经 `RoomStore` 持久化）；
  - `match`：匹配队列（`Enqueue` 准入校验：本服快照必填、快照 uid 必须与请求一致、`table_version` 必填且仅同版本可配对；`Poll` 触发配对，按分数差最小配对，返回房间号与成员）；
  - `group`：跨服编组（创建/加入/离开/查询，容量上限、队长转移、空组自动解散；数据随跨服 world 进程生命周期，赛季 = 新 world）；
  - `rank`：跨服排行（按赛季上报分数、查询个人排名与 TopN，存储抽象 `RankStore`）。
- **跨服存储（`services/cross/store`）**：排行用 **Redis ZSET**（`RedisRank`，key `cross:rank:{season}`）或内存；房间状态用 **Redis JSON**（`RedisRoomStore`，key `cross:room:{id}`）或内存；跨进程共享可选 Redis 实例。

---

## 10. 配置规格（node.yaml，每进程一份）

```yaml
process:
  name: node-1
  id: 1000000            # 进程代表 ID（router selfID）
  grpc_addr: 0.0.0.0:9001

# 基础设施组件由容器加载；内置组件 config/broadcast/metrics/timer 也可声明（无独立实例）
components: [log, mongo, redis, etcd, gametab, mysql]

worlds:
  - id: 1                    # 本服 world
    watch_worlds: [9001]     # world 级：本 world 额外发现哪些 world（热加载后重建监听）
    services:
      - id: 1000001          # service_id：数字、全局唯一
        name: gate
        listen: { tcp: 0.0.0.0:7001, ws: 0.0.0.0:7002, kcp: 0.0.0.0:7003 }
        shards: 4
        session_ttl: 120s
        replay_buffer: 256
      - { id: 1000002, name: game,  mailbox_size: 8096, shards: 4, requires: [mongo] }
      - { id: 1000003, name: scene, mailbox_size: 8096 }

etcd:   { endpoints: [127.0.0.1:2379], dial_timeout: 5s }
mongo:  { uri: mongodb://127.0.0.1:27017, database: game }
redis:  { addr: 127.0.0.1:6379, db: 0 }
mysql:  { dsn: "game:game@tcp(127.0.0.1:3306)/game?parseTime=true", max_open_conns: 16, max_idle_conns: 8, conn_max_lifetime: 1h }
gametab:{ dir: data/tables, watch: true, etcd_signal: true }
metrics:{ addr: 127.0.0.1:9090 }     # 空则不启动 /metrics
broadcast: { center_addr: "" }        # 空=直接 fanout；中心进程填自己的 grpc_addr；成员填 center 地址
```

- 一份代码 + 不同配置 = 不同角色进程（纯 gate / 纯 scene / 跨服 world / 开发 all-in-one）。
- 配置校验在 Init 阶段 fail-fast：未知组件名、service_id 重复、缺组件（服务 `requires` 声明的组件未在 `components` 中加载，如 game 需 mongo）。
- `watch_worlds` 放 world 级（语义："这个服玩哪些跨服玩法"）；配置热加载（fsnotify + 防抖 + 原子替换，解析失败保留旧配置）后重建 watch 监听，热生效。
- 运行时热更接线：`replay_buffer` 控制 gate 上行去重窗口与下行补发缓冲；`gametab.etcd_signal` 为 true 时 gametab 监听 etcd key `/gametab/signal`（收到 Put 触发重载，`SignalReload` 可写入信号）；`metrics.addr` 非空时启动 `/metrics` 端点。

---

## 11. 工程结构

```
framework/     # 框架层：envelope/ service/ router/ rpc/ discovery/ network/
               #          protocol/ broadcast/ step/ container/ msgid/ token/
               #          entity/ store/ wal/ timer/ metrics/ config/ app/ log/
components/    # 基础设施组件：mongo/ redis/ etcd/ mysql/ gametab/
proto/         # proto 定义：envelope/ bag/ user/ room/ match/ group/ rank
gen/           # protobuf 生成代码（protogen 产物）
services/      # 业务：gate/ game/(modules/{bag,user}+player)/
               #       cross/(modules/{room,match,group,rank} + store/ + gen/)
tools/         # 代码生成：rpcgen/（api.go → stub/胶水/可读名）、protogen/（proto → pb/grpc）
data/tables/   # 策划配置 JSON
cmd/           # server/ gate-demo/ cross-demo/ m4-demo/ loadtest/
etc/           # node.yaml
doc/           # 设计文档
spec/          # 技术规格
```

---

## 12. 关键技术决策（速查）

| 决策 | 结论 |
| --- | --- |
| 框架路线 | 自研薄框架（due 实例模型过重，mqant/pitaya 的 RPC 基于 NATS） |
| 串行模型 | Actor（mailbox + 单 dispatch 协程） |
| 同进程通信 | channel 直投，零序列化 |
| 跨进程通信 | 单信封 gRPC（Deliver/Push） |
| 服务间调用 | 异步回调（回调回环调用方 mailbox） |
| 路由 | service.module.method，接口声明式导出，rpcgen 分配消息号 |
| 调用方 client | 服务级聚合 client + 目录约定扫描 |
| 慢 IO | AsyncCall 回调 + 泛型 + Step 链 |
| 客户端协议 | TCP/WS/KCP 可配置，protobuf 负载，网络库选标准库 net |
| 广播 | 框架内频道式 |
| 跨服 | 跨服 = 普通 world |
| service_id | 数字 uint64，配置规划 + etcd 事务占位 |
| 服务寻址 | 调用方显式 `.To(service_id)` |
| 玩家跨服接入 | 本服代理转发（方案 A） |
| 断线重连 | 默认同 gate |
| 热更新 | 代码不热更；策划配置 gametab 原子切换热更 |
| MongoDB | 主存储；逐组件分表 + WAL 流水对账 |
| 玩家实体 | Entity + 轻充血组件，逻辑在 Module |
| 容量目标 | 单进程 2000 在线玩家 |

---

## 13. 里程碑与验收标准

### 13.1 里程碑

- **M1 框架骨架**：container / service(actor) / router / rpc / discovery，打通进程内 channel 直投 + 跨进程 gRPC 信封收发。
- **M2 基础设施 + 工具链**：mongo / redis / etcd / mysql / gametab（含热更）组件；rpcgen（api.go → 消息号/ stub/胶水/可读名，消息号分配在 `msgid.lock`）+ protogen（proto → pb/grpc）工具链。
- **M3 接入层**：gate 多协议 + 登录鉴权 + 会话绑定 + 断线重连 + 顶号 + 上行去重。
- **M4 业务层**：game 服务 + 玩家实体 + 逐组件落库 + WAL 流水对账修复。
- **M5 跨服与广播**：频道广播 + 跨服 world + 一个跨服玩法验证（本服代理转发）。

### 13.2 验收标准（可测）

1. 单进程 2000 在线玩家：mailbox 容量、单 dispatch 协程 CPU、GC 达标（M1 完成后原型压测，设计文档 §12.1）。
2. handler panic 不杀死服务，其余消息继续消费（per-message recover）。
3. 同进程调用零序列化、跨进程 gRPC 透明（业务代码无感知）。
4. 断线重连：同 gate 120s 内 token 重连 + seq 补发正确。
5. 顶号：旧连接被踢、旧会话迟到消息丢弃。
6. 策划配置热更原子切换，失败保留旧表、进程不崩。
7. 撞号 service_id 启动 fail-fast（etcd 事务占位）。
8. WAL：崩溃恢复后对账补平，钱物操作幂等（不重复发放、不丢失）。

---

## 14. 开放问题（已给出结论与落地实现）

1. **压测验证**：已完成。`cmd/loadtest` 单进程 2000 玩家 100% 成功；单分片 QPS 26.5k / P99 101ms，dispatch 4 分片后 QPS ~52k / P99 45ms；另做请求对象池（`sync.Pool`，零值赋值 + 显式 Put），约 +10% QPS / -25% P99。
2. **跨服 world 数据存储**：排行用 **Redis ZSET**（`services/cross/store.RedisRank`，key `cross:rank:{season}`）；房间状态持久化为 **Redis JSON**（`RedisRoomStore`，key `cross:room:{roomID}`）；两者均提供内存实现（单机/测试），由 `RankModule.SetStore` / `RoomModule.SetStore` 注入。
3. **跨服匹配准入校验**：采用**本服带只读快照**（方案 A）。`match.Enqueue` 校验：快照必填、快照 `uid` 与请求一致、组件非空；`table_version` 必填且仅同版本内配对（跨服开局版本对齐）。
4. **广播可靠性边界**：保持**尽力投递**。提供 center 模式（`broadcast.center_addr`）用于大规模频道统一转发；有序/可靠进程间广播不提供，需要可靠语义的场景改用 Call/Push。
5. **策划配置大表性能**：`gametab.Reload` 改为**增量重载**——按文件名记录的 `mtime+size` 比对，未变化的表复用旧快照字节（不重读磁盘、不重新 JSON 校验）；只重读变化/新增文件（`LastReloadReadFiles()` 可观测）。大表首次加载仍为 JSON 解析，后续热更其他小表不会重读大表（已有 3 万行表测试覆盖）；若单表十万行且频繁自身更新，可再按需扩展二进制格式。
6. **MongoDB 运维方案**：部署 3 节点副本集（写关注 majority、读关注 local/primary 按业务）；每日 `mongodump` 全量快照 + oplog 增量归档，定期做恢复演练；开启 slow query profiler（阈值 100ms）并对玩家集合/WAL 集合按查询模式建索引、定期 review；WAL 流水 append-only 按天分片并建 TTL 索引归档（冷数据转对象存储）；`mongostore`/`wal.Mongo` 需在真实副本集环境补一次端到端联调。
7. **跨服编组与运营**：编组数据由跨服 world 的 `group` 模块内存维护，随赛季新开 world/进程重置（生命周期 = 赛季）；`watch_worlds` 变更经 config 热加载后**自动重建 discovery 监听**（`app.applyWatchWorlds`，取消旧 watch → 按新配置订阅），无需重启；开赛/编组清单可放 etcd 配置 key，GM/运营更新配置后触发热加载即可。
8. **WAL 修复 job 执行者与并发约束**：跨进程单例由 `components/etcd.RunWithLeader`（etcd campaign + lease 选主）保证——只有 leader 运行 `wal.Replayer.Run`；重放本身保持幂等（opID 去重），且经 `player.Manager.Load`/`flush` 在实体串行上下文执行；跨服冻结中实体拒绝重放（`ErrInCross`）延后到解冻后处理。
9. **实体加载中/离线被访问行为**：并发 `Load` 用 singleflight 合并，后续到达的请求排队等待同一次加载结果（不会重复读库）；对未加载（离线）实体调用 `GetLoaded` 返回 `ErrNotLoaded`，不静默拉起；需要只读查询离线数据时走存储直查（或跨服场景用 `EnterCross` 生成的只读快照）。
10. **`Instances()` 跨 world 同名服务混淆**：接口改为 `Instances(name string, world int64) []Info`；`world != 0` 只返回该 world，`world == 0` 表示不限 world（内存与 etcd 实现均已支持，测试覆盖）。
11. **etcd 双写一致性**：已实现——Register 用同一事务 `If CreateRevision(idKey)==0 AND CreateRevision(worldKey)==0 Then Put 两个 key（同一 lease）`；撞号时两边都不写入；Deregister revoke lease + 事务双删兜底。
12. **lease 10s 与 GC 停顿**：已实现——KeepAlive 通道关闭（lease 失效）时自动重新 Grant + 重新占位自愈；`rpc.Manager.call` 对 `router.ErrInstanceGone` 做有限重试（3 次，每次重新走路由查找）。
13. **可读名一致性来源**：以 rpcgen 扫描的 `services/{service}/modules/*` 为**唯一来源**；生成的 `Register*` 注册末尾调用 `ValidateRouteNames(s.Name(), s.Routes())` 做启动校验——运行时服务名必须与生成时一致、生成的全部消息号必须已注册、已注册路由必须有可读名，不一致返回错误触发启动失败（`RegisterGame/RegisterCross` 返回 error）。
