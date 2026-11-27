# Go 游戏服务端框架设计文档

- 版本：v0.11
- 日期：2026-11-27
- 状态：待评审
- 框架路线：**自研薄框架 + 组装成熟开源组件**（经 due / mqant / pitaya 代码级评估后确定，评估结论见附录 A）
- 变更记录：
  - v0.11：全文评审后的缺口修补——新增**顶号与重复登录**（§8.7）、**登录与鉴权流程**（§8.2）、**会话绑定与上下行路由**（§8.3）、**上行消息重发去重**（§8.5）；dispatch 协程 **per-message panic 隔离**（§4.2）；**mailbox 背压分级策略 + 容量统一调大到 8096**（§4.1、§9）；Envelope 增加 **trace_id**（§5.1）；新增**持久化定时器**设计（§3.6）；§2.1/§2.2 架构图 MySQL→MongoDB 修正。评审中其余 6 项记入 §12 待定（8~13）。
  - v0.10：新增**玩家实体方案**（§3.5 重写）：Entity + 轻充血数据组件（逻辑在 Module）；**落库从"一玩家一文档"改为逐组件分表**（组件→集合映射，非全落库）；跨组件一致性采用 **WAL 道具/货币流水 + 操作语义幂等重放 + 对账修复 job**（流水兼任审计设施）；组件间联动走实体内事件总线。
  - v0.9：调用方 client 从"每模块一个"改为**服务级聚合 client**（§5.2、§5.4）：模块作为分组字段（`game.To(id).Bag.QueryItem`），模块→服务归属由目录约定 `services/{service}/modules/*/` 扫描确定；同名方法由分组字段天然隔离。
  - v0.8：Module 从 yaml 配置改为**业务代码注册**（`RegisterServiceType` + `AddModule`，注册时指定模块名，§3.3、§9）；明确方法号唯一性单位为「导出接口.方法」，同名方法三层不冲突；模块名仅用于可读名显示（§5.4）。
  - v0.7：**service_id 定为数字**（配置规划号段 + etcd 事务占位，§5.5）；**删除框架级"跨服"概念**——跨服只是一个普通 world，单服进程通过 `watch_worlds` 发现其他 world 的服务（§6、§7 重写）；**node.yaml 改为每进程一份、可承载多 world 服务**（形态 B，watch_worlds 在 world 级，§9）。
  - v0.2：新增跨服设计方案（§7）；广播改为框架内实现（§5.6）；确定网络库选型（附录 B）与 DB 异步化范式（附录 C）；重连默认同 gate；消息号代码生成；暂不考虑热更；容量目标定为单进程 2000 玩家。
  - v0.3：新增 MongoDB 组件与策划配置组件（§3.2、§3.4）；策划配置为 Excel 导出的 JSON，支持热更；导出工具选定 Luban（tabtoy 已停更两年半，弃用）。
  - v0.4：服务间调用 API 修正为异步回调（原阻塞式 `Call` 与串行模型矛盾）；服务间路由从手写消息号升级为 `service.module.method` 方法路由，Module 通过接口声明导出方法，消息号由代码生成自动分配；保留受管制的 `SyncCall` 阻塞变体（dispatch 协程调用即 panic）。
  - v0.5：跨服从单一 Global 域泛化为**多跨服域**（§7）：域 = 命名的跨服集群（warzone-1/cross-arena/global 等），区服与域多对多，etcd 前缀泛化为 `/cross/{domain}/`，进程通过 `cross_domains` 配置声明参与的域。
  - v0.6：存储选型调整——MongoDB 升为**主存储**（承载玩家数据），MySQL 降级为可选保留组件；新增数据建模约定（§3.5）。

---

## 1. 设计目标与需求映射

| #  | 需求                 | 设计方案                                             | 章节    |
| -- | ------------------ | ------------------------------------------------ | ----- |
| 1  | 基础设施组件化，功能取决于加载的组件 | Component 容器 + 生命周期管理                            | §3    |
| 2  | 业务逻辑组件化            | Service 内挂 Module，业务代码注册、注册时指定模块名                | §3.3  |
| 3  | 单进程多服务             | 进程 = 容器，服务 = 进程内可配置启动的实例                         | §2    |
| 4  | 每个服务一个协程，可配置启动     | Service = Actor（mailbox + 单 dispatch 协程），YAML 配置 | §4、§9 |
| 5  | 服务内业务串行，无并发        | Actor 模型，消息全部入队串行消费                              | §4    |
| 6  | 框架层多协程时仍保证业务串行     | IO 协程只负责收发，业务消息统一 funnel 进 mailbox               | §4.3  |
| 7  | 服务间 gRPC，同进程不走网络   | 路由层透明分发：本进程 channel 直投，跨进程 gRPC                  | §5    |
| 8  | 断线重连               | Gate 会话保留 + token 重连 + 消息序号补发（默认同 gate）          | §8    |
| 9  | etcd 服务发现          | 服务注册（lease 保活）+ watch 更新本地路由表                    | §6    |
| 10 | 跨服广播               | 框架内频道式广播（不走 Redis Pub/Sub）                       | §5.6  |
| 11 | 跨服玩法               | 框架无跨服概念：跨服=普通 world，watch_worlds 发现 + service_id 直接寻址 + 本服代理转发 | §7    |
| 12 | MongoDB 组件           | mongo-driver 封装的标准组件                                  | §3.2  |
| 13 | 策划配置组件，支持热更 | Excel→JSON（Luban 导出）+ 内存表 + fsnotify 热更             | §3.4  |
| 14 | 玩家实体方案           | Entity + 轻充血数据组件；逐组件分表 + WAL 流水对账               | §3.5  |

---

## 2. 总体架构

### 2.1 三层模型

```
┌───────────────────────── 进程 (Process) ─────────────────────────┐
│                                                                  │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐                      │
│  │ Gate服务  │   │ Game服务  │   │ Scene服务 │   ← Service 层      │
│  │ (actor)  │   │ (actor)  │   │ (actor)  │   每个服务 = 1 个     │
│  │ ┌──────┐ │   │ ┌──────┐ │   │ ┌──────┐ │   mailbox + 1 个     │
│  │ │业务模块│ │   │ │业务模块│ │   │ │业务模块│ │   dispatch 协程     │
│  │ └──────┘ │   │ └──────┘ │   │ └──────┘ │                      │
│  └────┬─────┘   └────┬─────┘   └────┬─────┘                      │
│       └──────────────┼──────────────┘                            │
│               ┌──────┴──────┐                                     │
│               │  消息路由器   │  ← Router 层                       │
│               │ 本进程:channel│   本进程服务 → channel 直投        │
│               │ 跨进程:gRPC  │   跨进程服务 → gRPC（对业务透明）   │
│               └──────┬──────┘                                     │
│       ┌──────────────┼──────────────┐                             │
│  ┌────┴───┐   ┌─────┴──┐   ┌──────┴─┐   ← Component 层            │
│  │Mongo组件│   │Redis组件│   │etcd组件 │   （按需加载）             │
│  └────────┘   └────────┘   └────────┘                             │
└──────────────────────────────────────────────────────────────────┘
```

### 2.2 集群视角

```
        客户端 (TCP / WebSocket / KCP)
                  │
        ┌─────────┴─────────┐
        ▼                   ▼
  ┌───────────┐       ┌───────────┐
  │ 进程 A     │       │ 进程 B     │
  │ gate+game │◄─gRPC─►│ gate+scene│
  └─────┬─────┘       └─────┬─────┘
        └────────┬──────────┘
                 ▼
              ┌─────┐         ┌────────┐  ┌───────┐
              │ etcd │         │ MongoDB│  │ Redis │
              └─────┘         └────────┘  └───────┘
```

- 进程内启动哪些服务由配置文件决定（§9）。开发期可以单进程跑全部服务；生产期按负载拆分（gate 独立扩容、scene 按地图分片等），**业务代码零改动**——因为服务寻址对业务透明。
- 进程间唯一通信方式是 gRPC；进程内服务间走 channel，无序列化、无网络开销。
- 容量目标：**单进程 2000 在线玩家**（见附录 B，网络层按此选型）。

---

## 3. 组件化设计

### 3.1 Component 接口

```go
// 框架核心接口（示意，非最终代码）
type Component interface {
    Name() string
    OnInit(ctx *Context) error    // 依赖注入、读取配置
    OnStart(ctx *Context) error   // 建立连接、启动监听
    OnStop(ctx *Context) error    // 优雅关闭（超时可控）
}
```

- **容器（Container）** 按配置顺序执行 Init → Start，收到退出信号后逆序 Stop。
- 组件间通过 `ctx.GetComponent("redis")` 获取依赖，容器在 Init 阶段做依赖排序与缺失检查。
- 关闭时组件先将自身在服务发现中的状态置为 `hang`（不再接新流量），排空后再断开，支持优雅停机/滚动更新。

### 3.2 基础设施组件（全部基于成熟开源库，不重复造轮子）

| 组件        | 开源选型                      | 说明                        |
| --------- | ------------------------- | ------------------------- |
| config    | spf13/viper               | YAML 配置，支持热加载（配置热更，非代码热更） |
| log       | uber-go/zap               | 结构化日志，按服务名打标              |
| mysql     | gorm.io/gorm              | 可选保留组件，默认可不加载（v0.6 起玩家主数据归 Mongo） |
| mongo     | go.mongodb.org/mongo-driver | **主存储**：玩家数据（文档模型）+ 日志、行为记录等灵活 schema 数据，建模约定见 §3.5 |
| redis     | redis/go-redis            | 连接池、缓存、分布式锁               |
| etcd      | go.etcd.io/etcd/client/v3 | 服务发现 + 可选配置中心             |
| rpc       | google.golang.org/grpc    | 跨进程传输                     |
| metrics   | prometheus/client_golang  | 可选组件                      |
| timer     | 框架内置（基于时间轮或堆）             | 投递回 mailbox 保证串行          |
| broadcast | 框架内置（§5.6）                | 跨进程/跨 world 频道广播                |
| gametab   | 自研薄层 + Luban（导出工具） | 策划配置（Excel→JSON），支持热更，见 §3.4 |

### 3.6 定时器组件：内存定时 + 持久化定时 + 全服事件

定时需求分三层，分别对应不同设施：

1. **服务内内存定时器**（已有，§4.3）：`service.AfterFunc(d, f)` 到期投回 mailbox；进程重启即消失，适合场景帧、CD 计时等瞬态任务。
2. **持久化定时任务**：需要在进程重启后依然生效的任务（如"3 天后邮件过期"、"建筑 2 小时后完工"），存 Mongo `timers` 集合 `{exec_at, target_service, op, params}`——
   - 创建/触发都与业务写一样走 WAL 语义：先落 timers 文档再标完成，崩溃恢复后由**拥有该任务的服务**启动时扫描 `exec_at <= now` 的过期任务补执行；
   - 触发语义为 **at-least-once**，op 执行必须幂等（与 §3.5.6 同一套纪律）。
3. **全服事件**（每日 0 点重置、活动定时开启）：每个 world 内经 **etcd 选主**出一个 leader 服务实例（campaign + lease），由 leader 到点触发，通过广播/Call 通知本 world 各服务执行各自的重置逻辑；leader 宕机 lease 过期自动重新选主。避免"每个进程各触发一遍"导致重复发奖。

### 3.3 业务组件（Module）

需求 2 要求业务逻辑同样组件化。设计为 **Service 宿主 + Module 挂载**：

```go
type Module interface {
    OnInit(s ServiceContext) error
    OnDestroy() error
}
```

- **Module 由业务代码自行注册，模块名注册时指定**，不进 yaml——挂哪些模块是代码期决策，类型安全、可跳转、可静态检查；yaml 只控制进程启哪些**服务**（§9）：

```go
// 服务类型在代码中注册工厂；yaml 里的 name: game 选择服务类型
func init() {
    svc.RegisterServiceType("game", func(s svc.Context) error {
        svc.AddModule(s, "user", &UserModule{})   // 模块名注册时指定
        svc.AddModule(s, "bag",  &BagModule{})
        svc.AddModule(s, "mail", &MailModule{})
        return nil
    })
}
```

- Module 向宿主 Service 注册**导出的远程方法**（接口声明式，见下）和**事件处理器**（连接建立/断开/重连、服务启动等）。
- 模块名用于可读名映射（`game.bag.QueryItem`，见 §5.4）与日志/监控，不参与寻址（寻址只有 service_id + 方法号）。
- Module 的所有 handler 都在宿主 Service 的 dispatch 协程上执行，天然串行。

**Module 的导出方法：接口即导出清单**

Module 可被其他服务远程调用的方法，通过一个接口显式声明——接口定义本身就是导出清单，一眼可见，且编译期强制 Module 实现：

```go
// services/game/modules/bag/api.go —— bag 模块的对外契约
type BagAPI interface {
    QueryItem(ctx *svc.Context, req *QueryItemReq) (*QueryItemResp, error)
    DropItem(ctx *svc.Context, req *DropItemReq) (*DropItemResp, error)
}

// bag.go —— Module 实现接口；OnInit 一行导出：
// 框架反射接口方法集，逐个校验签名（func(ctx, *Req) (*Resp, error)）并注册
func (m *BagModule) OnInit(s svc.Context) error {
    return svc.Export[BagAPI](s, m)   // "game.bag.QueryItem" 等自动可被远程调用
}
```

- 未在接口里声明的方法不会被导出——不存在"签名碰巧符合就被意外暴露"的问题。
- 该接口同时是代码生成工具的输入：扫描接口生成**调用方 stub** 和**消息号分配**（见 §5.4）。
- 其他服务的调用方拿到的是生成的类型化 stub，而不是手写字符串或数字。

### 3.4 策划配置组件（gametab）：Excel→JSON + 热更

策划配置的完整链路分两段：**离线导出管线**（Excel → JSON → 强类型 Go 代码）和**运行时组件**（加载、查询、热更）。

#### 3.4.1 离线导出管线

```
策划 Excel（.xlsx）──► Luban 导出 ──► JSON 数据文件（每表一个，如 hero.json / item.json）
                                 └──► 强类型 Go 结构体（代码生成，如 hero_gen.go）
```

- 导出工具选用 **Luban**（focus-creative-games/luban，4681 star，2026-10 仍在活跃维护）：目前国内游戏配置方案的事实标准，支持 Excel/CSV 多数据源、JSON/bin/protobuf 多输出格式、强类型 Go 代码生成，并内置主键唯一、枚举、跨表引用等校验能力（正好是 §3.4.3 热更安全机制所需）。
  - 曾评估 tabtoy（davyxu/tabtoy）：Go 原生但自 2024-06 起停更，弃用。
  - Luban 工具本身是 .NET 实现，**dotnet runtime 只在策划/CI 导出环节需要，不进服务端运行时**，服务端仍是纯 Go。
- 导出的 JSON 与生成代码纳入版本库管理，**JSON 是运行时唯一数据源**（服务端不读 xlsx）。

#### 3.4.2 运行时加载与查询

- 组件启动时扫描 `data/tables/` 目录，加载全部 JSON 表，构建主键索引（`table → id → record`）。
- 业务访问方式（类型安全，得益于代码生成）：

```go
hero := gametab.GetHero(1001)          // 返回 *HeroConf，未找到返回 nil
for _, item := range gametab.AllItem() { ... }
```

- 表对象为**只读**：业务禁止修改取到的配置记录（配置热更依赖不可变快照，见下）。

#### 3.4.3 热更设计（重点）

```
触发源（三选一）                         重载流程
┌───────────────────┐   ① 加载新 JSON（完整解析+索引重建，在独立 goroutine）
│ fsnotify 监听文件变更 │   ② 校验：schema 匹配、主键唯一、跨表引用完整
│ GM 命令 / 运维 HTTP  │        失败 → 保留旧表、打日志告警、本次热更作废
│ etcd 热更通知（多进程）│   ③ 原子切换：atomic.Value.Store(新表集)
└───────────────────┘   ④ 广播事件：向本进程每个 Service 的 mailbox
                           投递 OnTablesReloaded{tables, oldVer, newVer}
                           （各服务在自己的 dispatch 协程串行处理，
                             刷新派生缓存，如战力表预计算）
```

关键设计点：

1. **原子切换、无锁读取**：整批表放在一个不可变快照里，热更 = 替换 `atomic.Value` 里的快照指针。任何时刻 `Get` 拿到的要么全是旧版、要么全是新版，**不存在半新半旧的中间态**，无需读写锁。
2. **与串行模型自洽**：切换发生在组件侧 goroutine，但**通知走 mailbox**——服务的 `OnTablesReloaded` handler 在 dispatch 协程执行，业务刷新派生数据不违反串行约束（§4.3）。
3. **消息处理内一致性**：业务在单个消息 handler 开头取一次快照引用，本次处理内看到的配置版本一致；下一个消息自然看到新版本。**不追求"全服同一时刻切版本"**（各进程切换存在毫秒级先后，业务须容忍；强一致场景如跨服比赛用 §3.4.4 的版本对齐）。
4. **失败安全**：新表校验不过 → 旧表继续服务，进程不崩；校验规则（类型、主键、引用）由 Luban 生成代码内置的校验器 + 自定义 checker 完成。
5. **版本号**：每次成功重载递增版本号（并尝试写入文件头/`version.json`），日志与玩家协议报错时带版本号便于排查"配置未生效"类问题。

#### 3.4.4 多进程一致性

- 配置文件分发到各进程本地目录（运维侧 rsync/制品包），**fsnotify 是本进程触发**；
- 需要全集群同时生效时，由 GM 后台往 etcd 写 `tables_reload` key，各进程 watch 到后触发同一重载流程（仍以本地文件为准，etcd 只传信号与期望版本号）；
- 跨服玩法（§7）开局时校验双方 `tableVersion`，不一致则拒绝开局，避免不同区服用不同数值打同一场战斗。

### 3.5 玩家实体与数据建模

v0.6 起：**MongoDB 为玩家数据主存储，MySQL 降级为可选保留组件**。v0.10 起建模方案定为：**实体-组件结构 + 逐组件分表 + WAL 流水对账**（"一玩家一文档"方案废弃——主文档会随运营膨胀，且邮件等子系统天然独立）。

#### 3.5.1 实体结构：Entity + 组件（轻充血）

- **玩家实体（Player Entity）是组件容器**：背包（BagComp）、属性（AttrComp）、任务（QuestComp）等各为一个组件，组件主要承载数据；业务流程逻辑放在 Module（§3.3）。
- **轻充血约定**：组件允许携带**维护自身不变量的纯数据方法**（如 `BagComp.AddItem` 负责格子规则、堆叠合并），但立两条军规——**不做 IO、不依赖其他组件**；跨组件编排在 Module。避免组件退化成贫血裸 struct，也不引入第二个逻辑层。
- 实体由 game 服务持有，所有组件访问都发生在 dispatch 协程上，无锁（§4.3）。

#### 3.5.2 组件事件：跨组件联动

组件间禁止直接互相引用字段。联动走**实体内事件**：装备变化 → BagComp 抛 `EquipChanged` → 实体总线串行派发给订阅者（AttrComp 重算属性）。事件不出实体边界、不跨协程，与串行模型自洽。

#### 3.5.3 落库：逐组件分表（组件→集合映射）

- **每个需要持久化的组件映射到一个 Mongo 集合**（bag、wallet、quest、mail…），按 `uid` 索引；**不是所有组件都落库**——战斗内 buff、场景位置等运行时组件不注册存储映射。
- 收益：写放大最小（改金币只写 wallet 文档）、按需加载（登录只加载核心组件，邮件/战报进玩法时懒加载）、单文档大小天然有界。
- 代价：跨组件写不再是单文档原子——一致性由 §3.5.6 的 WAL 流水机制保证，这是逐组件分表应付的学费。

#### 3.5.4 加载与实体生命周期

- 登录：核心组件并发批量加载（一次 AsyncCall 发多个 find），完成后实体上线；
- 非核心组件（邮件、战报）懒加载；
- 离线：脏组件刷库完成 → 实体 LRU 回收；跨服期间实体进入 `in_cross` 冻结态（§7.4）。

#### 3.5.5 写路径：脏标记 + 有序异步落库

业务在 dispatch 协程改内存态 → 组件标脏 → `AsyncCall` 批量异步落库（定时刷 + 下线刷 + 关键操作即时刷），读写都不阻塞 dispatch 协程（§4.3）。

#### 3.5.6 跨组件一致性：WAL 流水 + 幂等重放 + 对账修复

涉及钱物的跨组件操作（邮件领道具、交易、跨服结算），用**道具/货币流水**做一致性设施（流水同时是审计/客服查证的刚需设施，一物两用）：

```
一次"邮件领道具"操作：
1. dispatch 协程内完成内存变更（加道具 + 标记邮件，串行天然原子）
2. 异步落库严格有序：
   ① 写流水 {op_id, type:"mail_claim", params:{mail_id, items}, status:init}
   ② flush bag 组件文档、mail 组件文档
   ③ 批量更新流水 status=applied
崩溃在 ① 之后、② 之中 → 流水在、数据可能缺 → 修复 job 补平
```

两条设计军规：

1. **流水先于业务数据落库，且记录"操作语义"（op type + params）而非结果**；
2. **操作语义幂等，修复 = 重放操作**：邮件领取重放先查 `mail.claimed`，已领取则跳过；扣货币用条件更新 `{gold: {$gte: n}}`。组件文档无需记录 last_op_id 之类只增不减的尾巴。

**修复 job**：扫 `status=init` 且超时的流水 → 重放对应操作 → 补平组件文档间的裂缝；流水集合 append-only，按天分片归档。原则：**多发可接受（对账可查），少发绝不允许**——永远先落实玩家得利侧。

#### 3.5.7 部署形态

生产环境副本集（至少 3 节点），禁单节点上线。低频高价值的双边强一致场景（玩家面对面交易）可直接用 Mongo 多文档事务，不进高频路径。

---

## 4. 服务模型：Actor 化 Service（串行核心）

### 4.1 结构

```go
type Service struct {
    name     string
    mailbox  chan *Message        // 业务消息队列（带容量上限）
    dispatch ...                  // 唯一的业务协程
    modules  []Module
    routes   map[int32]Handler
}
```

每个 Service 启动时：

1. 创建 mailbox（buffered channel，容量可配，默认 **8096**）；
2. 启动**唯一一个 dispatch 协程**，循环从 mailbox 取消息，按 route 分发给 Module 的 handler；
3. 向进程内路由表注册自己。

**mailbox 满时的背压分级策略**（满即非阻塞投递失败，按消息来源区别处理）：

| 消息来源                     | 满时行为                                                     |
| ------------------------ | -------------------------------------------------------- |
| 客户端上行（gate 转发）            | 回错误码并**断开该玩家连接**（把背压传导给单点来源，玩家可重连；避免雪崩传导到整个服务） |
| 服务间 Call                 | 立即回调 `ErrBusy`，业务自行决定重试/降级                             |
| 服务间 Send                 | 丢弃 + warn 日志（重要消息不应走 Send，应走 Call 感知失败）              |
| 定时器/内部事件                 | 丢弃 + error 日志                                            |
| AsyncCall 回调             | 不允许丢——阻塞工作协程直到投递成功（回压到 worker 池，天然限速，回调携带的是已完成的 IO 结果） |

### 4.2 串行保证（需求 5）

- 业务 handler **只在** dispatch 协程上执行，同一时刻只有一个消息在处理，无需任何锁。
- 消息来源无论是什么（本进程其他服务、远程 gRPC 请求、客户端上行、定时器、广播、事件），**统一封装为 Message 投入 mailbox**，不存在第二条进入业务逻辑的路径。
- **异常隔离（panic 不杀死 actor）**：dispatch 循环对每条消息的执行做 `recover`——handler panic → 捕获、记日志（含 trace_id 与消息号）、若是 Call 则向调用方回 `ErrInternal`，然后**继续消费下一条消息**。单个业务的 bug 不允许演变为整个服务假死。进程级致命错误（如初始化失败）仍走启动 fail-fast，二者不矛盾。

### 4.3 框架层多协程下的串行保障（需求 6）

框架内部确实存在多个协程：网络收发协程、gRPC server 协程、etcd watch 协程、定时器协程、异步任务池。保障机制：

1. **IO 协程不碰业务**：网络/gRPC 协程只做编解码，解出消息后立即投递 mailbox，不调用任何业务代码。
2. **异步任务再入队**：DB/Redis 等慢操作不允许在 dispatch 协程同步阻塞，通过 `AsyncCall` 提交到工作协程池，**回调闭包作为 Message 重新投入 mailbox**，在 dispatch 协程上执行——状态修改仍然串行。编程范式为**回调风格 + 泛型 + Step 链**（选型分析见附录 C）。
3. **定时器再入队**：`service.AfterFunc(d, f)` 到期后把 f 投入 mailbox，而不是直接在新协程执行。
4. **编码约定**：业务代码禁止自起 goroutine 访问服务状态；框架提供的 API（AsyncCall/AfterFunc/Invoke）是唯一的并发出口，且全部回环到 mailbox。
5. **阻塞护栏**：服务间调用的唯一阻塞变体 `SyncCall` 用 `petermattis/goid` 检测协程身份，在 dispatch 协程中调用即 panic，把"阻塞串行队列"这类误用挡在开发期。

> 该设计与 due v2 的 actor 实现（独立 messageQueue + taskQueue、单 dispatch 协程、防跨队列死锁）一致，实现时可直接参考 `dobyte/due/cluster/node/actor.go`。

### 4.4 单协程吞吐天花板与扩容路径

单协程是单个服务的吞吐天花板。按单进程 2000 玩家估算：2000 玩家平均 5 msg/s 上行 ≈ 1 万 msg/s 分摊到若干服务，单服务几千 msg/s，对纯内存操作毫无压力。真的出现热点时：

- 按**实体拆分**：SceneService 按地图/房间拆成多个 actor（每房间一个子服务实例），每个仍内部串行；
- 配置上把服务部署到更多进程，水平扩容（路由表自动感知）。

---

## 5. 服务间通信

### 5.1 统一消息信封

```protobuf
// proto/internal/transport.proto
message Envelope {
    uint64 src_id      = 1;   // 来源服务实例 ID（全局唯一数字 service_id，见 §5.5）
    uint64 dst_id      = 2;   // 目标服务实例 ID（广播时为 0）
    int32  route       = 3;   // 消息号/方法号
    int64  seq         = 4;   // 请求序号（用于响应配对）
    int64  uid         = 5;   // 关联玩家（gate 转发时携带）
    bytes  payload     = 6;   // protobuf 序列化的业务消息
    int32  reply_code  = 7;   // 响应错误码
    uint64 trace_id    = 8;   // 链路追踪 ID：gate 收到上行时生成，贯穿后续所有内部调用与日志
}
```

> **服务名只是显示作用**：Envelope 携带的是全局唯一的数字 service_id（`src_id`/`dst_id`），不含服务名、不含域信息。服务名（"game"/"scene"）仅用于日志与监控展示，由本地路由表从 service_id 反查得到（§6.2）。
```protobuf
service Transport {
    rpc Deliver(Envelope) returns (Envelope);           // Call（请求-响应）
    rpc Push(Envelope) returns (google.protobuf.Empty); // Send（单向）
}
```

### 5.2 业务侧 API（异步回调，对进程内/跨进程透明）

**服务间调用不允许阻塞**（阻塞会卡死 dispatch 协程，见附录 C）。主 API 为异步回调，回调在**调用方自己的** dispatch 协程执行，回调里可以直接改本服务状态。

**client 粒度是服务，不是模块**：rpcgen 把一个服务下所有模块的导出接口聚合成一个 client，模块作为分组字段（§5.4）。typed client 是**无状态代理**（不建连接、不做寻址），在 Module 的 `OnInit` 里创建一次并持有，不要每次调用都新建：

```go
type BattleModule struct {
    scene *sceneapi.Client        // 每依赖一个【服务】持有一个 client，OnInit 建一次
    room  *roomapi.Client
}

func (m *BattleModule) OnInit(s svc.Context) error {
    m.scene = sceneapi.NewClient(s)   // scene 服务下所有模块的调用都走它
    m.room  = roomapi.NewClient(s)
    return nil
}
```

**每次调用显式指定目标 + 模块分组**——没有隐式路由策略、没有默认分流，目的地和模块在调用点一眼可见：

```go
// 钉到具体服务实例（service_id 是全局唯一数字，§5.5），模块名在调用链上显式可见
m.game.To(player.gameID).Bag.QueryItem(req, func(resp *QueryItemResp, err error) { ... })
m.game.To(player.gameID).Mail.Query(req, cb)     // 与 Bag.Query 同名也不冲突——分组字段隔离

// "跨服"目标同样只是另一个 service_id（跨服 world 的服务）——没有 domain 参数
m.room.To(roomID).War.CastSkill(req, cb)

// 目标 ID 由业务显式获得：① 之前调用响应里带回的句柄；② 自己列举后挑选
insts := m.scene.Instances()                    // 当前发现的 scene 实例 ID 列表
target := insts[uid%uint64(len(insts))]         // 业务自己的分片规则，明明白白
m.scene.To(target).Aoi.Enter(req, func(resp *EnterResp, err error) {
    player.sceneID = resp.SceneID               // 之后钉住这个实例
})
```

- **新增模块时调用方零改动**：rpcgen 重跑一次，服务 client 自动多出对应分组字段。

```go
ctx.Broadcast("chat.world", &WorldChatMsg{...})   // 频道广播（§5.6）
```

**受管制的阻塞变体 `SyncCall`**：仅允许在非 dispatch 协程（如 AsyncCall 的工作协程、GM 后台协程）中使用，方便写顺序代码。框架用 `petermattis/goid` 检测当前协程——在 dispatch 协程里调用 `SyncCall` **直接 panic**，让误用在开发期暴露，而不是在生产环境造成服务假死。

### 5.3 路由层分发逻辑

```
stub.To(service_id).Module.Method(req, cb)
        │
        ▼
  封装 Envelope{src_id=本服务ID, dst_id=service_id, route=方法号, payload}
  cb 挂入 pending map（键=seq）
        │
        ▼
  用 dst_id 查本地注册表（etcd 发现数据，§6）：
  service_id → 该实例的地址 + 所在进程
        │
   ┌────┴────┐
   ▼         ▼
 目标在本进程  目标在远程进程
   │         │
   ▼         ▼
 直接找到     gRPC client（按实例地址连接，
 目标服务     连接池复用，序列化 Envelope）
 的 mailbox
   │         │
   ▼         ▼
 投递 Message ──► 目标服务 dispatch 协程串行处理
 （零序列化，可传结构体指针）
        │
        ▼
 响应按 seq 配对，作为 Message 投回【调用方】mailbox，在调用方 dispatch 协程执行回调
```

- **同进程零序列化**：payload 直接传 proto 结构体指针，不做 marshal。
- 响应配对：本进程与跨进程统一用 `pending map[seq]callback`（带超时清理，超时回调收到 `ErrTimeout`）。
- **显式寻址**：`dst_id` 唯一锁定一个服务实例。框架不做隐式负载均衡/哈希分流——目标实例由调用方通过 `Instances()` 列表或响应带回的句柄显式选定（§5.2）。
- 目标实例已下线：路由表查无此 ID → 立即回调 `ErrInstanceGone`，业务自行重选目标（§5.5）。

### 5.4 方法路由与消息号（代码生成，不手写编号）

服务间调用采用 **`service.module.method` 方法路由**——业务代码全程不接触消息号，编号由工具链自动分配：

```
各服务 modules 目录下的导出接口（如 services/game/modules/bag/api.go 的 BagAPI，§3.3）
        │  tools/rpcgen 扫描（go/ast）；模块→服务的归属由目录约定确定：
        │  services/{service}/modules/*/api.go 下的导出接口即属于该服务
        ▼
  生成四样产物：
  ① 消息号常量    game.bag.QueryItem → 102031（中央注册表 msgid.lock 自动分配+全局查重）
  ② 调用方 stub   【按服务聚合】的 client：gameapi.NewClient(svc).To(service_id).Bag.QueryItem(req, cb)
                 模块是聚合 client 上的分组字段，调用方每服务只持有一个 client（§5.2）
  ③ 服务端注册辅助  svc.Export[BagAPI] 的校验胶水
  ④ 可读名映射表   102031 → "game.bag.QueryItem"（日志/监控/链路追踪显示可读名）
```

- **wire 格式不变**：Envelope 的 route 字段仍是 int32（§5.1），可读性由代码生成解决，不牺牲传输效率。
- **方法号的唯一性单位是「导出接口.方法」，不是裸方法名**：不同模块的同名方法（如 `BagAPI.Query` 与 `MailAPI.Query`）是两个注册表条目、两个号码；调用侧又落在聚合 client 的不同分组字段上（`game.Bag.Query` / `game.Mail.Query`），wire、代码、分发三层都不冲突。同一接口被多个服务的模块实现时共享同一组方法号，由 `dst_id` 区分目标——本服/跨服同构的玩法正依赖这一点。
- **目录约定即聚合清单**：新增/删除模块只需在对应服务的 `modules/` 下增删目录，重跑 rpcgen 即可，无额外维护点。
- **可读名中的模块名取自注册时指定的名字**（`svc.AddModule(s, "bag", ...)`，§3.3），与服务名拼成 `game.bag.QueryItem`；模块名只用于显示，不参与寻址。
- **msgid.lock 纳入版本库**：已分配的编号永不回收复用（防止旧客户端/旧进程消息错位）；新方法追加新号，删除方法保留号位。
- **客户端上行消息**不走方法路由，仍用消息号（同一套号段、同一注册表分配，proto 中 `option (msgid)` 声明或由 rpcgen 一并分配）。客户端发字符串方法名既浪费流量也无必要。
- 冲突即编译期/生成期报错，不会流到运行时。

### 5.5 服务实例 ID（service_id）：全局唯一数字

每个**服务实例**有一个全局唯一的**数字** `service_id`（uint64），它是所有寻址的唯一句柄——Envelope 的 `src_id`/`dst_id`、调用的 `.To()` 都用它。**服务名只是显示作用**，不参与寻址，也不出现在 wire 上。

**分配方式：配置规划 + etcd 占位（决策已定）**

- ID 在 node.yaml 里**显式写出**（§9），不走框架分配器——简单、可预测、运维可控，符合游戏服传统的服务器 ID 规划习惯。
- 推荐号段约定（约定而非框架强制）：`service_id = worldID × 1,000,000 + 服务序号`，例如 world 1 的 game = `1000002`，跨服 world 9001 的 room = `9001000001`。号段让日志里的裸数字也可读，但框架不解析 ID 结构——**ID 对框架是不透明数字**。
- **为什么必须全局唯一**：一个进程可同时 watch 多个 world（§6.2），路由表是扁平的 `service_id → endpoint`，任何两个 world 的服务撞号都会直接错投。

**全局唯一的保证——etcd 事务占位**：服务实例注册时，用事务"占位"它的 service_id：

```
Txn: if notExists("/serviceids/{service_id}")
     then put "/serviceids/{service_id}" = {world, name, addr, state, lease}
```

- 撞号 → 事务失败 → **该服务实例启动直接报错退出（fail-fast）**，把号段规划错误暴露在部署期，而不是运行期消息错投。
- `/serviceids/` 记录同时是**反查表**：日志/监控拿到裸数字 ID 时，从本地路由表（watch 该前缀维护）反查 `{world, name}` 用于显示。

**调用方如何拿到 service_id**（框架不替你选，只提供显式来源）：

1. **响应带回**：首次调用的响应里携带目标实例 ID（如进场景返回 `scene_id`），后续钉住它（§5.2）。
2. **主动列举**：`client.Instances()` 返回当前发现的该服务实例 ID 列表（按服务名过滤路由表），业务用自己的规则挑选（分片/取模/随机）。
3. **匹配/调度下发**：由匹配服务、GM 或调度逻辑计算后显式传给业务。

### 5.6 框架内广播（决策：走框架内，不依赖 Redis Pub/Sub）

广播本质上是"一条消息投递给分布在多个进程上的大量接收者"。设计为**频道（Channel）订阅 + 进程级扇出**：

```
                        ┌────────────┐
  业务 ctx.Broadcast ──►│ 广播中心服务 │ （可选 center 服务，普通进程也可发起）
                        └─────┬──────┘
              gRPC Push（每进程一条，含频道名+消息）
        ┌───────────┬─────────┼─────────┬───────────┐
        ▼           ▼         ▼         ▼           ▼
     进程 A      进程 B    进程 C    进程 D    ...（N 个进程）
        │           │
        ▼           ▼
  本地订阅表过滤：该进程上哪些 gate 连接/服务订阅了此频道
        │
        ▼
  逐连接下发（gate）或投递 mailbox（服务）
```

- **频道模型**：频道 = 字符串 ID（如 `chat.world`、`guild.1001`、`cross.room.88`）。订阅关系由各进程本地维护（gate 维护玩家连接↔频道，服务维护自身订阅），**订阅状态不需要全局同步**。
- **消息量 = 进程数而非玩家数**：一条世界广播只向每个进程发一份，进程内本地扇出，万人在线也只是几十条进程间消息。
- **发起方任意**：任何服务可发起广播；未部署 center 服务时，由路由层直接向所有注册进程 fanout（进程清单来自 etcd watch）；部署 center 时由 center 统一转发（便于做限流、敏感词、统计等横切逻辑）。
- **可靠性**：广播为**尽力投递**，不保证必达（重要消息如邮件、奖励走 Call/落库，不走广播）。

---

## 6. etcd 服务发现

### 6.1 注册模型（只有 world 一个命名空间概念）

```
# 服务发现：按 world 前缀组织（watch 增量的单位；任何服务都属于某个 world，包括"跨服"）
/worlds/{worldID}/services/{serviceName}/{processName} → {"sid":1000002,"addr":"10.0.0.1:9001","state":"work"}
/worlds/{worldID}/gates/{processName}                  → {"sid":1000001,"addr":"...","client_addr":"..."}

# 全局唯一数字 ID 占位（事务占位保证唯一 + 反查显示名，见 §5.5）
/serviceids/{service_id}                               → {"world":1,"name":"game","addr":"...","state":"work"}
```

- **框架只有 world 一个概念**：单服是 world，"跨服战场"也是 world（如 world 9001），注册结构完全同构，没有任何特殊的跨服前缀。
- 每个 world 内的服务注册在 `/worlds/{worldID}/` 前缀下；进程默认只发现自己 world 的服务，**要看见别的 world 必须显式配置 `watch_worlds`**（§6.2、§9）——可见性是白名单式的。
- **`/serviceids/` 是全局唯一寻址索引 + 反查表**：服务注册时用事务占位（notExists 判断，撞号即启动失败，§5.5）；路由层用 `dst_id` 直接命中实例地址，日志/监控用裸 ID 反查 `{world, name}` 显示。
- 每条 key 附带 **lease（TTL 10s，KeepAlive 自动续租）**；进程宕机 → lease 过期 → 发现记录与 `/serviceids/` 占位一同删除。
- 优雅停机：先把 state 改为 `hang`（不再路由新请求），排空后注销。

### 6.2 路由表维护

- 每个进程的 watch 清单 = **本进程承载的每个 world 的前缀** + **各 world 配置的 `watch_worlds` 前缀**（world 级配置，§9）+ 全局 `/serviceids/` 索引，增量维护一张**扁平路由表**：`service_id → {addr, world, name, state}`。
- 扁平表能成立的前提就是 service_id 全局唯一（§5.5）——多个 world 的记录汇入同一张表，不存在同名歧义。
- 业务侧 `Instances()` 由路由表按服务名过滤生成；`.To(service_id)` 直接命中单实例。调用一个未 watch 的 world 里的服务 → 路由表查无此 ID → fail-fast 报 `ErrInstanceGone`，可见性错误在调用点立刻暴露。
- 业务服务向玩家推送时，通过本 world 的 `/worlds/{worldID}/gates/` 找到玩家所在 gate（绑定关系 gate 本地上报，默认同 gate 重连，见 §8.6）。

### 6.3 与 etcd 的解耦



服务发现封装为 `Discovery` 接口（Register/Deregister/Watch/List），etcd 是其一个实现组件；后续可替换 Consul/Nacos 而不动框架其他部分。

---

## 7. 跨服玩法设计（框架无跨服概念）

**核心决策：框架层面没有"跨服"这个东西。** 跨服战场、跨服竞技、全服聊天，都只是**另一个 world**——一组进程 + 一个 etcd 前缀 `/worlds/{worldID}/`，与单服完全同构。框架不提供域、分组、编组等任何跨服设施，只提供两个通用能力：

1. **`watch_worlds`**：单服进程配置额外发现哪些 world（§6.2），发现后那些服务就进了本地路由表；
2. **全局唯一 service_id**：跨 world 寻址与本服寻址无差别，都是 `.To(数字ID)`（§5.5）。

### 7.1 模型：一切皆 world

```
┌─── world 1（1区）───┐  ┌─── world 2（2区）───┐  ┌─── world 3（3区）───┐
│ gate/game/scene      │  │ gate/game/scene      │  │ gate/game/scene      │
│ watch_worlds:[9001]  │  │ watch_worlds:[9001,  │  │ watch_worlds:[9002]  │
│                      │  │              9002]   │  │                      │
└──────────┬───────────┘  └──────────┬───────────┘  └──────────┬───────────┘
           │  watch /worlds/9001/    │                         │ watch /worlds/9002/
           ▼                         ▼                         ▼
     ┌───────────────────┐                    ┌───────────────────────┐
     │ world 9001         │                    │ world 9002            │
     │ "跨服阵营战"        │                    │ "跨服竞技场"           │
     │ room/war 服务      │                    │ arena/rank 服务       │
     │ /worlds/9001/      │                    │ /worlds/9002/         │
     └───────────────────┘                    └───────────────────────┘
```

- "跨服 world"的编号只是运维约定（如 9000 号段留给跨服用途），框架不解析、不特殊对待。
- 一个单服可同时 watch 多个跨服 world（world 2 同时参加阵营战和竞技场）；一个跨服 world 天然服务多个单服（谁 watch 它，它就对谁可见）。
- 赛季制玩法 = 新赛季开一个新 world（如 9011），旧 world 进程停掉、前缀随 lease 消失——**跨服的生命周期就是普通进程的部署与下线**，不需要框架提供管理后台。
- 跨服 world 的服务跑同一套框架（Service/Actor/组件），与单服进程零差异。

### 7.2 跨服消息路由

就是普通路由，没有任何特殊路径：

```go
// world 1 的 game 调用 world 9001 的 room——和调本服 scene 是同一套 API
m.room.To(roomID).War.Enter(req, func(resp *EnterResp, err error) { ... })
```

- `roomID` 来自响应句柄、`Instances()` 列举或匹配下发（§5.5）；路由表扁平，数字 ID 全局唯一保证跨 world 不撞号。
- 调一个没 watch 的 world 里的服务 → 路由表查无此 ID → `ErrInstanceGone` fail-fast（§6.2）。

### 7.3 玩家跨服玩法：本服代理转发（方案 A）

玩家进入跨服战场时不换连接，**保持与本服 gate 的长连接**，由本服 game 服务做代理：

```
玩家客户端                  world 1                        world 9001
    │      上行:进入跨服战场   │                              │
    │──────────────────────────►│ gate → game                  │
    │                           │       │ room.To(id).War.Enter()│
    │                           │       │─────────────────────►│ 匹配/分配房间
    │                           │       │◄─────────────────────│ 返回房间 service_id
    │      跨服战斗消息          │       │                      │
    │──────────────────────────►│ gate → game ──转发(带 uid)──►│ room 服务
    │                           │       │◄──战斗帧/结算推送─────│
    │◄──────────────────────────│ gate ◄──Push─────────────────│
```

- **优点**：断线重连逻辑完全复用（§8.6，玩家只认本服 gate）；无连接迁移，无重复握手；跨服服务不直接暴露给客户端，安全边界清晰。
- **代价**：消息多一跳（本服 game 中转）。跨服玩法对延迟敏感时需评估（战斗帧同步 10~20Hz 下可接受）。
- 被否掉的方案 B（玩家直连跨服 gate）：延迟少一跳，但要处理连接迁移、双连接状态、跨 gate 重连，复杂度显著上升。**初版采用方案 A，预留切换可能。**

### 7.4 跨服期间的数据一致性

- 玩家进入跨服玩法时，本服 game 生成**数据快照**（等级、装备、背包只读副本）随调用带给跨服 room；跨服战斗只操作快照，不写本服库。
- 跨服期间本服该玩家标记 `in_cross`：本服影响战力的操作（强化、交易）临时禁止或排队。
- 结算：跨服 room 把结果（胜负、奖励内容）回传本服 game，本服 game 在自己的串行上下文里落库发奖，**奖励发放以本服为唯一写点**，避免双写；发奖落库走 §3.5.6 的 WAL 流水机制，跨服回传可重放对账。

### 7.5 跨服广播

跨服聊天、跨服战场内广播复用 §5.6 的频道机制，频道名按约定带 world 号段（如 `w9001.room.88`、`w0.chat`）。跨服 world 的进程同样在广播 fanout 清单内（订阅了频道即收到），机制无差别。

---

## 8. Gate 与接入层

### 8.1 多协议接入

- 网络层抽象 `network.Server` 统一接口：`Listen()/OnConnect/OnMessage/OnClose`、心跳、优雅关闭。
- 三种实现按配置启用（可同时开多个监听）：
  - **TCP**：标准库 `net`（选型分析见附录 B）+ 长度包头协议；
  - **WebSocket**：coder/websocket（或 gorilla/websocket）；
  - **KCP**：xtaci/kcp-go（弱网实时场景）。
- 对上层（Gate 服务）三种协议产出完全一致的连接抽象与消息流。

### 8.2 登录与鉴权流程

gate 是**轻量接入层，不做账号校验**；账号与凭证校验由 game 服务的 user 模块（业务逻辑）负责，gate 只做转发与 token 透传：

```
客户端 ──连接──► gate ──转发登录请求──► game.user 模块
                          │
                          ▼
              ① 校验账号/凭证（密码或第三方 token）
              ② 顶号检查（该 uid 是否已在线，§8.7）
              ③ 加载玩家实体（§3.5.4，核心组件并发批量加载）
              ④ 建立会话绑定（uid ↔ gate / game 双向，§8.3）
              ⑤ 生成登录 token 返回客户端
```

- **token 签发**：登录成功时由 game 签发 `token = HMAC(uid + gateID + 过期时间 + 随机盐)`——绑定 uid 与 gate，防伪造、防跨 gate 误用；后续重连凭 token 免重新走登录，避免重复扣费等副作用（§8.6）。
- **登录请求的 Envelope 携带 gate 的 `src_id`**，game 据此建立"该玩家在哪个 gate"的下行绑定（§8.3）。
- 登录失败（密码错/封禁/被顶号踢下）返回明确错误码；客户端登录超时重试，服务端按 §8.5 幂等去重处理。

### 8.3 会话绑定与上下行路由

玩家在**哪个 game 实例**、**哪个 gate 实例**，需要双向绑定——这是多实例下上下行消息路由的前提，否则 gate 不知道把上行消息发给哪个 game，game 也不知道往哪个 gate 推送：

- **上行（gate → game）**：登录成功时 game 返回自己的 `service_id`，gate 在会话对象里记录 `uid → game service_id`；此后该玩家所有上行消息由 gate 直接 `.To(gameID)` 转发，无需再查"玩家在哪个 game"。
- **下行（game → gate）**：登录请求 Envelope 的 `src_id` 即 gate 的 `service_id`，game 在玩家实体里记录 `uid → gate service_id`；推送时 game `.To(gateID).Push(...)`。
- 双向绑定都是**内存态**（存在会话/实体对象里），零额外存储；断线重连（§8.6）按重连流程重建，进程重启/会话销毁后自然失效。

### 8.4 客户端消息协议

```
| 4B 包长 | 4B 消息号(route) | 8B 序号(seq) | protobuf 负载 |
```

- seq 由客户端单调递增，服务端下行也带 seq（每连接独立的下行序号），用于下行重连补发（§8.6）与上行去重（§8.5）。

### 8.5 上行消息重发去重

客户端"购买道具"发出后未及时收到响应、超时重发（或重连后重发），服务端若重复执行会扣两次钱。game 侧按 `uid + 上行 seq` 维护**已处理序号窗口**（环形缓冲，容量可配，默认 256）：

- **seq > 已处理最大 seq**：正常处理，推进窗口；
- **seq ≤ 已处理最大 seq 且在窗口内**：查重命中 → 直接回上次结果（缓存响应或标记），**不重复执行**；
- **seq 过旧（窗口外）**：按新消息处理，但钱物类操作应拒绝并提示客户端全量同步（避免不可判定状态）。

- 钱物操作（购买、领取、强化、交易）**必须有这层去重保护**；最终幂等由"操作语义"兜底，与 WAL 流水（§3.5.6）同一套纪律。
- 窗口状态是内存态，实体在线期间有效；下线/重启后由 WAL 流水与对账兜底（§3.5.6）。

### 8.6 断线重连流程（默认同 gate 重连）

```
正常：  客户端 ──登录(token + uid)──► Gate ──绑定会话──► GameService
断线：  客户端网络断开
        Gate 检测到连接关闭
          ├─ 会话标记为 offline，保留（TTL 可配，默认 120s）
          ├─ 通知 GameService：Disconnect 事件（业务决定暂存/下线策略）
          └─ 保留该会话的下行消息缓存（环形缓冲，默认 256 条）

重连：  客户端 ──重连握手(token + uid + lastRecvSeq)──► 同一 Gate
        Gate 校验 token（token 由登录流程签发，含过期时间，§8.2）
          ├─ 成功：会话重新绑定到新连接
          │        补发 seq > lastRecvSeq 的缓存消息
          │        通知 GameService：Reconnect 事件
          └─ 失败（token 过期/会话已销毁/连错 gate）：按新登录流程处理
```

要点：

- **默认同 gate 重连**：会话状态保存在 gate 本地内存；客户端重连地址即原 gate 地址（客户端缓存）。若原 gate 已宕机，则走全新登录流程，不做会话跨 gate 迁移（简化初版，后续视需要再议）。
- **消息不丢**：下行消息在缓存窗口内可补发；超过窗口的旧消息丢弃，业务需能容忍（状态类消息由业务侧全量同步兜底）。
- **跨服玩法中的重连**：玩家连接始终在本服 gate（§7.3），跨服战场中掉线按同一流程恢复，跨服房间收到 Disconnect 事件后按玩法规则处理（托管/等待/判负）。

### 8.7 顶号与重复登录

同一账号在两个客户端登录、或 gate 宕机后玩家走"新登录"而旧实体仍在 game 在线，都会产生"同一玩家两个在线点"。以 **game 服务为唯一在线点仲裁**：

- 新登录请求到达 game 时，检查该 uid 是否已有在线实体：
  - 无 → 正常登录；
  - 有 → 判定为**顶号**，执行踢下线流程。
- **踢下线流程**：
  1. game 标记旧会话为 `kicked`，通知旧 gate 断开该连接（`.To(oldGateID).Kick(uid)`）；
  2. 旧实体执行下线收尾（脏数据刷库，§3.5.4）；
  3. 新会话建立，实体重新绑定新 gate（§8.3）。
- **会话切换期间的消息路由**：以"会话版本号"为准——旧连接后续到达的迟到消息（版本号旧）直接丢弃，避免旧会话消息污染新会话状态。
- **gate 宕机场景**：game 通过 watch 发现该 gate 下线（§6.2），其绑定的所有会话转 offline（保留 TTL，§8.6），玩家重连新 gate 走重连/登录流程，实体在 TTL 内不回收。

---

## 9. 配置设计

每进程一份配置文件；**一个进程可以承载多个 world 的服务**（形态 B）——开发期 all-in-one、小规模部署时单服与跨服 world 同进程，生产期按负载拆分，业务代码零改动。

```yaml
# etc/node.yaml —— 每进程一份
process:
  name: node-1
  grpc_addr: 0.0.0.0:9001        # 进程级 gRPC 监听（进程内所有服务共用）

# 本进程加载的基础设施组件（需求 1）
components: [config, log, mongo, redis, etcd, broadcast, metrics]   # mysql 为可选保留组件

# 本进程承载的服务，按所属 world 分组（需求 3、4）
worlds:
  - id: 1                        # 本服 world
    watch_worlds: [9001]         # world 级：本 world 额外发现哪些 world 的服务（§6.2）
    services:
      - id: 1000001              # service_id：数字、全局唯一（号段约定 worldID×100万+序号，§5.5）
        name: gate
        listen:
          tcp: 0.0.0.0:7001
          ws:  0.0.0.0:7002
          # kcp: 0.0.0.0:7003
        session_ttl: 120s
        replay_buffer: 256       # 重连补发缓存条数

      - id: 1000002
        name: game               # 服务类型名，对应代码里 RegisterServiceType("game", ...)
        mailbox_size: 8096       # 默认 8096，可按负载调大；挂哪些模块由业务代码注册决定（§3.3），不进 yaml

      - id: 1000003
        name: scene
        mailbox_size: 8096

  # 同一进程也可以承载"跨服 world"的服务（它只是个普通 world，§7）：
  # - id: 9001
  #   services:
  #     - { id: 9001000001, name: room }

etcd:
  endpoints: [127.0.0.1:2379]
  dial_timeout: 5s

mongo:
  uri: mongodb://127.0.0.1:27017
  database: game

redis:
  addr: 127.0.0.1:6379

gametab:
  dir: data/tables        # 策划配置 JSON 目录
  watch: true             # fsnotify 热更开关
  etcd_signal: true       # 监听 etcd 热更通知（多进程协同时开）
```

- 同一份代码，不同配置文件 = 不同角色进程（纯 gate 进程、纯 scene 进程、跨服 world 进程、开发期 all-in-one 多 world 混合）。
- **watch 语义**：进程发现自己承载的每个 world 的前缀 + 各 world `watch_worlds` 声明的前缀。`watch_worlds` 放在 world 级而非进程级——语义是"这个服的玩家要玩哪些跨服玩法"，该 world 下所有进程一致，避免漏配导致路由不一致。
- 配置加载与校验在组件 Init 阶段完成：service_id 重复（文件内查重 + etcd 占位查重）、缺组件（如 game 需要 mongo 但未加载）启动即报错，fail-fast。

---

## 10. 工程结构

```
├── framework/                 # 框架层（自研薄框架，~2500 行核心）
│   ├── container/             # 组件容器与生命周期
│   ├── service/               # actor 服务模型（mailbox/dispatch）
│   ├── router/                # 进程内路由 + 透明分发（扁平 service_id 路由表）
│   ├── rpc/                   # gRPC 传输桥（Transport 服务实现）
│   ├── discovery/             # 服务发现接口 + etcd 实现（world 前缀 watch）
│   ├── network/               # tcp/ws/kcp 统一抽象
│   ├── protocol/              # 信封、客户端包协议
│   ├── session/               # 会话管理与断线重连
│   ├── broadcast/             # 频道式广播（订阅/扇出）
│   ├── step/                  # 顺序异步流程编排（附录 C）
│   └── task/                  # 异步任务池（AsyncCall 回调再入队）
├── components/                # 基础设施组件
│   ├── mysql/  mongo/  redis/  etcd/  metrics/ ...
│   └── gametab/               # 策划配置组件：加载/索引/热更（§3.4）
├── services/                  # 业务服务
│   ├── gate/
│   ├── game/
│   │   └── modules/           # user/ bag/ mail/ ...
│   ├── scene/
│   │   └── modules/           # aoi/ move/ ...
│   └── cross/                 # "跨服 world"的业务服务（room/ arena/ rank/ ...，作为普通 world 部署）
├── proto/                     # protobuf 定义
│   ├── internal/              # 内部信封
│   └── client/                # 客户端协议（option (msgid) 标注消息号）
├── tools/
│   ├── rpcgen/                # 方法路由代码生成：扫导出接口 → 消息号/stub/注册胶水/名称表（§5.4）
│   ├── protoc-gen-msgid/      # 客户端消息号生成（与 rpcgen 共用 msgid.lock 注册表）
│   └── luban (外部依赖)        # 策划表导出：xlsx → JSON + 强类型 Go 代码
├── data/
│   └── tables/                # 策划配置 JSON（hero.json / item.json / version.json）
├── cmd/
│   └── server/main.go         # 入口：读配置 → 装组件 → 起服务
└── etc/                       # 配置文件
```

---

## 11. 关键设计决策记录

| 决策      | 结论                             | 理由                                                                                           |
| ------- | ------------------------------ | -------------------------------------------------------------------------------------------- |
| 框架路线    | 自研薄框架                          | due 实例模型过重（实例间必走 gRPC link），与"服务=协程、同进程 channel 直投"冲突；mqant/pitaya 的 RPC 基于 NATS 不满足 gRPC 需求 |
| 串行模型    | Actor（mailbox + 单 dispatch 协程） | 业界验证过的免锁模型，due/erlang/skynet 同款                                                              |
| 同进程通信   | channel 直投，零序列化                | 经确认接受；性能与简洁性最优                                                                               |
| 跨进程通信   | 单信封 gRPC（Deliver/Push 两方法）     | 接口收敛，路由策略在框架层统一                                                                              |
| 服务间调用 API | 异步回调（stub.Method(req, cb)），回调回环调用方 mailbox | 阻塞式 Call 会卡死 dispatch 协程，与串行模型根本矛盾；回调在调用方串行上下文执行 |
| 服务间路由   | service.module.method 方法路由，接口声明式导出 | Module 的导出接口即导出清单（§3.3）；消息号由 rpcgen 自动分配+全局查重，业务不手写编号；wire 仍为 int32 |
| Module 注册 | 业务代码注册，注册时指定模块名            | Module 不进 yaml——挂哪些模块是代码期决策，类型安全；yaml 只控制进程启哪些服务；模块名仅用于可读名显示（§3.3、§5.4） |
| 调用方 client | 服务级聚合 client（方案 A）+ 目录约定扫描 | rpcgen 按 `services/{service}/modules/*/` 目录约定聚合一个服务的全部模块接口为一个 client，模块作分组字段（`game.To(id).Bag.QueryItem`）；调用方每服务持有一个 client，新增模块调用方零改动；同名方法由分组字段天然隔离（§5.2、§5.4） |
| SyncCall | 保留，限非 dispatch 协程，dispatch 中调用即 panic | 工作协程里写顺序代码更方便；goid 检测把误用挡在开发期 |
| 慢 IO 处理 | AsyncCall 回调风格 + 泛型 + Step 链   | Promise 的 Wait 会阻塞 dispatch 协程破坏串行，Then 本质是回调；分析见附录 C                                        |
| 客户端协议   | TCP/WS/KCP 可配置，统一连接抽象          | 经确认；protobuf 负载                                                                              |
| 网络库     | 标准库 net                        | 2000 连接量级下 gnet 无收益且有 API 约束与 Windows 开发问题；分析见附录 B                                           |
| 客户端消息号 | protoc 插件生成，与 rpcgen 共用注册表 | 客户端上行不走方法路由，消息号与服务间方法号共用 msgid.lock，统一查重 |
| 广播      | 框架内频道式广播                       | 经确认不走 Redis Pub/Sub；消息量 = 进程数                                                                |
| 跨服模型    | 框架无跨服概念：跨服 = 普通 world      | 删除域/分组等框架设施；单服用 `watch_worlds` 白名单发现其他 world，寻址与普通调用无差别（§7）；赛季制 = 新开 world，生命周期即进程部署与下线 |
| service_id | 数字（uint64），配置规划 + etcd 事务占位 | 号段约定 `worldID×100万+序号`，框架视 ID 为不透明数字；全局唯一由 etcd notExists 事务保证，撞号启动即失败（§5.5）；服务名仅显示用，不上 wire |
| 服务寻址    | 调用方显式 `.To(service_id)`           | 框架不做隐式负载均衡/哈希分流；目标来自响应句柄、`Instances()` 列举或调度下发（§5.2） |
| 进程配置    | node.yaml 每进程一份，可承载多 world（形态 B） | worlds 数组按 world 分组配置服务与 ID；`watch_worlds` 在 world 级，语义为"这个服玩哪些跨服玩法"（§9） |
| 玩家跨服接入 | 本服代理转发（方案 A）                  | 玩家连接始终在本服 gate，本服 game 代理转发到跨服 world；复用重连逻辑、安全边界清晰；预留直连方案切换（§7.3） |
| 断线重连    | 默认同 gate 重连                    | 会话不跨 gate 迁移，初版简化                                                                            |
| 热更新     | 代码不热更；策划配置热更                  | 代码走滚动重启；策划配置走 gametab 原子切换热更（§3.4）                                                        |
| 策划配置    | Excel→JSON（Luban 导出）+ 强类型代码生成 | JSON 为运行时唯一数据源；热更原子切换、失败保留旧表、通知回环 mailbox 保持串行（§3.4）；Luban 为 .NET 工具，仅在导出环节使用 |
| MongoDB   | 主存储：承载玩家数据；MySQL 组件保留可选    | 玩家数据逐组件分表（组件→集合映射）；跨组件一致性用 WAL 道具/货币流水 + 幂等重放 + 对账修复（§3.5） |
| 玩家实体    | Entity + 轻充血数据组件，逻辑在 Module    | 组件承载数据并可带自身不变量方法（禁 IO、禁跨组件依赖）；跨组件联动走实体内事件；逐组件分表，非全落库（§3.5） |
| 容量目标    | 单进程 2000 在线玩家                  | 作为网络层与 mailbox 容量设计基线                                                                        |

---

## 12. 待定问题（Open Questions）

1. **压测验证**：2000 玩家模型下（假设人均 5~10 msg/s 上行 + 场景内广播）需要一次原型压测，验证 mailbox 容量、单 dispatch 协程 CPU 占用、GC 表现。建议在框架骨架完成后第一个做。
2. **跨服 world 数据存储**：跨服排行（rank）用 Redis ZSET 还是 Mongo？跨服房间状态是否需要持久化（断线后战场恢复）？多个跨服 world 并存时存储是独立实例还是共享集群按 world 分 db？待具体玩法确定。
3. **跨服匹配的准入校验**：匹配服务需要玩家战力等数据，是本服 game 随请求带快照，还是跨服 world 回查本服？（前者简单，后者数据新；建议前者。）
4. **广播可靠性边界**：当前定义为尽力投递。是否有业务（如跨服战场帧）需要有序/可靠的进程间广播？如有，需为特定频道加 seq + 重传，代价较大，建议尽量用 Call/Push 替代。
5. **策划配置大表性能**：JSON 文本解析在单表十万行以上时加载/热更耗时明显（预计数百 ms~秒级）。若实际出现大表，切换到 Luban 的 bin/protobuf 二进制导出格式，或热更改为增量加载。初版按 JSON 实现。
6. **MongoDB 运维方案**：玩家数据主存储确定后，副本集部署规格、备份策略（oplog/定时快照）、慢查询监控需要一份运维方案；WAL 流水集合的写入量级与归档策略（按天分片）建议并入 §12.1 的原型压测一起验证。
7. **跨服 world 的编组与运营**：框架层面赛季制跨服 = 新开 world + 各单服更新 `watch_worlds` 配置。但"哪些区编入哪个跨服 world、何时开赛"的编组数据本身存哪（etcd 配置 key / Mongo）、`watch_worlds` 变更如何不重启进程生效（viper 热加载 + 动态增删 watch），需要一套运维约定，初版建议 etcd 配置 key + GM 命令触发 reload。
8. **WAL 修复 job 的执行者与并发约束**：修复 job 重放"邮件领取"时，若该玩家正在线操作背包，会破坏"同一玩家串行"的铁律。需明确：修复只针对离线玩家执行，还是把重放请求路由进 game 服务的 mailbox 走正常串行路径；job 本身的单例/分片也要定。
9. **实体加载中/离线被访问的行为**：登录加载的 AsyncCall 完成前，上行消息就到了——排队还是拒绝？好友查看离线玩家资料、公会成员列表这类"访问离线玩家"的需求走什么路径（拉起实体 or 只读快照直查库）？两条都要给答案。
10. **`Instances()` 跨 world 同名服务混淆**：world 1 和 world 9001 都部署了 `game` 类型服务时，按名字过滤会返回两个 world 的实例混在一起。`Instances()` 需要 world 过滤参数（默认本 world）。
11. **etcd 双写一致性**：`/serviceids/` 占位和 `/worlds/` 发现记录必须同一个事务完成，否则一半成功会留僵尸占位（ID 被占但路由找不到，或反过来）。
12. **lease 10s 与 GC 停顿**：进程 STW 或 CPU 打满超过 10s 会被误摘流。需要续租失败自愈（重新注册）+ 调用方对 `ErrInstanceGone` 的有限重试约定。
13. **可读名的一致性来源**：rpcgen 的名称表按目录生成（`modules/bag`），但运行时模块名来自 `AddModule(s, "bag", ...)`——两者可能写岔。应以其中一个为唯一来源，另一个做启动校验。

---

## 附录 A：开源框架评估结论（2026-11-25）

| 维度             | dobyte/due v2.6.x                                        | liangdas/mqant | topfreegames/pitaya |
| -------------- | -------------------------------------------------------- | -------------- | ------------------- |
| star / 维护      | 999，活跃（2026-11 有提交）                                      | 一般             | 2850，有维护            |
| 组件化            | ✅ 容器+组件                                                  | ✅ module       | ✅                   |
| 业务串行/actor     | ✅ 完整 actor（源码确认：独立 messageQueue+taskQueue，单 dispatch 协程） | 部分             | 无保证                 |
| 跨进程 gRPC       | ✅ transport/grpc                                         | ❌ NATS         | ❌ NATS              |
| 同进程 channel 直投 | ❌ 实例间统一走 RPC link（loopback）                              | ❌              | ❌                   |
| 服务=协程的轻量模型     | ❌ 实例为重量级（独立端口/注册项）                                       | ❌              | ❌                   |
| etcd 发现        | ✅ registry/etcd                                          | ✅              | ✅                   |
| 多协议 gate       | ✅ TCP/WS/KCP/QUIC                                        | MQTT           | TCP/WS              |
| 断线重连           | ✅ Reconnect 事件                                           | 需自研            | 需自研                 |

结论：三个框架均存在与需求的结构性冲突，**自研薄框架**，due 的 actor/router/registry 实现作为主要参考。

---

## 附录 B：网络库选型分析（目标：单进程 2000 玩家）

| 维度          | 标准库 `net`（**选定**）       | `panjf2000/gnet`      | `lesismal/nbio` |
| ----------- | ----------------------- | --------------------- | --------------- |
| 模型          | netpoller + 每连接 2 协程    | 事件循环，少量协程             | 事件循环，少量协程       |
| 2000 连接的协程数 | ~4000（无压力）              | ~CPU 核数               | ~CPU 核数         |
| 内存          | 每连接读写缓冲，中等              | 最省（连接数极大时优势明显）        | 较省              |
| 吞吐          | 2000 连接下远超需求（瓶颈在业务不在网络） | 10w+ 连接量级才有意义         | 同左              |
| API 约束      | 无，常规阻塞式写法               | 回调跑在事件循环协程、禁止阻塞、写需异步化 | 类似 gnet         |
| Windows 开发  | ✅ 原生                    | ❌ 回退标准库，开发/生产行为不一致    | 回退标准库           |
| 心智负担/踩坑面    | 最小                      | 较大                    | 中等              |

**结论：标准库 `net`。** 2000 连接/进程下 gnet 的收益（百万连接级的内存与协程开销）体现不出来；4000 个 IO 协程对 runtime 是常规负载；架构中 IO 协程只做"解码 → 投 mailbox"，阻塞式写法最简单可靠。`network.Server` 接口已做抽象，未来连接数到 5w+ 量级再换 gnet，上层零改动。KCP 由 xtaci/kcp-go 提供，其本身为单协程轮询模型，不受此选型影响。

---

## 附录 C：DB 异步化编程范式分析（AsyncCall 回调 vs Future/Promise）

| 维度            | 回调风格（**选定**）                     | Future/Promise                            |
| ------------- | -------------------------------- | ----------------------------------------- |
| 与串行模型兼容性      | ✅ 回调闭包投回 mailbox，在 dispatch 协程执行 | ❌ `future.Wait()` 阻塞 dispatch 协程，整个服务消息卡死 |
| Promise 的可用形态 | —                                | 只能 `.Then(cb)`，本质仍是回调，多一层封装无收益            |
| 多层异步可读性       | 嵌套深（callback hell），用 Step 链缓解    | `.Then()` 链略平，但 Go 无 async/await，优势有限     |
| 类型安全          | 泛型 `AsyncCall[T]` 即可             | 需泛型 Promise 库，实现笨重                        |
| 实现成本          | 框架自带                             | 额外依赖/自研，收益不成比例                            |

**结论：回调风格为基础 API，配两个缓解措施：**

1. **泛型回调**：`AsyncCall[T any](work func() (T, error), cb func(T, error))`，类型安全；
2. **Step 链**：多步顺序流程（查库 → 校验 → 写库 → 回包）用编排器消除嵌套，每一步仍是回调节点、都在 dispatch 协程串行执行：

```go
step.New(svc).
    Then(func(s *step.State) error { return loadUser(s, uid) }).   // 可含 AsyncCall
    Then(func(s *step.State) error { return checkBag(s) }).
    Then(func(s *step.State) error { return saveAndReply(s) }).
    OnFail(func(err error) { replyErr(err) }).
    Run()
```

注：想要 `await` 式写法只有 skynet/Lua 式真协程挂起恢复，Go 在共享 dispatch 协程上实现挂起的代价远大于收益，不引入。

**同理适用于服务间调用**：跨服务 Call 同样禁止阻塞 dispatch 协程，故主 API 为异步回调（§5.2）；唯一例外是受管制的 `SyncCall`，限非 dispatch 协程使用，dispatch 中调用即 panic（goid 检测）。
