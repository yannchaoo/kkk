# Go 游戏服务端框架

自研薄框架 + 组装成熟开源组件。设计文档见 `doc/game-server-design.md`（v0.11），技术规格见 `spec/spec.md`。

## 目录结构

```
framework/     # 框架层
  envelope/    #   统一消息信封 + 错误码
  service/     #   Actor 服务模型（mailbox + 单 dispatch 协程 + panic 隔离）
  router/      #   消息路由（本进程 channel 直投 / 跨进程 transport）
  transport/   #   跨进程传输（gRPC：Deliver/Push + protobuf 信封；TCP 实现保留为备选）
  rpc/         #   业务侧异步调用 API（Call/Send + pending 配对 + 超时）
  discovery/   #   服务发现抽象 + 内存实现
  broadcast/   #   频道广播（本进程 fanout / center 统一转发 / 跨进程）
  container/   #   基础设施组件容器（生命周期 + 依赖注入）
  msgid/       #   消息号中央注册表（msgid.lock 分配 + 查重）
  network/     #   接入层连接抽象 + TCP/WebSocket/KCP 三协议服务
  protocol/    #   客户端帧编解码（route + seq + payload）+ 内部消息号
  token/       #   登录 token 签发/校验（HMAC，绑定 uid+gate）
  entity/      #   玩家实体 + 轻充血组件 + 实体内事件总线 + 组件工厂
  store/       #   组件存储抽象（逐组件分表）+ 内存实现
    mongostore/#     基于 mongo 的 Repository 实现
  wal/         #   操作流水 + 幂等重放 + 对账修复（Memory / Mongo）
  timer/       #   内存定时调度器（At / Every / DailyAt）
  metrics/     #   prometheus 指标与 /metrics 端点
  step/        #   顺序异步流程编排（Then / ThenAsync / OnFail）
  config/      #   node.yaml 节点配置解析、校验与 fsnotify 热加载
  app/         #   配置驱动装配（读配置 → 组件 → 服务 → 路由 → 优雅停机）
  log/         #   统一日志出口（标准库，可选 zap 后端）
components/    # 基础设施组件
  mongo/       #   主存储（mongo-driver 封装）
  redis/       #   缓存 + 分布式锁（go-redis 封装）
  etcd/        #   服务发现（discovery 实现：双写 + 热更发现 + lease 自愈）+ 选主（Campaign/RunWithLeader）
  mysql/       #   可选关系库组件（database/sql + mysql 驱动，连接池参数可配）
  gametab/     #   策划配置表（JSON + fsnotify/etcd 信号热更 + 增量重载 + 原子切换）
tools/         # 工具链
  protogen/    #   proto → .pb.go 生成器（protocompile，无需 protoc/buf）
  rpcgen/      #   代码生成器（扫 api.go 导出接口 → 消息号 + stub + 注册胶水 + 可读名校验）
proto/         # proto 定义（envelope / bag / user / room / match / group / rank）
gen/           # protobuf 生成代码（*pb 包）
services/      # 业务层
  gate/        #   gate 接入服务（连接/会话/token/seq 去重/补发/顶号）
  game/        #   game 服务（modules/bag + modules/user + player 实体 + gen 生成代码）
  cross/       #   跨服服务（modules/{room,match,group,rank} + store 存储 + gen 生成代码，跨服 = 普通 world）
cmd/server/    # all-in-one 框架示例（跨服务调用）
cmd/gate-demo/ # M3 接入层集成 demo（登录→业务→断线重连→顶号）
cmd/m4-demo/   # M4 业务层 demo（实体加载→落库→WAL→崩溃对账幂等）
cmd/cross-demo/# M5 跨服 demo（双进程跨进程 Call / 结算回传 / 跨进程广播）
cmd/loadtest/  # 单进程容量压测（N 玩家登录+请求，输出 QPS/延迟/内存）
doc/           # 设计文档
spec/          # 技术规格
msgid.lock     # 消息号分配表（纳入版本库，已分配号永不回收）
```

## 快速开始

```bash
go run ./cmd/server      # 框架核心链路
go run ./cmd/gate-demo   # 接入层全链路（登录 / 业务 / 断线重连 / 顶号）
go run ./cmd/m4-demo     # 业务层实体 + WAL 对账
go run ./cmd/cross-demo  # 跨服：跨进程 Call / 结算回传 / 跨进程广播
```

`cmd/server` 与 `cmd/gate-demo` 为**配置驱动**：读取 `etc/node.yaml` 决定服务列表、service_id、mailbox_size、session_ttl、监听地址，通过 `framework/app` 装配（组件 → 服务 → 路由），业务只需为每个服务名注册一个 `Spawn` 工厂。demo 用 `SkipInfra` + 内存发现，不连真实 mongo/redis/etcd。

`cmd/server` 演示三条链路：跨服务 Call/Reply、handler 内发起调用（`ctx.Invoke().Call`）、频道广播 fanout。
`cmd/gate-demo` 演示真实 TCP 客户端连 gate：登录 → 查背包 → 断线 → 重连补发 → 顶号踢旧。
`cmd/m4-demo` 演示实体加载、逐组件落库、WAL 一致性操作、崩溃后对账重放幂等。
`cmd/cross-demo` 演示单进程内两个 router+transport 走真实 TCP：跨进程 Call、结算回传本服发奖、跨进程频道广播。

## 代码生成

**1) proto → pb（protogen）**：修改 `proto/` 下的 .proto 后重新生成 pb：

```bash
go run ./tools/protogen -proto proto -out gen
```

生成 `gen/envelope`、`gen/bag`、`gen/user`、`gen/room`（包名 envelopepb/bagpb/userpb/roompb）。
protogen 用 protocompile 直接驱动 protoc-gen-go，**无需 protoc 或 buf**。

**2) api.go → rpc stub（rpcgen）**：修改/新增 `services/{service}/modules/*/api.go` 后：

```bash
go run ./tools/rpcgen -root . -service game    # 生成 services/game/gen
go run ./tools/rpcgen -root . -service cross   # 生成 services/cross/gen
```

生成消息号常量、调用方 stub、注册胶水、可读名映射。业务 DTO 以 Go 类型别名引入 pb 类型（如 `type QueryItemReq = bagpb.QueryItemReq`），接口签名保持不变。

## 测试

```bash
go test ./...
```

## 当前进度

- **M1 框架骨架（已完成）**：envelope / service(actor) / router / rpc / transport / discovery / broadcast / container，进程内 channel 直投与跨服务异步调用全链路跑通，含 panic 隔离、mailbox 背压分级等关键语义。
- **M2 基础设施 + 工具链（已完成）**：msgid 消息号注册表；rpcgen 代码生成器（消息号 + 聚合 stub + 注册胶水 + 可读名）；gametab 配置热更（fsnotify + 原子切换 + 失败保留旧表）；redis / mongo / etcd 组件封装；etcd 服务发现实现（lease 保活 + watch + 事务占位撞号 fail-fast）。
- **M3 接入层（已完成）**：network 连接抽象 + TCP 服务（长度包头 + 空闲超时）；客户端帧协议；gate 接入服务（上行转发 / 下行回写）；会话绑定（uid↔gate/game）；token 签发与校验（HMAC）；登录鉴权 + 顶号仲裁（重连带有效 token 不踢、顶号踢旧）；断线重连（会话保留 120s + seq 补发）；上行 seq 环形窗口去重。
- **M4 业务层（已完成）**：Entity + 轻充血组件 + 实体内事件总线；Repository 存储抽象（逐组件分表 + 内存/mongo 实现）；WAL 操作流水 + 幂等重放 + 对账修复；player 实体管理（加载/落库/AddGold 走 WAL）；cmd/m4-demo 验证崩溃对账幂等。
- **M5 跨服与广播（已完成）**：Envelope.Channel + router 跨进程广播派发（DstID=0 经 broadcastHandler）；broadcast 跨进程（消息量=进程数，按 addr 去重，对端 fanout）；discovery.ListWorld 按 world 发现；跨服 room 服务（cross/gen）；cmd/cross-demo 双进程验证跨进程 Call、结算回传本服发奖、跨进程频道广播。
- **protobuf 化（已完成）**：Envelope 与业务 DTO 全部改为 protobuf 编解码（替代 gob）；跨进程传输与 RPC stub 均用 `proto.Marshal/Unmarshal`；proto 定义在 `proto/`，pb 代码在 `gen/`，生成器为 `tools/protogen`（protocompile，无需 protoc）。
- **gRPC 传输（已完成）**：`transport.GRPC` 基于 gRPC 运行时实现，Transport service 提供 Deliver/Push 两个方法；Deliver 投递 Envelope 后立即返回 ack，业务响应作为独立 Envelope 由对端反向 Deliver 送回（与框架"响应即消息"模型一致）；连接按地址复用（grpc.NewClient），demo 与跨进程广播测试均已切到 gRPC。TCP 实现保留为备选。
- **P0 补齐（已完成）**：
  - 优雅停机：`router.Stop()` 先对本地服务 `discovery.Deregister` 停止接新流量，再逆序停止服务、关闭传输；`gate.Stop()` 排空会话（关连接、清空映射、停清理协程）。demo 已改用该流程。
  - mongo WAL：`wal.Mongo` 以 `_id=op_id` 天然幂等去重，`MarkApplied` 更新 status，`Pending/PendingByUID` 按 at 升序扫描 init 流水，自动建对账索引；E11000 转 ErrDuplicate。
  - config 组件：`config.Load` 解析 node.yaml（process/worlds/services/etcd/mongo/redis/gametab），启动期校验 service_id 全局唯一（撞号 fail-fast）；示例见 `etc/node.yaml`。
  - 真实依赖集成测试：redis 用 miniredis（真实 Redis 协议，连接/读写/分布式锁）、discovery 用**嵌入式 etcd**（真实 lease/watch/撞号 fail-fast/注销）均通过。
- **配置驱动（已完成）**：`framework/app` 读 node.yaml 装配整套应用——按 `components` 加载并启动组件、按 `worlds/services` 调用业务注册的 `Spawn` 工厂创建并注册服务、统一启动/优雅停机；`cmd/server` 与 `cmd/gate-demo` 已改为配置驱动（服务列表/ID/参数全部来自 `etc/node.yaml`）。
- **etcd 发现自动接线（已完成）**：`app.Run` 在无显式传入 `Discovery` 时，若 `components` 含 `etcd` 则用 etcd 组件 client 自动构造 `etcd.Discovery`（先启动组件 → 再建 router），否则回退内存实现；`App.Discovery()` 暴露当前实现，停机时按序关闭自建发现。已用嵌入式 etcd 集成测试验证服务写入 `/serviceids/`。
- **etcd `/worlds/` 双写（已完成）**：Register 用**同一事务**同时写 `/serviceids/{id}`（全局唯一占位）与 `/worlds/{worldID}/services/{id}`（按 world 索引），撞号时两边都不写入；Deregister 事务双删。本地路由表仍从 `/serviceids/` watch 维护，`/worlds/` 作为按 world 查询的只读视图。
- **P2 收尾（已完成）**：
  - `discovery.Instances(name)`：按服务名列所有实例（跨 world 可用）。
  - etcd **lease 自愈**：KeepAlive 通道关闭后自动重新 Grant + 重新占位；rpc 对 `ErrInstanceGone` 做有限重试。
  - player **singleflight** 加载：同一 uid 并发 Load 只真正加载一次；`GetLoaded` 对未加载返回 `ErrNotLoaded`。
  - wal **后台修复循环** `Replayer.Run(ctx, interval)`：进程内单例，定期扫描 init 流水重放（跨进程需配合选主）。
  - **mysql 组件**：`database/sql` + go-sql-driver，连接池参数可配，接入 app。
  - **zap 日志后端**：`log.SetupZap(cfg)` 把输出接入 zap（JSON/console、级别），`log.Info.Printf` 等调用无需改动，`log.Reset()` 可恢复。
- **三协议接入（已完成）**：network 统一 Conn/Server 抽象——TCP 与 KCP 共用长度包头帧（`streamConn`），WebSocket 以单条 WS 消息为一帧；gate 按 node.yaml 的 `listen` 同时启动 tcp/ws/kcp；三协议 echo 测试与 gate-demo（三端口同时监听）验证通过。
- **实体生命周期（已完成）**：`entity.LoadComponent` 支持按组件懒加载（非核心组件首次访问时从存储恢复并缓存）；`player.Manager` 记录实体活跃时间，`EvictIdle`/`RunEvictor` 驱逐闲置实体（先落库脏组件再移除），在线操作通过 `Touch` 刷新活跃时间，实现"核心组件常驻、非核心懒加载、闲置回收"的分级管理。
- **压测（已完成，spec §13.2）**：`cmd/loadtest` 单进程启动 gate+game 并模拟 N 个玩家（`-server` 可常驻供独立进程压测）。实测（每玩家 50 次 QueryItem，均 100% 连接/登录/成功）：

| 配置 | QPS | P50 | P95 | P99 | 内存 Alloc | GC |
| --- | --- | --- | --- | --- | --- | --- |
| 500 玩家, 单分片 | 22k | 15ms | 21ms | 26ms | 8.5MB | 4 |
| 1000 玩家, 单分片 | 29k | 34ms | 39ms | 43ms | 17.7MB | 8 |
| 2000 玩家, 单分片 | 26.5k | 73ms | 86ms | 101ms | 20MB | 10 |
| **2000 玩家, 4 分片** | **52k** | **37ms** | **40ms** | **45ms** | **28.7MB** | **9** |

结论：单进程 2000 在线 100% 成功；**单 dispatch 协程是瓶颈**，改为 4 分片后 QPS 从 26.5k 翻倍到 52k、P99 从 101ms 降到 45ms（详见下条）。

- **dispatch 分片（已完成）**：`service.WithShards(n)` 把消息按 `uid % n` 路由到多个 dispatch 协程——**同一 uid 仍串行无锁，不同 uid 并行**；gate 与 game 均支持，由 node.yaml 的 `shards` 字段配置（默认 1）。这是压测暴露瓶颈后的定向优化：`cmd/loadtest -shards N` 可现场对比。
- **请求对象池（已完成）**：rpcgen 为每个请求类型生成 `sync.Pool`，handler 用 `*req = Type{}` 清零后复用、显式 `Put` 归还，避免每次 Unmarshal 分配请求结构。2000 玩家实测：QPS 45–51k、P99 45–61ms（较无池版本约 +10% QPS、-25% P99）。**踩坑记录**：初版用 `proto.Reset(req) + defer Put`，并发压测下反而严重劣化（P99 飙到 4s）；改为零值赋值 + 显式 Put 后恢复——说明对象池在热路径上与 defer/Reset 组合有坑，落地需实测。
- **定时调度器（已完成，spec §7.5）**：`framework/timer.Scheduler` 为内存最小堆调度（**不持久化**）——支持一次性（`At` 指定未来某刻）、固定间隔（`Every`）、每日某点（`DailyAt(5,0)` 即"每日 5 点、间隔 24h"）；到期投递走 `rpc.Send`，周期任务自动推进（跳过已过期周期、不补触发）。进程重启后任务失效，跨重启业务应改为"可重算"（持久化 `next_at`，启动时按当前时间重算）。
- **metrics（已完成，spec §4.2）**：`framework/metrics` 基于 prometheus 暴露 `kkk_dispatch_total`、`kkk_handler_duration_seconds`、`kkk_rpc_call_total`、`kkk_rpc_call_duration_seconds`、`kkk_gate_connections`、`kkk_gate_bytes_total`；service/rpc/gate 均已埋点；node.yaml 配 `metrics.addr` 后 app 自动启动 `/metrics`（promhttp 格式）。
- **WatchWorlds（已完成，spec §9）**：`discovery.WatchWorlds(ctx, worlds, fn)` 监听服务实例变更（跨 world）——`worlds` 为空监听全部、否则按 world 过滤，事件 `WorldEvent{World, Info, Added}`；Memory（订阅者 + Register/Deregister 通知）与 etcd（watch `/worlds/` 前缀，delete 从 key 解析出 world/id）两套实现；app 按 `world.watch_worlds` 自动启动监听。
- **config 热加载（已完成，spec §4.2）**：`config.Watch(path, onChange)` 用 fsnotify 监听文件所在目录（兼容编辑器"写临时文件再 rename"），100ms 防抖；`Load` 成功才回调原子替换，解析失败保留旧配置并告警、不中断监听；app 启动时 watch，`Stop` 时停止。
- **广播 center 模式（已完成，spec §5.6）**：`broadcast.center_addr` 配置——空 = 直接 fanout（按 addr 去重）；等于本进程 `grpc_addr` = 本进程是广播中心；填其他进程地址 = 发布先发给 center，由 center 本地 fanout 后统一转发给除来源外的其他进程（不回送来源，避免重复投递；来源由 `SrcID → discovery.Addr` 识别）。三节点（center + 两成员）测试验证每进程恰好收到一次、中心自身发布同样正常。
- **watch_worlds 热生效（已完成）**：config 热加载成功后 app 调用 `applyWatchWorlds`——取消旧的 watch ctx、按新的 `world.watch_worlds` 重新订阅（`Stop` 时一并取消）；测试验证旧 watch ctx 已取消、新 world 事件可达、旧 world 不再触发。
- **可读名校验 + 组件依赖 fail-fast（已完成，spec §14.13/§10）**：
  - rpcgen 生成 `ValidateRouteNames(svcName, routes)` 并在 `RegisterGame/RegisterCross` 末尾调用（返回 error）——运行时服务名必须等于生成时服务名、生成的每个消息号都必须已注册、已注册路由必须有可读名；不匹配启动失败（实际抓出了 cross-demo 服务名写成 `room` 的问题，已改为 `cross`）。`Service.Routes()` 提供已注册消息号快照。
  - `ServiceConfig.requires` 声明依赖组件；`config.Validate` 启动期校验：未知组件名、service_id 重复、所需组件未在 `components` 中加载均 fail-fast；`config/broadcast/metrics/timer` 为内置组件可声明（无需独立实例）。
  - `discovery.Instances(name, world)` 增加 world 过滤参数（world=0 表示全部），Memory 与 etcd 实现同步更新。
- **P2 接线补齐**：`gate` 的 `kkk_gate_bytes_total` 埋点（rx/tx 按成功读写字节数统计）；`replay_buffer` 配置传给 `SessionManager`（上行去重窗口 + 下行补发缓冲容量）；`gametab.etcd_signal` 接线——监听 etcd key `/gametab/signal`，Put 触发防抖重载（`SignalReload` 可发信号），app 在 etcd 组件启动后自动接线；spec §10/§11 配置示例与工程结构已与实现对齐。
- **in_cross 冻结态（已完成，spec §7.4）**：`entity.Entity` 增加 `inCross` 标记与 `SnapshotAll`；`player.Manager.EnterCross(ctx, uid)` 生成只读快照（`CrossSnapshot{uid, components}` JSON，随调用带给跨服）并冻结实体；冻结期间 `AddGold`/`Flush`/`Unload` 返回 `ErrInCross`、`EvictIdle` 跳过、WAL 重放延后；结算回传后 `ExitCross` 解冻，由本服唯一写点走 WAL 发奖。`cross-demo` 已演示该流程。
- **异步与阻塞范式（已完成，spec §5.2 / 附录 C）**：`service.AsyncCall[T]` 把慢 IO 放后台协程，完成后经 `SourceCallback` 消息（`Service.PostCallback`）回到 dispatch 协程执行回调；`framework/step` 链（`Then` / `ThenAsync` / `OnFail` / `Run`）编排多步流程，异步步骤的续作自动回 dispatch 协程；`Invoker.SyncCall` / `rpc.Manager.SyncCall` 提供受管制阻塞调用，`service.IsDispatchGoroutine()`（`petermattis/goid` 记录各 dispatch 协程 ID）在 dispatch 协程中调用即 panic，超时返回 `CodeTimeout`。
- **跨服匹配/编组/排行与存储（已完成，spec §9）**：`proto/{match,group,rank}` 生成 pb，`services/cross/modules/{match,group,rank,room}` 经 rpcgen 生成跨进程 stub（register 签名：group/match/rank/room）：`match` 支持入队准入校验（快照必填且 uid 一致、table_version 必填、同版本才配对）与按分数差最小配对；`group` 编组（容量、队长转移、空组解散）；`rank` 排行（按赛季 TopN + 个人排名）；`services/cross/store` 提供 Redis ZSET 排行（`RedisRank`）与 Redis JSON 房间状态（`RedisRoomStore`）及内存实现（miniredis 测试通过），room 模块支持 `SetStore` 恢复/持久化房间成员。
- **策划大表增量重载（已完成，spec §14.5）**：`gametab.Reload` 按 `mtime+size` 比对文件，未变化的表复用旧快照字节（不重读磁盘/不重新校验 JSON），只读变化/新增文件；`LastReloadReadFiles()` 可观测（3 万行大表测试：只改小表时读取文件数为 1）。
- **WAL 选主（已完成，spec §14.8）**：`components/etcd.Campaign` / `RunWithLeader` 基于 etcd campaign + lease 选主——多候选同 key 仅一个当选，退出/失联后自动接任；`RunWithLeader` 保证 WAL 修复循环等后台任务全服只有一个执行者（嵌入式 etcd 测试验证）。

> 说明：mongo 相关实现（mongostore、wal.Mongo）因环境无 mongod，仅完成编译与接口验证，需在真实 mongo 环境补一次端到端联调；MongoDB 运维方案（副本集/备份/慢查询/WAL 归档）见 spec §14.6。Deliver 采用"消息管道"语义（投递+ack，响应反向回传），而非同步等待业务响应——这与框架异步路由模型一致，同时获得 gRPC 的 HTTP/2 多路复用与连接池收益。
