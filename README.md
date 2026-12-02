# Go 游戏服务端框架

自研薄框架 + 组装成熟开源组件。设计文档见 `doc/game-server-design.md`（v0.11），技术规格见 `spec/spec.md`。

## 目录结构

```
framework/     # 框架层
  envelope/    #   统一消息信封 + 错误码
  service/     #   Actor 服务模型（mailbox + 单 dispatch 协程 + panic 隔离）
  router/      #   消息路由（本进程 channel 直投 / 跨进程 transport）
  transport/   #   跨进程传输（TCP+gob，接口对齐 gRPC 语义）
  rpc/         #   业务侧异步调用 API（Call/Send + pending 配对 + 超时）
  discovery/   #   服务发现抽象 + 内存实现
  broadcast/   #   频道广播（本进程 fanout）
  container/   #   基础设施组件容器（生命周期 + 依赖注入）
  msgid/       #   消息号中央注册表（msgid.lock 分配 + 查重）
  network/     #   接入层连接抽象 + TCP 服务（长度包头 + 空闲超时）
  protocol/    #   客户端帧编解码（route + seq + payload）+ 内部消息号
  token/       #   登录 token 签发/校验（HMAC，绑定 uid+gate）
  entity/      #   玩家实体 + 轻充血组件 + 实体内事件总线 + 组件工厂
  store/       #   组件存储抽象（逐组件分表）+ 内存实现
    mongostore/#     基于 mongo 的 Repository 实现
  wal/         #   操作流水 + 幂等重放 + 对账修复
  log/         #   统一日志出口（标准库，后续换 zap）
components/    # 基础设施组件
  mongo/       #   主存储（mongo-driver 封装）
  redis/       #   缓存 + 分布式锁（go-redis 封装）
  etcd/        #   服务发现（etcd 组件 + discovery 实现，lease 保活 + watch）
  gametab/     #   策划配置表（JSON + fsnotify 热更 + 原子切换）
tools/         # 工具链
  rpcgen/      #   代码生成器（扫 api.go 导出接口 → 消息号 + stub + 注册胶水）
services/      # 业务层
  gate/        #   gate 接入服务（连接/会话/token/seq 去重/补发/顶号）
  game/        #   game 服务（modules/bag + modules/user + player 实体 + gen 生成代码）
  cross/       #   跨服服务（modules/room + gen 生成代码，跨服 = 普通 world）
cmd/server/    # all-in-one 框架示例（跨服务调用）
cmd/gate-demo/ # M3 接入层集成 demo（登录→业务→断线重连→顶号）
cmd/m4-demo/   # M4 业务层 demo（实体加载→落库→WAL→崩溃对账幂等）
cmd/cross-demo/# M5 跨服 demo（双进程跨进程 Call / 结算回传 / 跨进程广播）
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

`cmd/server` 演示三条链路：跨服务 Call/Reply、handler 内发起调用（`ctx.Invoke().Call`）、频道广播 fanout。
`cmd/gate-demo` 演示真实 TCP 客户端连 gate：登录 → 查背包 → 断线 → 重连补发 → 顶号踢旧。
`cmd/m4-demo` 演示实体加载、逐组件落库、WAL 一致性操作、崩溃后对账重放幂等。
`cmd/cross-demo` 演示单进程内两个 router+transport 走真实 TCP：跨进程 Call、结算回传本服发奖、跨进程频道广播。

## 代码生成（rpcgen）

修改/新增 `services/{service}/modules/*/api.go` 后，重新生成：

```bash
go run ./tools/rpcgen -root . -service game    # 生成 services/game/gen
go run ./tools/rpcgen -root . -service cross   # 生成 services/cross/gen
```

生成 `services/game/gen/` 下四个文件：消息号常量、调用方 stub、注册胶水、可读名映射。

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

> 说明：因环境无 protoc，跨进程传输用标准库 TCP+gob 实现，接口对齐 gRPC 的 Deliver/Push 语义，待引入 protoc/buf 后提供 gRPC 实现无缝替换；rpcgen 生成的 stub 同样先以 gob 编解码，后续换 protobuf 后仅需改生成器与传输层。
