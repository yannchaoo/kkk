# Go 游戏服务端框架

自研薄框架 + 组装成熟开源组件。设计文档见 `doc/game-server-design.md`（v0.11），技术规格见 `spec/spec.md`。

## 目录结构

```
framework/     # 框架层
  envelope/    #   统一消息信封 + 错误码
  service/     #   Actor 服务模型（mailbox + 单 dispatch 协程 + panic 隔离）
  router/      #   消息路由（本进程 channel 直投 / 跨进程 transport）
  transport/   #   跨进程传输（M1 为 TCP+gob，接口对齐 gRPC 语义）
  rpc/         #   业务侧异步调用 API（Call/Send + pending 配对 + 超时）
  discovery/   #   服务发现抽象 + 内存实现
  broadcast/   #   频道广播（M1 本进程 fanout）
  container/   #   基础设施组件容器（生命周期 + 依赖注入）
  msgid/       #   消息号中央注册表（msgid.lock 分配 + 查重）
  log/         #   统一日志出口（M1 标准库，后续换 zap）
components/    # 基础设施组件
  mongo/       #   主存储（mongo-driver 封装）
  redis/       #   缓存 + 分布式锁（go-redis 封装）
  etcd/        #   服务发现（etcd 组件 + discovery 实现，lease 保活 + watch）
  gametab/     #   策划配置表（JSON + fsnotify 热更 + 原子切换）
tools/         # 工具链
  rpcgen/      #   代码生成器（扫 api.go 导出接口 → 消息号 + stub + 注册胶水）
services/      # 业务层
  game/        #   game 服务（modules/bag 示例 + gen 生成代码）
cmd/server/    # all-in-one 最小可运行示例
doc/           # 设计文档
spec/          # 技术规格
msgid.lock     # 消息号分配表（纳入版本库，已分配号永不回收）
```

## 快速开始

```bash
go run ./cmd/server
```

输出演示三条链路：跨服务 Call/Reply、handler 内发起调用（`ctx.Invoke().Call`）、频道广播 fanout。

## 代码生成（rpcgen）

修改/新增 `services/{service}/modules/*/api.go` 后，重新生成：

```bash
go run ./tools/rpcgen -root . -service game
```

生成 `services/game/gen/` 下四个文件：消息号常量、调用方 stub、注册胶水、可读名映射。

## 测试

```bash
go test ./...
```

## 当前进度

- **M1 框架骨架（已完成）**：envelope / service(actor) / router / rpc / transport / discovery / broadcast / container，进程内 channel 直投与跨服务异步调用全链路跑通，含 panic 隔离、mailbox 背压分级等关键语义。
- **M2 基础设施 + 工具链（已完成）**：msgid 消息号注册表；rpcgen 代码生成器（消息号 + 聚合 stub + 注册胶水 + 可读名）；gametab 配置热更（fsnotify + 原子切换 + 失败保留旧表）；redis / mongo / etcd 组件封装；etcd 服务发现实现（lease 保活 + watch + 事务占位撞号 fail-fast）。
- **M3 接入层（待实现）**：gate 多协议 + 登录鉴权 + 会话绑定 + 断线重连 + 顶号 + 上行去重。
- **M4 业务层（待实现）**：game 服务 + 玩家实体 + 逐组件落库 + WAL 流水对账。
- **M5 跨服与广播（待实现）**：跨进程频道广播 + 跨服 world + 跨服玩法验证。

> 说明：因环境无 protoc，跨进程传输用标准库 TCP+gob 实现，接口对齐 gRPC 的 Deliver/Push 语义，待引入 protoc/buf 后提供 gRPC 实现无缝替换；rpcgen 生成的 stub 同样先以 gob 编解码，M3 换 protobuf 后仅需改生成器与传输层。
