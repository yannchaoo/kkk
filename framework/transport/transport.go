// Package transport 定义跨进程传输层。
//
// 设计文档以 gRPC（Deliver/Push）作为跨进程传输。M1 阶段因环境无 protoc，
// 采用标准库 TCP + gob 流式编解码实现，接口对齐 gRPC 语义；M2 引入 protoc/buf
// 工具链后，可提供 gRPC 实现无缝替换，上层（router/rpc）无需改动。
//
// 职责单一：按 addr 收发 Envelope 字节流，不做 service_id → addr 的解析（由 router 负责）。
package transport

import "github.com/kkk/gameserver/framework/envelope"

// Receiver 收到跨进程 Envelope 时的回调（由 router 注入）。
type Receiver func(env *envelope.Envelope)

// Transport 跨进程传输接口。
type Transport interface {
	// Send 把 Envelope 发送到指定地址（连接池复用，尽力投递）。
	Send(addr string, env *envelope.Envelope) error
	// SetReceiver 注册收到消息的回调。
	SetReceiver(r Receiver)
	// Serve 启动监听，阻塞式 accept（内部起 goroutine 处理连接）。
	Serve(addr string) error
	// Close 关闭监听与所有连接。
	Close() error
}
