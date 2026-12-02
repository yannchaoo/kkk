// Package network 提供接入层连接抽象与服务端（spec §4.7）。
//
// M3 实现 TCP（标准库 net + 4B 长度包头）；WebSocket/KCP 预留接口，后续按同样
// Conn/Server 抽象补齐，对上层（gate）透明。
package network

import "errors"

// ErrFrameTooLarge 单帧超过最大长度限制。
var ErrFrameTooLarge = errors.New("network: frame too large")

// MaxFrameSize 单帧最大长度（1MB）。
const MaxFrameSize = 1 << 20

// Conn 一条接入连接，按"帧"读写（长度包头由实现层处理）。
type Conn interface {
	// Read 读取一帧负载（阻塞，直到读到完整帧或连接关闭）。
	Read() ([]byte, error)
	// Write 写入一帧负载（自动加长度包头，并发安全）。
	Write(data []byte) error
	// Close 关闭连接。
	Close() error
	// RemoteAddr 对端地址。
	RemoteAddr() string
}

// Server 接入服务端。
type Server interface {
	// Listen 开始监听。
	Listen(addr string) error
	// OnConnect 注册连接建立回调。
	OnConnect(fn func(Conn))
	// OnClose 注册连接关闭回调。
	OnClose(fn func(Conn))
	// Close 关闭服务端与所有连接。
	Close() error
}
