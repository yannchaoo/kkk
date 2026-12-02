// Package protocol 定义客户端消息帧编解码（spec §8.1）。
//
// 帧布局（外层 4B 长度包头由 network 层负责，这里指帧负载）：
//
//	| 4B 消息号(route) | 8B 序号(seq) | payload |
//
// payload 为业务层已编码的字节（M3 用 gob，M4 起换 protobuf），gate 不解析透传。
// 服务端与测试客户端共用本编解码。
package protocol

import (
	"encoding/binary"
	"errors"
)

// ErrInvalidFrame 帧长度不足。
var ErrInvalidFrame = errors.New("protocol: invalid frame")

// HeaderSize 帧头长度：4B route + 8B seq。
const HeaderSize = 12

// 框架内部消息号（负数区间，与 rpcgen 分配的正数消息号隔离）。
const (
	// RouteInternalKick game -> gate：通知踢下线（顶号或强制下线）。
	RouteInternalKick int32 = -1
)

// Frame 客户端消息帧。
type Frame struct {
	Route   int32
	Seq     int64
	Payload []byte
}

// Encode 编码为帧负载（不含外层长度包头）。
func (f *Frame) Encode() []byte {
	buf := make([]byte, HeaderSize+len(f.Payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(f.Route))
	binary.BigEndian.PutUint64(buf[4:12], uint64(f.Seq))
	copy(buf[HeaderSize:], f.Payload)
	return buf
}

// DecodeFrame 从帧负载解析。
func DecodeFrame(data []byte) (*Frame, error) {
	if len(data) < HeaderSize {
		return nil, ErrInvalidFrame
	}
	return &Frame{
		Route:   int32(binary.BigEndian.Uint32(data[0:4])),
		Seq:     int64(binary.BigEndian.Uint64(data[4:12])),
		Payload: data[HeaderSize:],
	}, nil
}
