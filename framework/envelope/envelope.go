// Package envelope 定义框架统一消息信封。
//
// 对应设计文档 §5.1 的 Envelope。M1 阶段以纯 Go struct + gob 编码实现，
// 字段与 protobuf 定义一一对应，待 M2 引入 protoc/buf 工具链后替换为生成代码，
// wire 格式迁移不影响上层。
package envelope

import (
	envelopepb "github.com/kkk/gameserver/gen/envelope"
	"google.golang.org/protobuf/proto"
)

// Kind 标识消息在路由层的行为语义，对应设计文档 Transport 的 Deliver/Push 区分。
type Kind uint8

const (
	// KindCall 请求-响应：目标服务处理后须回响应（Deliver）。
	KindCall Kind = iota
	// KindReply 响应：Call 的返回，按 Seq 配对到调用方 pending。
	KindReply
	// KindSend 单向：尽力投递，不回响应（Push）。
	KindSend
	// KindBroadcast 频道广播：本进程 fanout + 跨进程按进程去重，尽力投递。
	KindBroadcast
)

// Envelope 统一消息信封。
//
// 说明：设计文档 §5.1 未列 Kind 字段，Kind 是框架内部路由标志，
// 用于在进程内/跨进程区分 Call/Reply/Send，属于实现细节而非业务协议。
type Envelope struct {
	Kind      Kind   // 消息行为语义
	Channel   string // 广播频道名（仅 KindBroadcast 使用）
	SrcID     uint64 // 来源服务实例 ID
	DstID     uint64 // 目标服务实例 ID（广播为 0）
	Route     int32  // 消息号 / 方法号
	Seq       int64  // 请求序号（响应配对）
	UID       int64  // 关联玩家
	Payload   []byte // 业务消息负载（protobuf 序列化，M1 为占位字节）
	ReplyCode int32  // 响应错误码
	TraceID   uint64 // 链路追踪 ID
}

// 响应错误码，对应设计文档的 ErrInternal / ErrBusy / ErrTimeout / ErrInstanceGone。
const (
	CodeOK           int32 = 0
	CodeInternal     int32 = 500
	CodeBusy         int32 = 503
	CodeTimeout      int32 = 504
	CodeInstanceGone int32 = 410
	CodeNotFound     int32 = 404
)

// ToPB 转为 protobuf 信封（跨进程传输用）。
func (e *Envelope) ToPB() *envelopepb.Envelope {
	return &envelopepb.Envelope{
		Kind:      uint32(e.Kind),
		Channel:   e.Channel,
		SrcId:     e.SrcID,
		DstId:     e.DstID,
		Route:     e.Route,
		Seq:       e.Seq,
		Uid:       e.UID,
		Payload:   e.Payload,
		ReplyCode: e.ReplyCode,
		TraceId:   e.TraceID,
	}
}

// FromPB 从 protobuf 信封还原。
func FromPB(pb *envelopepb.Envelope) *Envelope {
	return &Envelope{
		Kind:      Kind(pb.Kind),
		Channel:   pb.Channel,
		SrcID:     pb.SrcId,
		DstID:     pb.DstId,
		Route:     pb.Route,
		Seq:       pb.Seq,
		UID:       pb.Uid,
		Payload:   pb.Payload,
		ReplyCode: pb.ReplyCode,
		TraceID:   pb.TraceId,
	}
}

// Encode 将信封 protobuf 编码为字节流（跨进程传输用）。
func (e *Envelope) Encode() ([]byte, error) {
	return proto.Marshal(e.ToPB())
}

// DecodeEnvelope 从字节流 protobuf 解码出信封。
func DecodeEnvelope(data []byte) (*Envelope, error) {
	var pb envelopepb.Envelope
	if err := proto.Unmarshal(data, &pb); err != nil {
		return nil, err
	}
	return FromPB(&pb), nil
}
