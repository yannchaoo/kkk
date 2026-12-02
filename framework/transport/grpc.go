package transport

import (
	"context"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	envelopepb "github.com/kkk/gameserver/gen/envelope"
)

// GRPC 基于 gRPC 的跨进程传输实现。
//
// 语义：Deliver/Push 只负责把一个 Envelope 投递到对端（立即返回 ack）；
// 业务响应本身也是一个 Envelope，由对端反向调用 Deliver 送回。
// 这样与框架"响应即消息"的路由模型一致。
type GRPC struct {
	receiver Receiver

	server *grpc.Server
	ln     net.Listener

	mu        sync.Mutex
	conns     map[string]*grpc.ClientConn
	closeOnce sync.Once
	closed    chan struct{}
}

// NewGRPC 创建 gRPC 传输实现。
func NewGRPC() *GRPC {
	return &GRPC{
		conns:  make(map[string]*grpc.ClientConn),
		closed: make(chan struct{}),
	}
}

// SetReceiver 注册收到消息的回调。
func (g *GRPC) SetReceiver(r Receiver) { g.receiver = r }

// Serve 启动 gRPC 服务端监听。
func (g *GRPC) Serve(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	g.ln = ln
	g.server = grpc.NewServer()
	envelopepb.RegisterTransportServer(g.server, &transportServer{g: g})
	log.Info.Printf("transport(gRPC) listening on %s", addr)
	go func() {
		if err := g.server.Serve(ln); err != nil {
			select {
			case <-g.closed:
			default:
				log.Error.Printf("transport(gRPC) serve error: %v", err)
			}
		}
	}()
	return nil
}

// Send 把 Envelope 投递到指定地址：Send/广播走 Push，其余（Call/Reply）走 Deliver。
func (g *GRPC) Send(addr string, env *envelope.Envelope) error {
	client, err := g.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pb := env.ToPB()
	if env.Kind == envelope.KindSend || env.Kind == envelope.KindBroadcast {
		_, err = client.Push(ctx, pb)
		return err
	}
	_, err = client.Deliver(ctx, pb)
	return err
}

func (g *GRPC) getClient(addr string) (envelopepb.TransportClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if cc, ok := g.conns[addr]; ok {
		return envelopepb.NewTransportClient(cc), nil
	}
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	g.conns[addr] = cc
	return envelopepb.NewTransportClient(cc), nil
}

// Close 关闭服务端与所有客户端连接。
func (g *GRPC) Close() error {
	g.closeOnce.Do(func() {
		close(g.closed)
		if g.server != nil {
			g.server.Stop()
		}
		g.mu.Lock()
		for _, cc := range g.conns {
			_ = cc.Close()
		}
		g.conns = make(map[string]*grpc.ClientConn)
		g.mu.Unlock()
	})
	return nil
}

// transportServer 实现 envelopepb.TransportServer。
type transportServer struct {
	envelopepb.UnimplementedTransportServer
	g *GRPC
}

// Deliver 投递一个 Envelope（请求或响应），返回 ack。
func (s *transportServer) Deliver(_ context.Context, pb *envelopepb.Envelope) (*envelopepb.Envelope, error) {
	if s.g.receiver != nil {
		s.g.receiver(envelope.FromPB(pb))
	}
	return &envelopepb.Envelope{ReplyCode: envelope.CodeOK}, nil
}

// Push 单向投递。
func (s *transportServer) Push(_ context.Context, pb *envelopepb.Envelope) (*envelopepb.Empty, error) {
	if s.g.receiver != nil {
		s.g.receiver(envelope.FromPB(pb))
	}
	return &envelopepb.Empty{}, nil
}
