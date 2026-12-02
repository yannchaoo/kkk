package network

import (
	"sync"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/kkk/gameserver/framework/log"
)

// KCPServer KCP 接入服务端（UDP + kcp-go，流式帧与 TCP 一致）。
type KCPServer struct {
	onConnect func(Conn)
	onClose   func(Conn)
	idle      time.Duration

	ln        *kcp.Listener
	closeOnce sync.Once
	closed    chan struct{}

	mu    sync.Mutex
	conns map[*streamConn]struct{}
}

// NewKCPServer 创建 KCP 服务端。idle 为读空闲超时（0 不启用）。
func NewKCPServer(idle time.Duration) *KCPServer {
	return &KCPServer{idle: idle, closed: make(chan struct{}), conns: make(map[*streamConn]struct{})}
}

// OnConnect 注册连接建立回调。
func (s *KCPServer) OnConnect(fn func(Conn)) { s.onConnect = fn }

// OnClose 注册连接关闭回调。
func (s *KCPServer) OnClose(fn func(Conn)) { s.onClose = fn }

// Listen 开始监听（UDP）。
func (s *KCPServer) Listen(addr string) error {
	ln, err := kcp.ListenWithOptions(addr, nil, 0, 0)
	if err != nil {
		return err
	}
	s.ln = ln
	log.Info.Printf("network(kcp): listening on %s", addr)
	go s.acceptLoop()
	return nil
}

func (s *KCPServer) acceptLoop() {
	for {
		nc, err := s.ln.AcceptKCP()
		if err != nil {
			select {
			case <-s.closed:
				return
			default:
				log.Error.Printf("network(kcp): accept error: %v", err)
				return
			}
		}
		c := &streamConn{nc: nc, idle: s.idle}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		if s.onConnect != nil {
			s.onConnect(c)
		}
		go s.serveConn(c)
	}
}

func (s *KCPServer) serveConn(c *streamConn) {
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		if s.onClose != nil {
			s.onClose(c)
		}
	}()
	<-c.done
}

// Close 关闭服务端与所有连接。
func (s *KCPServer) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.ln != nil {
			_ = s.ln.Close()
		}
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.conns = make(map[*streamConn]struct{})
		s.mu.Unlock()
	})
	return nil
}
