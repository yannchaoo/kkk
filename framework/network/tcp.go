package network

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"

	"github.com/kkk/gameserver/framework/log"
)

// TCPServer TCP 接入服务端实现。
type TCPServer struct {
	onConnect func(Conn)
	onClose   func(Conn)

	ln        net.Listener
	idle      time.Duration // 读空闲超时，0 表示不超时
	closeOnce sync.Once
	closed    chan struct{}

	mu    sync.Mutex
	conns map[*tcpConn]struct{}
}

// NewTCPServer 创建 TCP 服务端。idle 为读空闲超时（0 不启用）。
func NewTCPServer(idle time.Duration) *TCPServer {
	return &TCPServer{
		idle:   idle,
		closed: make(chan struct{}),
		conns:  make(map[*tcpConn]struct{}),
	}
}

// OnConnect 注册连接建立回调。
func (s *TCPServer) OnConnect(fn func(Conn)) { s.onConnect = fn }

// OnClose 注册连接关闭回调。
func (s *TCPServer) OnClose(fn func(Conn)) { s.onClose = fn }

// Listen 开始监听。
func (s *TCPServer) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.ln = ln
	log.Info.Printf("network: listening on %s", addr)
	go s.acceptLoop()
	return nil
}

func (s *TCPServer) acceptLoop() {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.closed:
				return
			default:
				log.Error.Printf("network: accept error: %v", err)
				return
			}
		}
		c := &tcpConn{nc: nc, idle: s.idle}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()

		if s.onConnect != nil {
			s.onConnect(c)
		}
		go s.serveConn(c)
	}
}

func (s *TCPServer) serveConn(c *tcpConn) {
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		if s.onClose != nil {
			s.onClose(c)
		}
	}()
	// 连接由上层（gate）通过 Read 读取，这里只负责在连接关闭时清理。
	// 但需要一个阻塞点来感知关闭：由 gate 负责 Read 循环，因此这里等待 c 关闭。
	<-c.done
}

// Close 关闭服务端与所有连接。
func (s *TCPServer) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.ln != nil {
			_ = s.ln.Close()
		}
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.conns = make(map[*tcpConn]struct{})
		s.mu.Unlock()
	})
	return nil
}

// tcpConn TCP 连接实现。
type tcpConn struct {
	nc   net.Conn
	idle time.Duration

	wmu       sync.Mutex
	closeOnce sync.Once
	done      chan struct{}
}

func (c *tcpConn) ensureDone() {
	if c.done == nil {
		c.done = make(chan struct{})
	}
}

// Read 读取一帧（4B 长度包头 + 负载）。
func (c *tcpConn) Read() ([]byte, error) {
	c.ensureDone()
	if c.idle > 0 {
		_ = c.nc.SetReadDeadline(time.Now().Add(c.idle))
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.nc, lenBuf[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n > MaxFrameSize {
		return nil, ErrFrameTooLarge
	}
	if n == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.nc, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// Write 写入一帧（自动加长度包头，并发安全）。
func (c *tcpConn) Write(data []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	if _, err := c.nc.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := c.nc.Write(data)
	return err
}

// Close 关闭连接（幂等）。
func (c *tcpConn) Close() error {
	c.ensureDone()
	var err error
	c.closeOnce.Do(func() {
		err = c.nc.Close()
		close(c.done)
	})
	return err
}

// RemoteAddr 对端地址。
func (c *tcpConn) RemoteAddr() string { return c.nc.RemoteAddr().String() }
