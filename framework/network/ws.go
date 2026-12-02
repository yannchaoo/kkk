package network

import (
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/kkk/gameserver/framework/log"
)

// WSServer WebSocket 接入服务端（HTTP 升级；一条 WS 二进制消息即一帧）。
type WSServer struct {
	onConnect func(Conn)
	onClose   func(Conn)
	idle      time.Duration

	httpSrv   *http.Server
	upgrader  websocket.Upgrader
	closeOnce sync.Once
	closed    chan struct{}

	mu    sync.Mutex
	conns map[*wsConn]struct{}
}

// NewWSServer 创建 WebSocket 服务端。idle 为读空闲超时（0 不启用）。
func NewWSServer(idle time.Duration) *WSServer {
	return &WSServer{
		idle:   idle,
		closed: make(chan struct{}),
		conns:  make(map[*wsConn]struct{}),
		upgrader: websocket.Upgrader{
			// 生产环境应校验 Origin；示例放开以避免 demo 跨源失败。
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
}

// OnConnect 注册连接建立回调。
func (s *WSServer) OnConnect(fn func(Conn)) { s.onConnect = fn }

// OnClose 注册连接关闭回调。
func (s *WSServer) OnClose(fn func(Conn)) { s.onClose = fn }

// Listen 开始监听（HTTP，路径 /ws）。
func (s *WSServer) Listen(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handle)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.httpSrv = &http.Server{Handler: mux}
	log.Info.Printf("network(ws): listening on %s (/ws)", addr)
	go func() {
		if err := s.httpSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
			select {
			case <-s.closed:
			default:
				log.Error.Printf("network(ws): serve error: %v", err)
			}
		}
	}()
	return nil
}

func (s *WSServer) handle(w http.ResponseWriter, r *http.Request) {
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Warn.Printf("network(ws): upgrade failed: %v", err)
		return
	}
	c := &wsConn{ws: ws, idle: s.idle, done: make(chan struct{})}
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	if s.onConnect != nil {
		s.onConnect(c)
	}
	go s.serveConn(c)
}

func (s *WSServer) serveConn(c *wsConn) {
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
func (s *WSServer) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.httpSrv != nil {
			_ = s.httpSrv.Close()
		}
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.conns = make(map[*wsConn]struct{})
		s.mu.Unlock()
	})
	return nil
}

// wsConn WebSocket 连接：一条 WS 二进制消息即一帧（WS 自带消息边界，无需长度包头）。
type wsConn struct {
	ws   *websocket.Conn
	idle time.Duration

	wmu       sync.Mutex
	closeOnce sync.Once
	done      chan struct{}
}

// Read 读取一条 WS 消息作为一帧。
func (c *wsConn) Read() ([]byte, error) {
	if c.idle > 0 {
		_ = c.ws.SetReadDeadline(time.Now().Add(c.idle))
	}
	_, data, err := c.ws.ReadMessage()
	if err != nil {
		return nil, err
	}
	if len(data) > MaxFrameSize {
		return nil, ErrFrameTooLarge
	}
	return data, nil
}

// Write 发送一条 WS 二进制消息。
func (c *wsConn) Write(data []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.ws.WriteMessage(websocket.BinaryMessage, data)
}

// Close 关闭连接（幂等）。
func (c *wsConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		err = c.ws.Close()
		close(c.done)
	})
	return err
}

// RemoteAddr 对端地址。
func (c *wsConn) RemoteAddr() string { return c.ws.RemoteAddr().String() }
