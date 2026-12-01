package transport

import (
	"encoding/gob"
	"net"
	"sync"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
)

// conn 一条到对端进程的 TCP 连接。
type conn struct {
	nc  net.Conn
	enc *gob.Encoder // 写端，wmu 保护
	dec *gob.Decoder // 读端，独占于 handleConn goroutine
	wmu sync.Mutex
}

func (c *conn) write(env *envelope.Envelope) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.enc.Encode(env)
}

func (c *conn) read() (*envelope.Envelope, error) {
	var env envelope.Envelope
	if err := c.dec.Decode(&env); err != nil {
		return nil, err
	}
	return &env, nil
}

func (c *conn) close() { _ = c.nc.Close() }

// TCP TCP + gob 流式实现的 Transport。
type TCP struct {
	receiver Receiver

	mu    sync.Mutex
	conns map[string]*conn // addr -> 连接
	ln    net.Listener

	closeOnce sync.Once
	closed    chan struct{}
}

// NewTCP 创建 TCP 传输实现。
func NewTCP() *TCP {
	return &TCP{
		conns:  make(map[string]*conn),
		closed: make(chan struct{}),
	}
}

// SetReceiver 注册收到消息的回调。
func (t *TCP) SetReceiver(r Receiver) { t.receiver = r }

// Serve 启动监听。
func (t *TCP) Serve(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	t.ln = ln
	log.Info.Printf("transport listening on %s", addr)
	go t.acceptLoop()
	return nil
}

func (t *TCP) acceptLoop() {
	for {
		nc, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.closed:
				return
			default:
				log.Error.Printf("transport accept error: %v", err)
				return
			}
		}
		c := &conn{
			nc:  nc,
			enc: gob.NewEncoder(nc),
			dec: gob.NewDecoder(nc),
		}
		go t.handleConn(c)
	}
}

// handleConn 独占读端，把收到的 Envelope 交给 receiver。
func (t *TCP) handleConn(c *conn) {
	defer c.close()
	for {
		env, err := c.read()
		if err != nil {
			select {
			case <-t.closed:
			default:
				log.Warn.Printf("transport conn read closed: %v", err)
			}
			return
		}
		if t.receiver != nil {
			t.receiver(env)
		}
	}
}

// Send 把 Envelope 发送到指定地址。
func (t *TCP) Send(addr string, env *envelope.Envelope) error {
	c, err := t.getConn(addr)
	if err != nil {
		return err
	}
	return c.write(env)
}

// getConn 取或建到 addr 的连接。
func (t *TCP) getConn(addr string) (*conn, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.conns[addr]; ok {
		return c, nil
	}
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &conn{
		nc:  nc,
		enc: gob.NewEncoder(nc),
		dec: gob.NewDecoder(nc),
	}
	t.conns[addr] = c
	go t.handleConn(c)
	return c, nil
}

// Close 关闭监听与所有连接。
func (t *TCP) Close() error {
	t.closeOnce.Do(func() {
		close(t.closed)
		if t.ln != nil {
			_ = t.ln.Close()
		}
		t.mu.Lock()
		for _, c := range t.conns {
			c.close()
		}
		t.conns = make(map[string]*conn)
		t.mu.Unlock()
	})
	return nil
}
