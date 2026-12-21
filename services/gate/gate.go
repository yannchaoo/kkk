// Package gate 实现接入层 gate 服务（spec §8.1~§8.5）：
// 连接接入、上行转发到 game、下行回写客户端、断线重连补发、顶号踢下线。
package gate

import (
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	"github.com/kkk/gameserver/framework/envelope"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/metrics"
	"github.com/kkk/gameserver/framework/network"
	"github.com/kkk/gameserver/framework/protocol"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/game/gen"
	"github.com/kkk/gameserver/services/game/modules/user"
	"google.golang.org/protobuf/proto"
)

// Config gate 配置。
type Config struct {
	GateID      uint64
	GameID      uint64            // 目标 game service_id
	Addr        string            // 兼容旧配置：Listen 为空时作为 tcp 地址
	Listen      map[string]string // 协议 -> 监听地址：{"tcp":..., "ws":..., "kcp":...}
	Shards       int               // dispatch 分片数（响应回调/写回按 uid 并行）
	SessionTTL   time.Duration     // offline 会话保留时长，默认 120s
	ReplayBuffer int               // 上行去重窗口 & 下行补发缓冲容量，默认 256
	CallTimeout  time.Duration     // 上行转发超时，默认 5s
	IdleTimeout  time.Duration     // 连接空闲超时，0 不启用
}

// Gate 接入服务。
type Gate struct {
	cfg      Config
	svc      *service.Service
	servers  []network.Server // 多协议监听器
	sessions *SessionManager
	quit     chan struct{}
	stopOnce sync.Once
}

// New 创建 gate。
func New(cfg Config) *Gate {
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 120 * time.Second
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = 5 * time.Second
	}
	svc := service.NewService("gate", cfg.GateID, service.WithShards(cfg.Shards))
	sessions := NewSessionManager(cfg.GateID, cfg.SessionTTL)
	if cfg.ReplayBuffer > 0 {
		sessions.SetBuffer(cfg.ReplayBuffer, cfg.ReplayBuffer)
	}
	g := &Gate{
		cfg:      cfg,
		svc:      svc,
		sessions: sessions,
		quit:     make(chan struct{}),
	}
	// game -> gate 的内部消息：踢下线。
	svc.RegisterHandler(protocol.RouteInternalKick, g.handleKick)
	return g
}

// Service 返回 gate 的 service（供 router 注册）。
func (g *Gate) Service() *service.Service { return g.svc }

// Start 按配置启动多协议监听（tcp/ws/kcp），并启动会话清理。
func (g *Gate) Start() error {
	listen := g.cfg.Listen
	if len(listen) == 0 {
		listen = map[string]string{"tcp": g.cfg.Addr}
	}
	for proto, addr := range listen {
		var srv network.Server
		switch proto {
		case "tcp":
			srv = network.NewTCPServer(g.cfg.IdleTimeout)
		case "ws":
			srv = network.NewWSServer(g.cfg.IdleTimeout)
		case "kcp":
			srv = network.NewKCPServer(g.cfg.IdleTimeout)
		default:
			return fmt.Errorf("gate: unknown protocol %q", proto)
		}
		srv.OnConnect(g.onConnect)
		if err := srv.Listen(addr); err != nil {
			return fmt.Errorf("gate: listen %s on %s: %w", proto, addr, err)
		}
		g.servers = append(g.servers, srv)
	}
	go g.cleanupLoop()
	return nil
}

// Stop 排空式停机：停止接新连接 → 关闭所有会话连接并标记离线 → 停止后台清理。
func (g *Gate) Stop() error {
	var err error
	g.stopOnce.Do(func() {
		for _, srv := range g.servers {
			if e := srv.Close(); e != nil && err == nil {
				err = e
			}
		}
		g.sessions.CloseAll()
		close(g.quit)
		log.Info.Printf("gate: stopped")
	})
	return err
}

// gateLabel 指标标签：gate 的 service_id。
func (g *Gate) gateLabel() string { return fmt.Sprint(g.cfg.GateID) }

func (g *Gate) onConnect(conn network.Conn) {
	metrics.GateConnections.WithLabelValues(g.gateLabel()).Inc()
	log.Info.Printf("gate: conn from %s", conn.RemoteAddr())
	go g.readLoop(conn)
}

func (g *Gate) readLoop(conn network.Conn) {
	for {
		data, err := conn.Read()
		if err != nil {
			log.Info.Printf("gate: read from %s error: %v", conn.RemoteAddr(), err)
			g.onDisconnect(conn)
			return
		}
		metrics.GateBytes.WithLabelValues(g.gateLabel(), "rx").Add(float64(len(data)))
		frame, err := protocol.DecodeFrame(data)
		if err != nil {
			log.Warn.Printf("gate: bad frame from %s: %v", conn.RemoteAddr(), err)
			continue
		}
		g.handleFrame(conn, frame)
	}
}

func (g *Gate) handleFrame(conn network.Conn, frame *protocol.Frame) {
	// 登录/重连
	if frame.Route == gen.RouteUserLogin {
		g.handleLogin(conn, frame)
		return
	}

	sess := g.sessions.ByConn(conn)
	if sess == nil || sess.State() != stateOnline {
		g.writeError(conn, frame.Route, frame.Seq, envelope.CodeNotFound)
		return
	}
	// 上行去重
	if sess.CheckAndUpdateRecv(frame.Seq) {
		log.Warn.Printf("gate: uid %d duplicate seq %d, dropped", sess.UID(), frame.Seq)
		return
	}
	// 转发到 game
	inv := g.svc.Invoker()
	if inv == nil {
		g.writeError(conn, frame.Route, frame.Seq, envelope.CodeInternal)
		return
	}
	_ = inv.Call(sess.GameID(), frame.Route, sess.UID(), frame.Payload, g.cfg.CallTimeout,
		func(payload []byte, code int32) {
			g.writeToClient(sess, frame.Route, payload, code)
		})
}

func (g *Gate) handleLogin(conn network.Conn, frame *protocol.Frame) {
	var req user.LoginReq
	if err := decode(frame.Payload, &req); err != nil {
		log.Warn.Printf("gate: decode login req failed: %v", err)
		g.writeError(conn, frame.Route, frame.Seq, envelope.CodeInternal)
		return
	}
	inv := g.svc.Invoker()
	if inv == nil {
		g.writeError(conn, frame.Route, frame.Seq, envelope.CodeInternal)
		return
	}

	_ = inv.Call(g.cfg.GameID, gen.RouteUserLogin, 0, frame.Payload, g.cfg.CallTimeout,
		func(payload []byte, code int32) {
			if code != envelope.CodeOK {
				g.writeError(conn, frame.Route, frame.Seq, code)
				return
			}
			var resp user.LoginResp
			if err := decode(payload, &resp); err != nil {
				g.writeError(conn, frame.Route, frame.Seq, envelope.CodeInternal)
				return
			}

			sess, reconnected := g.sessions.Login(resp.Uid, conn)
			sess.Bind(resp.GameId, resp.Token)
			log.Info.Printf("gate: uid %d login (reconnect=%v, reused=%v)", resp.Uid, resp.Reconnect, reconnected)

			// 重连：补发 seq > LastRecvSeq 的下行消息。
			if req.LastRecvSeq > 0 {
				for _, data := range sess.ReplaySince(req.LastRecvSeq) {
					_ = conn.Write(data)
				}
			}

			// 回登录响应（下行 seq 独立分配）。
			g.writeToClient(sess, frame.Route, payload, envelope.CodeOK)
		})
}

func (g *Gate) onDisconnect(conn network.Conn) {
	metrics.GateConnections.WithLabelValues(g.gateLabel()).Dec()
	sess := g.sessions.Detach(conn)
	if sess != nil {
		log.Info.Printf("gate: uid %d disconnected (session kept offline)", sess.UID())
	} else {
		log.Info.Printf("gate: conn %s closed", conn.RemoteAddr())
	}
}

// handleKick game 通知踢下线（顶号）。
func (g *Gate) handleKick(ctx *service.Context) {
	uid := ctx.Env().UID
	sess := g.sessions.ByUID(uid)
	if sess == nil {
		return
	}
	if conn := sess.Conn(); conn != nil {
		_ = conn.Close()
	}
	sess.SetKicked()
	g.sessions.Remove(uid)
	log.Info.Printf("gate: uid %d kicked by new login", uid)
}

// writeToClient 下行帧：分配下行 seq、记录补发缓冲、写回客户端。
func (g *Gate) writeToClient(sess *Session, route int32, payload []byte, code int32) {
	conn := sess.Conn()
	if conn == nil {
		return // 断线中，消息已存补发缓冲（由 PushSend 时机保证）
	}
	seq := sess.NextSendSeq()
	data := (&protocol.Frame{Route: route, Seq: seq, Payload: encodeDown(code, payload)}).Encode()
	sess.RecordSend(seq, data)
	if err := conn.Write(data); err != nil {
		log.Warn.Printf("gate: write to uid %d failed: %v", sess.UID(), err)
	} else {
		metrics.GateBytes.WithLabelValues(g.gateLabel(), "tx").Add(float64(len(data)))
	}
}

// writeError 回错误帧。
func (g *Gate) writeError(conn network.Conn, route int32, seq int64, code int32) {
	data := (&protocol.Frame{Route: route, Seq: seq, Payload: encodeDown(code, nil)}).Encode()
	if err := conn.Write(data); err != nil {
		log.Warn.Printf("gate: write error frame failed: %v", err)
	} else {
		metrics.GateBytes.WithLabelValues(g.gateLabel(), "tx").Add(float64(len(data)))
	}
}

func (g *Gate) cleanupLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if n := g.sessions.CleanupExpired(); n > 0 {
				log.Info.Printf("gate: cleaned %d expired sessions", n)
			}
		case <-g.quit:
			return
		}
	}
}

// encodeDown 下行 payload：4B 错误码 + 业务负载（M3 接入层约定）。
func encodeDown(code int32, payload []byte) []byte {
	buf := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(code))
	copy(buf[4:], payload)
	return buf
}

// DecodeDown 解析下行 payload（测试客户端用）。
func DecodeDown(data []byte) (code int32, payload []byte) {
	if len(data) < 4 {
		return envelope.CodeInternal, nil
	}
	return int32(binary.BigEndian.Uint32(data[0:4])), data[4:]
}

func decode(data []byte, m proto.Message) error {
	if len(data) == 0 {
		return nil
	}
	return proto.Unmarshal(data, m)
}
