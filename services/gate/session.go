package gate

import (
	"sync"
	"time"

	"github.com/kkk/gameserver/framework/network"
)

type state uint8

const (
	stateOffline state = iota
	stateOnline
	stateKicked
)

const (
	defaultRecvWindow = 256
	defaultSendCap    = 256
)

type sentMsg struct {
	seq  int64
	data []byte
}

// Session 玩家会话（跨连接，断线重连复用）。
type Session struct {
	mu sync.Mutex

	uid    int64
	gateID uint64
	gameID uint64
	token  string

	conn  network.Conn
	state state

	lastRecvSeq int64
	recvSeen    map[int64]struct{}
	recvWindow  int

	lastSendSeq int64
	sendBuf     []sentMsg
	sendCap     int

	offlineAt time.Time
}

func newSession(uid int64, gateID uint64) *Session {
	return &Session{
		uid:        uid,
		gateID:     gateID,
		recvSeen:   make(map[int64]struct{}),
		recvWindow: defaultRecvWindow,
		sendCap:    defaultSendCap,
	}
}

// Bind 登录成功后绑定 gameID 与 token。
func (s *Session) Bind(gameID uint64, token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gameID = gameID
	s.token = token
}

// AttachConn 绑定/重绑连接。
func (s *Session) AttachConn(conn network.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn = conn
	s.state = stateOnline
}

// DetachConn 断线，标记 offline 并记录时间。
func (s *Session) DetachConn() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn = nil
	s.state = stateOffline
	s.offlineAt = time.Now()
}

// Conn 返回当前连接（可能为 nil）。
func (s *Session) Conn() network.Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn
}

// UID 返回玩家 ID。
func (s *Session) UID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.uid
}

// GameID 返回绑定的 game service_id。
func (s *Session) GameID() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gameID
}

// Token 返回 token。
func (s *Session) Token() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token
}

// State 返回会话状态。
func (s *Session) State() state {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (s *Session) offlineSince() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offlineAt
}

// CheckAndUpdateRecv 上行 seq 去重。返回 true 表示重复（应丢弃）。
func (s *Session) CheckAndUpdateRecv(seq int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if seq > s.lastRecvSeq {
		s.lastRecvSeq = seq
		cutoff := seq - int64(s.recvWindow)
		for k := range s.recvSeen {
			if k <= cutoff {
				delete(s.recvSeen, k)
			}
		}
		s.recvSeen[seq] = struct{}{}
		return false
	}
	// seq <= lastRecvSeq：窗口内查重，过旧按新消息处理。
	if seq <= s.lastRecvSeq-int64(s.recvWindow) {
		return false
	}
	if _, dup := s.recvSeen[seq]; dup {
		return true
	}
	s.recvSeen[seq] = struct{}{}
	return false
}

// NextSendSeq 分配下一个下行 seq。
func (s *Session) NextSendSeq() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSendSeq++
	return s.lastSendSeq
}

// RecordSend 记录一条下行帧到补发缓冲（seq 由 NextSendSeq 分配）。
func (s *Session) RecordSend(seq int64, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sendBuf = append(s.sendBuf, sentMsg{seq: seq, data: data})
	if len(s.sendBuf) > s.sendCap {
		s.sendBuf = s.sendBuf[len(s.sendBuf)-s.sendCap:]
	}
}

// ReplaySince 返回 seq > afterSeq 的下行消息（重连补发）。
func (s *Session) ReplaySince(afterSeq int64) [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out [][]byte
	for _, m := range s.sendBuf {
		if m.seq > afterSeq {
			out = append(out, m.data)
		}
	}
	return out
}

// SetKicked 标记被顶号。
func (s *Session) SetKicked() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = stateKicked
}

// SessionManager 会话管理器（每 gate 一个）。
type SessionManager struct {
	mu         sync.RWMutex
	byUID      map[int64]*Session
	byConn     map[network.Conn]*Session
	gateID     uint64
	ttl        time.Duration
	recvWindow int // 上行 seq 去重窗口大小（来自配置 replay_buffer，默认 256）
	sendCap    int // 下行补发缓冲容量（来自配置 replay_buffer，默认 256）
}

// NewSessionManager 创建会话管理器。ttl 为 offline 会话保留时长。
func NewSessionManager(gateID uint64, ttl time.Duration) *SessionManager {
	return &SessionManager{
		byUID:      make(map[int64]*Session),
		byConn:     make(map[network.Conn]*Session),
		gateID:     gateID,
		ttl:        ttl,
		recvWindow: defaultRecvWindow,
		sendCap:    defaultSendCap,
	}
}

// SetBuffer 设置上行去重窗口与下行补发缓冲容量（replay_buffer 配置，spec §8.5/§8.6）。
func (m *SessionManager) SetBuffer(recvWindow, sendCap int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if recvWindow > 0 {
		m.recvWindow = recvWindow
	}
	if sendCap > 0 {
		m.sendCap = sendCap
	}
}

// newSession 按管理器配置创建会话。
func (m *SessionManager) newSession(uid int64) *Session {
	s := newSession(uid, m.gateID)
	s.recvWindow = m.recvWindow
	s.sendCap = m.sendCap
	return s
}

// Login 登录：按 uid 复用已有会话（重连/顶号）或新建。返回 (session, 是否复用)。
func (m *SessionManager) Login(uid int64, conn network.Conn) (*Session, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.byUID[uid]; ok {
		s.AttachConn(conn)
		m.byConn[conn] = s
		return s, true
	}
	s := m.newSession(uid)
	s.AttachConn(conn)
	m.byUID[uid] = s
	m.byConn[conn] = s
	return s, false
}

// ByConn 按连接查会话。
func (m *SessionManager) ByConn(conn network.Conn) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byConn[conn]
}

// ByUID 按 uid 查会话。
func (m *SessionManager) ByUID(uid int64) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byUID[uid]
}

// Detach 连接断开：解除连接映射并标记 offline。
func (m *SessionManager) Detach(conn network.Conn) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.byConn[conn]
	if !ok {
		return nil
	}
	delete(m.byConn, conn)
	s.DetachConn()
	return s
}

// Remove 移除会话及其连接映射。
func (m *SessionManager) Remove(uid int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.byUID[uid]; ok {
		if c := s.Conn(); c != nil {
			delete(m.byConn, c)
		}
		delete(m.byUID, uid)
	}
}

// CleanupExpired 清理超时 offline 会话，返回清理数量。
func (m *SessionManager) CleanupExpired() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	n := 0
	for uid, s := range m.byUID {
		if s.State() == stateOffline && now.Sub(s.offlineSince()) > m.ttl {
			delete(m.byUID, uid)
			n++
		}
	}
	return n
}

// CloseAll 停机排空：关闭所有会话连接并清空映射表。
func (m *SessionManager) CloseAll() {
	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.byUID))
	for _, s := range m.byUID {
		sessions = append(sessions, s)
	}
	m.byUID = make(map[int64]*Session)
	m.byConn = make(map[network.Conn]*Session)
	m.mu.Unlock()

	for _, s := range sessions {
		if c := s.Conn(); c != nil {
			_ = c.Close()
		}
		s.DetachConn()
	}
}
