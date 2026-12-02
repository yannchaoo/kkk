package gate

import (
	"testing"
	"time"
)

func TestSeqDedup(t *testing.T) {
	s := newSession(1, 100)
	if s.CheckAndUpdateRecv(1) {
		t.Fatal("seq 1 should not be dup")
	}
	if s.CheckAndUpdateRecv(2) {
		t.Fatal("seq 2 should not be dup")
	}
	if !s.CheckAndUpdateRecv(2) {
		t.Fatal("seq 2 replay should be dup")
	}
	if s.CheckAndUpdateRecv(3) {
		t.Fatal("seq 3 should not be dup")
	}
	if !s.CheckAndUpdateRecv(3) {
		t.Fatal("seq 3 replay should be dup")
	}
}

func TestReplaySince(t *testing.T) {
	s := newSession(1, 100)
	for i := 0; i < 5; i++ {
		seq := s.NextSendSeq()
		s.RecordSend(seq, []byte{byte(seq)})
	}
	out := s.ReplaySince(2)
	if len(out) != 3 { // seq 3,4,5
		t.Fatalf("want 3 replays, got %d", len(out))
	}
	if out[0][0] != 3 || out[2][0] != 5 {
		t.Fatalf("replay mismatch: %v", out)
	}
}

func TestReplayBufferCap(t *testing.T) {
	s := newSession(1, 100)
	for i := 0; i < defaultSendCap+50; i++ {
		seq := s.NextSendSeq()
		s.RecordSend(seq, []byte{byte(seq)})
	}
	out := s.ReplaySince(0)
	if len(out) != defaultSendCap {
		t.Fatalf("want buffer capped at %d, got %d", defaultSendCap, len(out))
	}
}

func TestSessionManagerLoginReuse(t *testing.T) {
	m := NewSessionManager(100, time.Minute)
	c1 := &fakeConn{addr: "c1"}
	s1, reused := m.Login(42, c1)
	if reused {
		t.Fatal("first login should not reuse")
	}
	// 断线
	m.Detach(c1)
	// 重连
	c2 := &fakeConn{addr: "c2"}
	s2, reused := m.Login(42, c2)
	if !reused {
		t.Fatal("reconnect should reuse session")
	}
	if s1 != s2 {
		t.Fatal("reconnect should return same session")
	}
	_ = s2
}

func TestCleanupExpired(t *testing.T) {
	m := NewSessionManager(100, 10*time.Millisecond)
	c := &fakeConn{addr: "c"}
	_, _ = m.Login(42, c)
	m.Detach(c)
	time.Sleep(30 * time.Millisecond)
	if n := m.CleanupExpired(); n != 1 {
		t.Fatalf("want 1 cleaned, got %d", n)
	}
	if m.ByUID(42) != nil {
		t.Fatal("expired session not removed")
	}
}

// fakeConn 测试用连接。
type fakeConn struct{ addr string }

func (f *fakeConn) Read() ([]byte, error) { return nil, nil }
func (f *fakeConn) Write([]byte) error    { return nil }
func (f *fakeConn) Close() error          { return nil }
func (f *fakeConn) RemoteAddr() string    { return f.addr }
