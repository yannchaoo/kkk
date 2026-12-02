package network_test

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	kcp "github.com/xtaci/kcp-go/v5"

	"github.com/kkk/gameserver/framework/network"
)

// echoOnConnect 服务端收到一帧后原样回写。
func echoOnConnect(c network.Conn) {
	go func() {
		for {
			data, err := c.Read()
			if err != nil {
				return
			}
			if err := c.Write(data); err != nil {
				return
			}
		}
	}()
}

func writeFrame(t *testing.T, w io.Writer, data []byte) {
	t.Helper()
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(len(data)))
	if _, err := w.Write(buf[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
}

func readFrame(t *testing.T, r io.Reader) string {
	t.Helper()
	var buf [4]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		t.Fatal(err)
	}
	n := binary.BigEndian.Uint32(buf[:])
	out := make([]byte, n)
	if _, err := io.ReadFull(r, out); err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestTCPEcho(t *testing.T) {
	srv := network.NewTCPServer(0)
	srv.OnConnect(echoOnConnect)
	if err := srv.Listen("127.0.0.1:7101"); err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer srv.Close()
	time.Sleep(100 * time.Millisecond)

	conn, err := net.Dial("tcp", "127.0.0.1:7101")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	writeFrame(t, conn, []byte("tcp-hello"))
	if got := readFrame(t, conn); got != "tcp-hello" {
		t.Fatalf("got %q", got)
	}
}

func TestWSEcho(t *testing.T) {
	srv := network.NewWSServer(0)
	srv.OnConnect(echoOnConnect)
	if err := srv.Listen("127.0.0.1:7102"); err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer srv.Close()
	time.Sleep(100 * time.Millisecond)

	ws, _, err := websocket.DefaultDialer.Dial("ws://127.0.0.1:7102/ws", nil)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer ws.Close()

	if err := ws.WriteMessage(websocket.BinaryMessage, []byte("ws-hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(data) != "ws-hello" {
		t.Fatalf("got %q", data)
	}
}

func TestKCPEcho(t *testing.T) {
	srv := network.NewKCPServer(0)
	srv.OnConnect(echoOnConnect)
	if err := srv.Listen("127.0.0.1:7103"); err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer srv.Close()
	time.Sleep(100 * time.Millisecond)

	conn, err := kcp.Dial("127.0.0.1:7103")
	if err != nil {
		t.Fatalf("dial kcp: %v", err)
	}
	defer conn.Close()

	writeFrame(t, conn, []byte("kcp-hello"))
	if got := readFrame(t, conn); got != "kcp-hello" {
		t.Fatalf("got %q", got)
	}
}
