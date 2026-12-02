package main

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"io"
	"net"
	"time"

	"github.com/kkk/gameserver/framework/protocol"
	"github.com/kkk/gameserver/services/gate"
	"github.com/kkk/gameserver/services/game/gen"
	"github.com/kkk/gameserver/services/game/modules/bag"
	"github.com/kkk/gameserver/services/game/modules/user"
)

// client 测试客户端（raw TCP + 长度包头 + protocol.Frame）。
type client struct {
	conn        net.Conn
	seq         int64
	lastRecvSeq int64
}

func newClient(addr string) *client {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		panic(err)
	}
	return &client{conn: conn}
}

func (c *client) send(route int32, payload []byte) {
	c.seq++
	data := (&protocol.Frame{Route: route, Seq: c.seq, Payload: payload}).Encode()
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	if _, err := c.conn.Write(lenBuf[:]); err != nil {
		panic(err)
	}
	if _, err := c.conn.Write(data); err != nil {
		panic(err)
	}
}

func (c *client) recv(timeout time.Duration) (int32, []byte) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	var lenBuf [4]byte
	if _, err := io.ReadFull(c.conn, lenBuf[:]); err != nil {
		panic(err)
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.conn, buf); err != nil {
		panic(err)
	}
	f, err := protocol.DecodeFrame(buf)
	if err != nil {
		panic(err)
	}
	c.lastRecvSeq = f.Seq
	code, payload := gate.DecodeDown(f.Payload)
	return code, payload
}

func (c *client) login(account, password string, uid int64, token string, lastRecvSeq int64) user.LoginResp {
	req := user.LoginReq{Account: account, Password: password, UID: uid, Token: token, LastRecvSeq: lastRecvSeq}
	c.send(gen.RouteUserLogin, encode(req))
	code, payload := c.recv(2 * time.Second)
	if code != 0 {
		panic("login failed")
	}
	var resp user.LoginResp
	decode(payload, &resp)
	return resp
}

func (c *client) queryItem(itemID int64) bag.QueryItemResp {
	c.send(gen.RouteBagQueryItem, encode(bag.QueryItemReq{ItemID: itemID}))
	code, payload := c.recv(2 * time.Second)
	if code != 0 {
		panic("query item failed")
	}
	var resp bag.QueryItemResp
	decode(payload, &resp)
	return resp
}

// isClosed 检测连接是否已被服务端关闭。
func (c *client) isClosed() bool {
	_ = c.conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	var b [1]byte
	_, err := c.conn.Read(b[:])
	if err == io.EOF {
		return true
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		return false // 读超时说明连接仍存活
	}
	return err != nil
}

func (c *client) close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func encode(v interface{}) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decode(data []byte, v interface{}) {
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(v); err != nil {
		panic(err)
	}
}
