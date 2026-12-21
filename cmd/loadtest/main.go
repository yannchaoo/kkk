// Command loadtest 单进程容量验证（spec §13.2）：
// 在同一进程启动 gate+game，模拟 N 个玩家完成登录并持续发起业务请求，输出
// 连接/登录成功率、QPS、延迟分位、内存与 GC 指标。
//
// 用法：go run ./cmd/loadtest -players 2000 -requests 50
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kkk/gameserver/framework/app"
	"github.com/kkk/gameserver/framework/config"
	"github.com/kkk/gameserver/framework/discovery"
	"github.com/kkk/gameserver/framework/log"
	"github.com/kkk/gameserver/framework/protocol"
	"github.com/kkk/gameserver/framework/service"
	"github.com/kkk/gameserver/services/gate"
	"github.com/kkk/gameserver/services/game/gen"
	"github.com/kkk/gameserver/services/game/modules/bag"
	"github.com/kkk/gameserver/services/game/modules/user"
)

var (
	playersFlag  = flag.Int("players", 2000, "并发玩家数")
	requestsFlag = flag.Int("requests", 50, "每玩家请求数")
	gateFlag     = flag.String("gate", "", "gate 地址（空则读 node.yaml 的 tcp）")
	serverFlag   = flag.Bool("server", false, "只启动服务端并常驻（供独立进程压测）")
	shardsFlag   = flag.Int("shards", 0, "覆盖 gate/game 的 dispatch 分片数（0=用 node.yaml）")
)

var secret = []byte("loadtest-secret")

func main() {
	flag.Parse()

	// 压测期间屏蔽 info/warn 日志，避免日志 IO 干扰测量（错误仍保留）。
	log.Info.SetOutput(io.Discard)
	log.Warn.SetOutput(io.Discard)

	// 1. 单进程启动 gate + game。
	a, err := app.Run(app.Options{
		ConfigPath: "etc/node.yaml",
		Discovery:  discovery.NewMemory(),
		SkipInfra:  true,
		Spawn: map[string]app.Spawn{
			"game": spawnGame,
			"gate": spawnGate,
		},
	})
	if err != nil {
		log.Error.Printf("start app: %v", err)
		os.Exit(1)
	}
	defer a.Stop()

	g := a.Extra("gate").(*gate.Gate)
	if err := g.Start(); err != nil {
		log.Error.Printf("start gate: %v", err)
		os.Exit(1)
	}
	defer func() { _ = g.Stop() }()
	time.Sleep(200 * time.Millisecond)

	addr := *gateFlag
	if addr == "" {
		gateCfg, _, ok := a.Cfg.FindService("gate")
		if !ok {
			log.Error.Printf("gate service not configured")
			os.Exit(1)
		}
		addr = strings.Replace(gateCfg.Listen["tcp"], "0.0.0.0", "127.0.0.1", 1)
	}

	// -server 模式：常驻服务端，供独立进程压测（避免同进程客户端抢 CPU）。
	if *serverFlag {
		log.Info.SetOutput(os.Stdout)
		log.Warn.SetOutput(os.Stdout)
		log.Info.Printf("loadtest server listening on %s", addr)
		select {}
	}

	runLoad(addr, *playersFlag, *requestsFlag)
}

func spawnGame(cfg *config.ServiceConfig, _ *config.WorldConfig, _ *app.App) (*service.Service, any, error) {
	svc := service.NewService(cfg.Name, cfg.ID,
		service.WithMailboxSize(mailbox(cfg.MailboxSize)),
		service.WithShards(shardsOf(cfg.Shards)))
	if err := gen.RegisterGame(svc, bag.NewBagModule(), user.NewUserModule(cfg.ID, secret)); err != nil {
		return nil, nil, err
	}
	return svc, nil, nil
}

// shardsOf 返回生效分片数：命令行 -shards 优先，否则用配置。
func shardsOf(cfgShards int) int {
	if *shardsFlag > 0 {
		return *shardsFlag
	}
	return cfgShards
}

func spawnGate(cfg *config.ServiceConfig, _ *config.WorldConfig, a *app.App) (*service.Service, any, error) {
	gameCfg, _, ok := a.Cfg.FindService("game")
	if !ok {
		return nil, nil, fmt.Errorf("game service not configured")
	}
	g := gate.New(gate.Config{
		GateID:       cfg.ID,
		GameID:       gameCfg.ID,
		Listen:       cfg.Listen,
		Shards:       shardsOf(cfg.Shards),
		SessionTTL:   120 * time.Second,
		ReplayBuffer: cfg.ReplayBuffer,
		CallTimeout:  5 * time.Second,
	})
	return g.Service(), g, nil
}

func mailbox(n int) int {
	if n <= 0 {
		return service.DefaultMailboxSize
	}
	return n
}

func runLoad(addr string, players, requests int) {
	runtime.GC()
	var ms0 runtime.MemStats
	runtime.ReadMemStats(&ms0)

	var connected, loginOK, reqOK, reqFail int64
	latCh := make(chan time.Duration, players*requests+1)

	// 阶段 1：分批连接 + 登录（避免 dial 洪峰冲垮 listen backlog）。
	clients := make([]*loadClient, 0, players)
	var cmu sync.Mutex
	const batch = 100
	connStart := time.Now()
	for start := 0; start < players; start += batch {
		end := start + batch
		if end > players {
			end = players
		}
		var wg sync.WaitGroup
		for i := start; i < end; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				c, err := dial(addr)
				if err != nil {
					return
				}
				atomic.AddInt64(&connected, 1)
				if err := c.login(fmt.Sprintf("player%d", i)); err != nil {
					c.close()
					return
				}
				atomic.AddInt64(&loginOK, 1)
				cmu.Lock()
				clients = append(clients, c)
				cmu.Unlock()
			}(i)
		}
		wg.Wait()
		time.Sleep(2 * time.Millisecond)
	}
	connElapsed := time.Since(connStart)

	// 阶段 2：全部客户端并发持续请求。
	start := time.Now()
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Add(1)
		go func(c *loadClient) {
			defer wg.Done()
			for r := 0; r < requests; r++ {
				t0 := time.Now()
				if err := c.query(1); err != nil {
					atomic.AddInt64(&reqFail, 1)
					continue
				}
				atomic.AddInt64(&reqOK, 1)
				latCh <- time.Since(t0)
			}
		}(c)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(latCh)
	for _, c := range clients {
		c.close()
	}

	var ms1 runtime.MemStats
	runtime.ReadMemStats(&ms1)

	lat := make([]time.Duration, 0, len(latCh))
	for d := range latCh {
		lat = append(lat, d)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })

	pct := func(p float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		idx := int(float64(len(lat)-1) * p)
		return lat[idx]
	}

	total := int64(players * requests)
	fmt.Println("==== 压测报告（单进程） ====")
	fmt.Printf("玩家数: %d, 每玩家请求: %d\n", players, requests)
	fmt.Printf("连接+登录耗时: %v\n", connElapsed.Round(time.Millisecond))
	fmt.Printf("请求耗时: %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("连接成功: %d / %d (%.1f%%)\n", connected, players, pctF(connected, int64(players)))
	fmt.Printf("登录成功: %d / %d (%.1f%%)\n", loginOK, players, pctF(loginOK, int64(players)))
	fmt.Printf("请求成功: %d / %d (%.1f%%), 失败: %d\n", reqOK, total, pctF(reqOK, total), reqFail)
	fmt.Printf("QPS: %.0f\n", float64(reqOK)/elapsed.Seconds())
	if len(lat) > 0 {
		fmt.Printf("延迟 P50: %v\n", pct(0.50))
		fmt.Printf("延迟 P95: %v\n", pct(0.95))
		fmt.Printf("延迟 P99: %v\n", pct(0.99))
		fmt.Printf("延迟 Max: %v\n", lat[len(lat)-1])
	}
	fmt.Printf("GC 次数: %d\n", ms1.NumGC-ms0.NumGC)
	fmt.Printf("内存 Alloc: %.1f MB (压测前 %.1f MB)\n", mb(ms1.Alloc), mb(ms0.Alloc))
	fmt.Printf("内存 Sys: %.1f MB\n", mb(ms1.Sys))
	fmt.Printf("Goroutine: %d\n", runtime.NumGoroutine())
	fmt.Println("============================")
}

func pctF(part, total int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(part) / float64(total) * 100
}

func mb(b uint64) float64 { return float64(b) / 1024 / 1024 }

// loadClient 极简压测客户端（raw TCP + protocol.Frame + protobuf）。
type loadClient struct {
	conn net.Conn
	seq  int64
}

func dial(addr string) (*loadClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &loadClient{conn: conn}, nil
}

func (c *loadClient) send(route int32, payload []byte) error {
	c.seq++
	f := (&protocol.Frame{Route: route, Seq: c.seq, Payload: payload}).Encode()
	var lb [4]byte
	binary.BigEndian.PutUint32(lb[:], uint32(len(f)))
	if _, err := c.conn.Write(lb[:]); err != nil {
		return err
	}
	_, err := c.conn.Write(f)
	return err
}

func (c *loadClient) recv(timeout time.Duration) (int32, []byte, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	var lb [4]byte
	if _, err := io.ReadFull(c.conn, lb[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(lb[:])
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.conn, buf); err != nil {
		return 0, nil, err
	}
	f, err := protocol.DecodeFrame(buf)
	if err != nil {
		return 0, nil, err
	}
	code, payload := gate.DecodeDown(f.Payload)
	return code, payload, nil
}

func (c *loadClient) login(account string) error {
	payload, err := proto.Marshal(&user.LoginReq{Account: account, Password: "pw"})
	if err != nil {
		return err
	}
	if err := c.send(gen.RouteUserLogin, payload); err != nil {
		return err
	}
	code, _, err := c.recv(5 * time.Second)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("login code=%d", code)
	}
	return nil
}

func (c *loadClient) query(itemID int64) error {
	payload, err := proto.Marshal(&bag.QueryItemReq{ItemId: itemID})
	if err != nil {
		return err
	}
	if err := c.send(gen.RouteBagQueryItem, payload); err != nil {
		return err
	}
	code, _, err := c.recv(5 * time.Second)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("query code=%d", code)
	}
	return nil
}

func (c *loadClient) close() { _ = c.conn.Close() }
