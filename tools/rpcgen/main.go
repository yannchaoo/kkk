// Package main 实现 rpcgen 代码生成器（spec §5.4）。
//
// 扫描 services/{service}/modules/*/api.go 的导出接口，提取可远程调用方法，
// 经 msgid 分配消息号，生成四类产物到 services/{service}/gen/：
//
//   - routes_gen.go  消息号常量
//   - client_gen.go  按服务聚合的调用方 stub（game.To(id).Bag.QueryItem(req, cb)）
//   - exports_gen.go 注册胶水（把 handler 注册到 service）
//   - names_gen.go   可读名映射表
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/kkk/gameserver/framework/msgid"
)

func main() {
	var (
		root     = flag.String("root", ".", "项目根目录")
		service  = flag.String("service", "", "服务名（如 game），对应 services/{service}")
		lockPath = flag.String("lock", "msgid.lock", "消息号 lock 文件相对路径")
	)
	flag.Parse()
	if *service == "" {
		fatal("must specify -service")
	}

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		fatal(fmt.Sprintf("resolve root: %v", err))
	}

	// 读 module 名，用于计算模块 import path。
	moduleName, err := readModuleName(filepath.Join(absRoot, "go.mod"))
	if err != nil {
		fatal(fmt.Sprintf("read go.mod: %v", err))
	}

	// 加载消息号注册表。
	reg, err := msgid.Load(filepath.Join(absRoot, *lockPath))
	if err != nil {
		fatal(fmt.Sprintf("load msgid.lock: %v", err))
	}

	// 扫描模块。
	modulesDir := filepath.Join(absRoot, "services", *service, "modules")
	modules, err := scanModules(modulesDir, moduleName, *service, absRoot)
	if err != nil {
		fatal(fmt.Sprintf("scan modules: %v", err))
	}
	if len(modules) == 0 {
		fatal(fmt.Sprintf("no modules found under %s", modulesDir))
	}

	// 生成目录。
	genDir := filepath.Join(absRoot, "services", *service, "gen")
	if err := os.MkdirAll(genDir, 0o755); err != nil {
		fatal(fmt.Sprintf("mkdir gen: %v", err))
	}

	g := &generator{service: *service, modules: modules, reg: reg}
	g.prepare()

	outputs := []struct {
		name string
		gen  func() string
	}{
		{"routes_gen.go", g.routes},
		{"client_gen.go", g.client},
		{"exports_gen.go", g.exports},
		{"names_gen.go", g.names},
	}
	for _, o := range outputs {
		if err := os.WriteFile(filepath.Join(genDir, o.name), []byte(o.gen()), 0o644); err != nil {
			fatal(fmt.Sprintf("write %s: %v", o.name, err))
		}
		fmt.Printf("generated %s\n", filepath.Join(genDir, o.name))
	}

	// 回写消息号。
	if err := reg.Save(filepath.Join(absRoot, *lockPath)); err != nil {
		fatal(fmt.Sprintf("save msgid.lock: %v", err))
	}
	fmt.Printf("msgid.lock updated (%d entries)\n", reg.Len())
}

func readModuleName(gomodPath string) (string, error) {
	data, err := os.ReadFile(gomodPath)
	if err != nil {
		return "", err
	}
	// 简单解析首行 "module github.com/xxx/yyy"。
	for _, line := range splitLines(string(data)) {
		if len(line) >= 7 && line[:7] == "module " {
			return trimSpace(line[7:]), nil
		}
	}
	return "", fmt.Errorf("module directive not found in %s", gomodPath)
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func trimSpace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "rpcgen: "+msg)
	os.Exit(1)
}
