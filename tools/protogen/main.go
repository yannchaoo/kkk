// Command protogen 是 protobuf 代码生成器（无 protoc/buf 依赖）。
//
// 用 protocompile 解析 proto/ 下的 .proto，构造 CodeGeneratorRequest，
// 依次调用多个 protoc-gen-* 插件（默认 protoc-gen-go + protoc-gen-go-grpc），
// 生成 .pb.go / _grpc.pb.go 到 gen/。
//
// 用法：go run ./tools/protogen -proto proto -out gen
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/pluginpb"
)

func main() {
	protoDir := flag.String("proto", "proto", "proto 根目录")
	outDir := flag.String("out", "gen", "生成输出目录")
	pluginsFlag := flag.String("plugins", "protoc-gen-go,protoc-gen-go-grpc", "逗号分隔的插件名")
	flag.Parse()

	protos, err := collectProtos(*protoDir)
	if err != nil {
		fatal(err)
	}
	if len(protos) == 0 {
		fatal(fmt.Errorf("no .proto found under %s", *protoDir))
	}

	compiler := protocompile.Compiler{
		Resolver: &protocompile.SourceResolver{ImportPaths: []string{*protoDir}},
	}
	files, err := compiler.Compile(context.Background(), protos...)
	if err != nil {
		fatal(fmt.Errorf("compile: %w", err))
	}

	req := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: protos,
		Parameter:      proto.String("paths=source_relative"),
	}
	for _, f := range files {
		req.ProtoFile = append(req.ProtoFile, protodesc.ToFileDescriptorProto(f))
	}

	for _, plugin := range strings.Split(*pluginsFlag, ",") {
		plugin = strings.TrimSpace(plugin)
		if plugin == "" {
			continue
		}
		if err := runPlugin(plugin, req, *outDir); err != nil {
			fatal(err)
		}
	}
}

func runPlugin(name string, req *pluginpb.CodeGeneratorRequest, outDir string) error {
	plugin, err := findPlugin(name)
	if err != nil {
		return err
	}
	in, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	cmd := exec.Command(plugin)
	cmd.Stdin = bytes.NewReader(in)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("%s: %v: %s", name, err, stderr.String())
	}
	var resp pluginpb.CodeGeneratorResponse
	if err := proto.Unmarshal(out, &resp); err != nil {
		return fmt.Errorf("decode response from %s: %w", name, err)
	}
	if resp.Error != nil {
		return fmt.Errorf("%s error: %s", name, resp.GetError())
	}
	for _, f := range resp.File {
		path := filepath.Join(outDir, f.GetName())
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(f.GetContent()), 0o644); err != nil {
			return err
		}
		fmt.Printf("[%s] generated %s\n", name, path)
	}
	return nil
}

func collectProtos(root string) ([]string, error) {
	var out []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(path, ".proto") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		out = append(out, filepath.ToSlash(rel))
		return nil
	})
	sort.Strings(out)
	return out, err
}

func findPlugin(name string) (string, error) {
	if p, err := exec.LookPath(name); err == nil {
		return p, nil
	}
	home, _ := os.UserHomeDir()
	candidate := filepath.Join(home, "go", "bin", name+".exe")
	if _, err := os.Stat(candidate); err == nil {
		return candidate, nil
	}
	return "", fmt.Errorf("%s not found in PATH or ~/go/bin", name)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "protogen: "+err.Error())
	os.Exit(1)
}
