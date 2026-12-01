package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Method 一个可远程调用方法。
type Method struct {
	Name     string // 方法名
	ReqType  string // 请求类型名（无包前缀，如 QueryItemReq）
	RespType string // 响应类型名（无包前缀，如 QueryItemResp）
}

// Module 一个业务模块（对应 modules/ 下一个子目录）。
type Module struct {
	Name       string   // 目录名，作为分组字段（如 bag）
	PkgName    string   // 包名（如 bag）
	ImportPath string   // 导入路径
	Ifaces     []string // 导出接口名（如 BagAPI）
	Methods    []Method // 合并所有导出接口的方法
}

// scanModules 扫描 modules 目录下所有模块。
func scanModules(modulesDir, moduleName, service, root string) ([]*Module, error) {
	entries, err := os.ReadDir(modulesDir)
	if err != nil {
		return nil, err
	}
	var modules []*Module
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(modulesDir, e.Name())
		rel, err := filepath.Rel(root, dir)
		if err != nil {
			return nil, err
		}
		importPath := moduleName + "/" + filepath.ToSlash(rel)
		mod, err := scanModule(dir, importPath)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		if mod != nil && len(mod.Methods) > 0 {
			modules = append(modules, mod)
		}
	}
	sort.Slice(modules, func(i, j int) bool { return modules[i].Name < modules[j].Name })
	return modules, nil
}

// scanModule 解析单个模块目录的 api.go，提取导出接口方法。
func scanModule(dir, importPath string) (*Module, error) {
	apiFile := filepath.Join(dir, "api.go")
	if _, err := os.Stat(apiFile); err != nil {
		// 无 api.go 的目录不是模块，跳过。
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, apiFile, nil, parser.ParseComments)
	if err != nil {
		return nil, err
	}

	mod := &Module{
		Name:       filepath.Base(dir),
		PkgName:    f.Name.Name,
		ImportPath: importPath,
	}

	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			it, ok := ts.Type.(*ast.InterfaceType)
			if !ok {
				continue
			}
			if !ast.IsExported(ts.Name.Name) {
				continue
			}
			mod.Ifaces = append(mod.Ifaces, ts.Name.Name)
			for _, m := range it.Methods.List {
				if method := parseMethod(m); method != nil {
					mod.Methods = append(mod.Methods, *method)
				}
			}
		}
	}
	return mod, nil
}

// parseMethod 从接口方法字段提取方法名、请求/响应类型。
// 约定签名：Method(ctx *service.Context, req *ReqType) (*RespType, error)。
func parseMethod(field *ast.Field) *Method {
	if len(field.Names) == 0 {
		return nil
	}
	fn, ok := field.Type.(*ast.FuncType)
	if !ok {
		return nil
	}
	if len(fn.Params.List) < 2 {
		return nil
	}
	if fn.Results == nil || len(fn.Results.List) < 1 {
		return nil
	}
	return &Method{
		Name:     field.Names[0].Name,
		ReqType:  typeName(fn.Params.List[1].Type),
		RespType: typeName(fn.Results.List[0].Type),
	}
}

// typeName 提取类型标识符名（去 * 与包前缀）。
func typeName(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.StarExpr:
		return typeName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.SelectorExpr:
		return t.Sel.Name
	}
	return ""
}

// title 首字母大写（用于常量/类型命名）。
func title(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
