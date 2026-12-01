// Package log 提供框架统一日志出口。
//
// M1 阶段使用标准库 log 实现，接口保持简单（Info/Warn/Error 三个等级），
// 后续可无缝替换为 zap（spec §4.2 组件清单），业务侧无需改动。
package log

import (
	stdlog "log"
	"os"
)

var (
	// Info 普通运行日志。
	Info = stdlog.New(os.Stdout, "[INFO]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	// Warn 告警日志（可恢复异常、丢弃消息等）。
	Warn = stdlog.New(os.Stdout, "[WARN]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	// Error 错误日志（panic 隔离、投递失败等）。
	Error = stdlog.New(os.Stderr, "[ERROR] ", stdlog.LstdFlags|stdlog.Lmicroseconds)
)
