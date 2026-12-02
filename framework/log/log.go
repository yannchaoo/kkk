// Package log 提供框架统一日志出口。
//
// 默认使用标准库 log（Info/Warn/Error 三个 *log.Logger）；调用 SetupZap 可把输出
// 接入 zap（JSON/console、级别、采样），而上层 `log.Info.Printf(...)` 调用无需改动。
package log

import (
	stdlog "log"
	"os"
	"strings"
	"sync"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	// Info 普通运行日志。
	Info = stdlog.New(os.Stdout, "[INFO]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	// Warn 告警日志（可恢复异常、丢弃消息等）。
	Warn = stdlog.New(os.Stdout, "[WARN]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	// Error 错误日志（panic 隔离、投递失败等）。
	Error = stdlog.New(os.Stderr, "[ERROR] ", stdlog.LstdFlags|stdlog.Lmicroseconds)

	zapMu   sync.Mutex
	zapBase *zap.Logger
)

// ZapConfig zap 后端配置。
type ZapConfig struct {
	Production bool   // true：JSON 生产格式；false：console 开发格式
	Level      string // debug/info/warn/error，空为 info
}

// SetupZap 把日志输出切到 zap，并保留 Info/Warn/Error 的 *log.Logger API。
// 每个等级用一个 Writer 适配到对应 zap 级别，整行作为 message。
func SetupZap(cfg ZapConfig) error {
	var zc zap.Config
	if cfg.Production {
		zc = zap.NewProductionConfig()
	} else {
		zc = zap.NewDevelopmentConfig()
	}
	zc.OutputPaths = []string{"stdout"}
	zc.ErrorOutputPaths = []string{"stderr"}
	if cfg.Level != "" {
		lvl, err := zapcore.ParseLevel(cfg.Level)
		if err != nil {
			return err
		}
		zc.Level = zap.NewAtomicLevelAt(lvl)
	}

	base, err := zc.Build()
	if err != nil {
		return err
	}

	zapMu.Lock()
	if zapBase != nil {
		_ = zapBase.Sync()
	}
	zapBase = base
	zapMu.Unlock()

	Info = stdlog.New(&zapWriter{logger: base, level: zapcore.InfoLevel}, "", 0)
	Warn = stdlog.New(&zapWriter{logger: base, level: zapcore.WarnLevel}, "", 0)
	Error = stdlog.New(&zapWriter{logger: base, level: zapcore.ErrorLevel}, "", 0)
	return nil
}

// Sync 刷新 zap 缓冲（无 zap 后端时为空操作）。
func Sync() error {
	zapMu.Lock()
	defer zapMu.Unlock()
	if zapBase == nil {
		return nil
	}
	return zapBase.Sync()
}

// Reset 恢复默认的标准库日志输出（用于测试隔离）。
func Reset() {
	zapMu.Lock()
	defer zapMu.Unlock()
	if zapBase != nil {
		_ = zapBase.Sync()
	}
	zapBase = nil
	Info = stdlog.New(os.Stdout, "[INFO]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	Warn = stdlog.New(os.Stdout, "[WARN]  ", stdlog.LstdFlags|stdlog.Lmicroseconds)
	Error = stdlog.New(os.Stderr, "[ERROR] ", stdlog.LstdFlags|stdlog.Lmicroseconds)
}

// zapWriter 把标准库 Logger 的整行输出按指定级别写入 zap。
type zapWriter struct {
	logger *zap.Logger
	level  zapcore.Level
}

func (w *zapWriter) Write(p []byte) (int, error) {
	w.logger.Log(w.level, strings.TrimRight(string(p), "\n"))
	return len(p), nil
}
