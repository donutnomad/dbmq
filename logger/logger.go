package logger

import (
	"log/slog"
	"os"
	"sync/atomic"
)

var logger atomic.Pointer[slog.Logger]

func GetLogger() *slog.Logger {
	if l := logger.Load(); l != nil {
		return l
	}
	l := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level:     slog.LevelDebug,
		AddSource: false,
	}))
	if !logger.CompareAndSwap(nil, l) {
		return GetLogger() // 其他 goroutine 已设置
	}
	return l
}

// SetLogger 替换日志记录器，可在运行中调用；传入 nil 恢复默认
func SetLogger(l *slog.Logger) {
	logger.Store(l)
}
