package logger

import (
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// 多个 goroutine 首次取用时必须得到同一个实例；配合 -race 检查数据竞争。
func TestGetLogger_Concurrent(t *testing.T) {
	SetLogger(nil)
	t.Cleanup(func() { SetLogger(nil) })
	got := make([]*slog.Logger, 32)
	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() { got[i] = GetLogger() })
	}
	wg.Wait()
	for _, l := range got {
		assert.Same(t, got[0], l)
	}

	custom := slog.New(slog.NewTextHandler(io.Discard, nil))
	SetLogger(custom)
	assert.Same(t, custom, GetLogger())
}
