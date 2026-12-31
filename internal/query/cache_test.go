package query

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// 耗时超过请求时限的统计也须写入缓存，否则每个请求都从头计算，断开后仍在执行的语句越积越多
func TestCached_SlowerThanRequests(t *testing.T) {
	var c cached[int]
	var loads atomic.Int32
	get := func() (int, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		return c.get(ctx, 50, func(ctx context.Context) (int, error) {
			loads.Add(1)
			select {
			case <-time.After(100 * time.Millisecond):
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() { _, _ = get() })
	}
	wg.Wait()
	value, err := get()
	assert.NoError(t, err)
	assert.Equal(t, 1, value)
	assert.EqualValues(t, 1, loads.Load())
}
