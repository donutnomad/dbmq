package query

import (
	"sync"
	"time"
)

// cached 缓存一项开销大的统计，供频繁刷新的仪表板使用。同时到来的请求只计算一次
type cached[T any] struct {
	mu     sync.Mutex
	value  T
	expire time.Time
}

// get 返回缓存的结果，过期则重新计算。
// 有效期为计算耗时的 factor 倍，使其最多占用约 1/factor 的时间，但不超过 limit
func (c *cached[T]) get(factor int, limit time.Duration, load func() (T, error)) (T, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().Before(c.expire) {
		return c.value, nil
	}
	start := time.Now()
	value, err := load()
	if err != nil {
		return value, err
	}
	c.value, c.expire = value, time.Now().Add(min(time.Duration(factor)*time.Since(start), limit))
	return value, nil
}
