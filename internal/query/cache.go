package query

import (
	"context"
	"sync"
	"time"
)

// cached 缓存一项开销大的统计，供频繁刷新的仪表板使用。同时到来的请求只计算一次
type cached[T any] struct {
	init   sync.Once
	lock   chan struct{} // 容量为 1。不用 sync.Mutex：等待其他请求的结果时须受 ctx 限制
	value  T
	expire time.Time
}

// get 返回缓存的结果，过期则重新计算。
// 有效期为计算耗时的 factor 倍，使其最多占用约 1/factor 的时间，但不超过 1 分钟。
// 计算不随发起的请求取消：客户端断开后，语句仍会在数据库中执行完。若丢弃其结果，耗时超过请求时限的统计每次都从头开始，语句越积越多
func (c *cached[T]) get(ctx context.Context, factor int, load func(context.Context) (T, error)) (value T, err error) {
	c.init.Do(func() { c.lock = make(chan struct{}, 1) })
	select {
	case c.lock <- struct{}{}:
		defer func() { <-c.lock }()
	case <-ctx.Done():
		return value, ctx.Err()
	}
	if time.Now().Before(c.expire) {
		return c.value, nil
	}
	loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
	defer cancel()
	start := time.Now()
	if value, err = load(loadCtx); err != nil {
		return value, err
	}
	c.value, c.expire = value, time.Now().Add(min(time.Duration(factor)*time.Since(start), time.Minute))
	return value, nil
}
