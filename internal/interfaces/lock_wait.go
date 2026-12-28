package interfaces

import (
	"context"
	"fmt"
	"math"
	"time"
)

// LockWaitHint 返回优化器提示，使语句等待全局读锁与 DDL 的时间不超过 ctx 的期限。用于后台重复执行的写入：
// 期限已到只是断开客户端的连接，语句仍在数据库中等待，默认长达一年，每次重试都多留下一条，最终占满 max_connections
func LockWaitHint(ctx context.Context) string {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ""
	}
	return fmt.Sprintf(" /*+ SET_VAR(lock_wait_timeout=%d) */ ", int64(max(1, math.Ceil(time.Until(deadline).Seconds()))))
}
