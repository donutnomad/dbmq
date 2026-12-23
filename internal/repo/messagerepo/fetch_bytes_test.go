package messagerepo

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/stretchr/testify/assert"
)

func TestNextFetchBytes(t *testing.T) {
	const limit = 1 << 20
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := time.Now()
	assert.EqualValues(t, 2*limit, nextFetchBytes(ctx, limit, now), "很快完成：加倍")
	assert.EqualValues(t, limit+limit/16, nextFetchBytes(ctx, limit, now.Add(-5*time.Second)), "已用去三分之一的时间：缓慢提高")
	assert.EqualValues(t, maxFetchBytes, nextFetchBytes(ctx, maxFetchBytes, now))
	assert.EqualValues(t, 2*limit, nextFetchBytes(context.Background(), limit, now), "没有期限")
}

// 空消息体也须受拉取上限约束，否则分区多、PollFetchLimit 大且网络慢时，每次拉取都会超时，永远无法消费。
func TestTakeWithin_EmptyBodies(t *testing.T) {
	const partitions, limit = 100, 5000
	lastSeq := int64(limit)
	pages := make([][]messageRef, partitions)
	for i := range pages {
		pages[i] = refsAfter([]BatchPO{{FirstID: 1, LastID: limit, LastSeq: &lastSeq}}, message.FetchRequest{Limit: limit})
	}
	count := func(budget int64) (n int) {
		for _, taken := range takeWithin(pages, budget) {
			n += taken
		}
		return
	}
	assert.LessOrEqual(t, count(maxFetchBytes), maxFetchBytes/rowOverhead)
	assert.LessOrEqual(t, count(1<<20), (1<<20)/rowOverhead)
	assert.Equal(t, 1, count(1))
}
