package messagerepo

import (
	"testing"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/stretchr/testify/assert"
)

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
	assert.Equal(t, 1, count(1))
}
