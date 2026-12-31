package messagerepo

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
)

// 等待期间检查过的批次移出内存后，不能当作不确定有没有新消息：否则其他 Topic 消息很多时，每个等待者都会反复查询
func TestRecent_WaitIgnoresCheckedBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRecent(nil)
		r.last = position{ID: 1, ServerID: "s"}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		go func() {
			for id := int64(2); id < 50; id++ { // 每秒一个批次，保留 recentMaxAge
				time.Sleep(time.Second)
				r.mu.Lock()
				r.add(BatchPO{ID: id, Topic: "busy", FirstID: id, LastID: id, LastSeq: id}, nil, time.Now())
				r.last.ID = id
				r.evict(time.Now())
				r.wake()
				r.mu.Unlock()
			}
		}()
		next, changed, all, err := r.Wait(ctx, Cursor{ServerID: "s", ID: 1}, []types.PartitionInfo{{Topic: "quiet"}})
		assert.NoError(t, err)
		assert.Equal(t, Cursor{ServerID: "s", ID: 49}, next)
		assert.Empty(t, changed)
		assert.False(t, all)
	})
}
