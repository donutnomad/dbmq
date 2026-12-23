//go:build integration

package regression

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 异步复制下主库故障切换，等价于数据库整体回到稍早的时刻，而消费者进程仍在运行、消费位置停在回退之前。
// 尚未复制的消息会丢失，但切换后新写入的消息不得被越过。
func TestFailover_NewMessagesNotSkippedAfterCounterRollback(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)

	consume := func(want int, within time.Duration) (got []int64) {
		ctx, cancel := context.WithTimeout(bg, within)
		defer cancel()
		for len(got) < want && ctx.Err() == nil {
			ms, err := c.Poll(ctx, 100*time.Millisecond)
			if err != nil {
				continue
			}
			for _, m := range ms {
				got = append(got, m.ID)
			}
			c.Acknowledge(ms...)
			require.NoError(t, c.CommitSync(bg))
		}
		return got
	}
	replicated := send(t, p, "t", 10)
	require.Len(t, consume(10, 20*time.Second), 10)
	var counter, progress int64
	require.NoError(t, db.Raw("SELECT next_seq FROM mq_message_sequence").Scan(&counter).Error)
	require.NoError(t, db.Raw("SELECT last_consumed_seq FROM mq_consumer_group_progress").Scan(&progress).Error)
	send(t, p, "t", 20) // 尚未复制到从库
	require.Len(t, consume(20, 20*time.Second), 20)

	// 切换：上面 20 条消息及其编号、消费进度全部丢失
	last := replicated[len(replicated)-1]
	for _, sql := range []string{
		"DELETE FROM mq_messages WHERE id > ?", "DELETE FROM mq_message_batches WHERE first_id > ?",
	} {
		require.NoError(t, db.Exec(sql, last).Error)
	}
	require.NoError(t, db.Exec("UPDATE mq_message_sequence SET next_seq = ?", counter).Error)
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", progress).Error)
	require.NoError(t, db.Exec("ALTER TABLE mq_messages AUTO_INCREMENT = 1").Error)

	after := send(t, p, "t", 10)
	assert.Equal(t, after, consume(10, 5*time.Second), "切换后写入的消息被越过")
}
