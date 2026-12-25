//go:build integration

package regression

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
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

	rewound := 0
	consume := func(want int, within time.Duration) (got []int64) {
		ctx, cancel := context.WithTimeout(bg, within)
		defer cancel()
		for len(got) < want && ctx.Err() == nil {
			ms, err := c.Poll(ctx, 100*time.Millisecond)
			if err != nil {
				continue
			}
			c.Acknowledge(ms...)
			if c.CommitSync(bg) != nil { // 切换后的首次提交：进度已回退，消息会重新投递
				rewound++
				continue
			}
			for _, m := range ms {
				got = append(got, m.ID)
			}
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
	require.Zero(t, rewound)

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
	assert.LessOrEqual(t, rewound, 1)
}

// 异步复制的故障切换丢失了最近的事务：消息已复制，而处理结果与进度没有。
// 运行中的消费者须从数据库中的进度重新投递，不能从内存中的位置继续。
//
// 用直接改小进度来模拟。切换后没有新消息时靠 server_uuid 发现，见 TestConsumerActor_Heartbeat_ServerChanged。
func TestFailover_ProgressLost(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"业务事务", "手动提交", "自动提交"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			require.NoError(t, db.Exec("CREATE TABLE biz (id BIGINT PRIMARY KEY)").Error)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g", EnableAutoCommit: mode == "自动提交", AutoCommitInterval: 100 * time.Millisecond}, "t")
			waitReady(t, c)
			p := newProducer(t, db)
			record := func(db *gorm.DB, ms []dbmq.ConsumerMessage) error {
				for _, m := range ms {
					if err := db.Exec("INSERT IGNORE INTO biz VALUES (?)", m.ID).Error; err != nil {
						return err
					}
				}
				return nil
			}
			work := func(want int64) bool {
				for end := time.Now().Add(10 * time.Second); time.Now().Before(end); {
					ms, _ := c.Poll(bg, 200*time.Millisecond)
					switch mode { // 提交失败的稍后会重新投递
					case "业务事务":
						_ = db.Transaction(func(tx *gorm.DB) error {
							if err := record(tx, ms); err != nil {
								return err
							}
							return c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...)
						})
					case "手动提交":
						require.NoError(t, record(db, ms))
						_ = c.CommitMessages(bg, ms...)
					case "自动提交":
						require.NoError(t, record(db, ms))
						c.Acknowledge(ms...)
						time.Sleep(200 * time.Millisecond)
					}
					var n int64
					require.NoError(t, db.Raw("SELECT COUNT(*) FROM biz").Scan(&n).Error)
					if n == want {
						return true
					}
				}
				return false
			}
			send(t, p, "t", 5)
			require.True(t, work(5))
			_, _ = c.Poll(bg, 50*time.Millisecond) // 确认在事务中提交的进度
			replicated := committed(t, db, "g", "t", 0)
			lost := send(t, p, "t", 5)
			require.True(t, work(10))
			_, _ = c.Poll(bg, 50*time.Millisecond)
			require.Greater(t, committed(t, db, "g", "t", 0), replicated)

			require.NoError(t, db.Exec("DELETE FROM biz WHERE id >= ?", lost[0]).Error)
			require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", replicated).Error)

			send(t, p, "t", 1)
			assert.True(t, work(11), "丢失了处理结果的消息没有重新投递")
		})
	}
}

// 切换之前投递、之后才提交的消息，不得使进度越过丢失的那部分，即使调用者重试提交。
func TestFailover_LateCommit(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", PollFetchLimit: 2}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 6)
	first := pollBatch(t, c, 2)
	require.NoError(t, c.CommitMessages(bg, first...))
	second := pollBatch(t, c, 2)
	require.NoError(t, c.CommitMessages(bg, second...))
	third := pollBatch(t, c, 2)

	lost := first[1].Seq
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", lost).Error)
	require.Error(t, c.CommitMessages(bg, third...))
	require.NoError(t, c.CommitMessages(bg, third...), "重试时忽略，否则一直重试的调用者会卡住")
	c.Acknowledge(third...)
	require.NoError(t, c.CommitSync(bg))
	require.Equal(t, lost, committed(t, db, "g", "t", 0))

	for _, want := range [][]dbmq.ConsumerMessage{second, third} {
		ms := pollBatch(t, c, 2)
		require.Equal(t, want[0].ID, ms[0].ID)
		require.NoError(t, c.CommitMessages(bg, ms...))
	}
	require.Equal(t, third[1].Seq, committed(t, db, "g", "t", 0))
}
