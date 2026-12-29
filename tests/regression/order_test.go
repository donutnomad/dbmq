//go:build integration

package regression

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 消息表较小时，清理不得等待其他 Topic 被锁住的行，也不得因此阻塞转发。
func TestCleanup_SmallTableNotBlocked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "old", 1, nil)
	createTopic(t, db, "other", 1, nil)
	repo := messagerepo.New(db)
	p := newProducer(t, db)
	sendBatch(t, p, "old", 3000)
	relayAll(t, db, 100)
	send(t, p, "other", 1)
	relayAll(t, db)
	require.NoError(t, db.Exec("ANALYZE TABLE mq_messages, mq_message_batches").Error)

	tx := db.Begin()
	require.NoError(t, tx.Error)
	defer tx.Rollback()
	require.NoError(t, tx.Exec("UPDATE mq_messages SET message_key = 'x' WHERE topic = 'other'").Error)
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	n, _, err := repo.DeleteExpired(ctx, "", "old", 0, 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 1000, n)
	assert.EqualValues(t, 2000, messagesIn(t, db, "old", 0))
}

// 某个 Topic 积压大量过期消息时，其他 Topic 也须及时得到清理。
func TestCleanup_TopicsTakeTurns(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 1, nil)
	p := newProducer(t, db)
	sendBatch(t, p, "a", 40_000)
	sendBatch(t, p, "b", 10)
	relayAll(t, db)
	backdate(t, db, 8)

	done := make(chan error, 1)
	go func() { done <- newCoordinator(db).CleanupExpiredMessages(bg) }()
	require.Eventually(t, func() bool { return messagesIn(t, db, "b", 0) == 0 }, 30*time.Second, 10*time.Millisecond)
	assert.Positive(t, messagesIn(t, db, "a", 0), "b 须等 a 全部清理完")
	require.NoError(t, <-done)
	assert.Zero(t, messagesIn(t, db, "a", 0))
}

// 删除正在写入的 Topic 不得残留消息：残留的消息无法清理，重建同名 Topic 后还会被消费。
func TestAdmin_DeleteTopicWhileSending(t *testing.T) {
	t.Parallel()
	for _, isolation := range []string{"READ-COMMITTED", "REPEATABLE-READ"} {
		t.Run(isolation, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			session := openDB(t, dbName(t, db), "transaction_isolation", "'"+isolation+"'")
			t.Cleanup(func() { closeDB(session) })
			ctx, stop := context.WithCancel(bg)
			var senders sync.WaitGroup
			for range 6 {
				senders.Go(func() {
					for ctx.Err() == nil { // Topic 不存在时会报错
						_ = session.Transaction(func(tx *gorm.DB) error {
							p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
							if err == nil {
								_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
							}
							return err
						})
					}
				})
			}
			stopRelay := relayLoop(t, session, 1000)
			for range 10 {
				createTopic(t, session, "t", 1, nil)
				time.Sleep(50 * time.Millisecond)
				require.NoError(t, dbmq.NewAdminClient(session).DeleteTopics(bg, []string{"t"}))
				time.Sleep(30 * time.Millisecond)
				assert.Zero(t, messagesIn(t, db, "t", 0))
				assert.Zero(t, countRows(t, db, "mq_message_batches"))
				assert.Zero(t, pendingIn(t, db))
			}
			stop()
			senders.Wait()
			stopRelay()
		})
	}
}

// 删除 Topic 须等待尚未提交的发送，否则删除之后仍会有它的消息；期间不得阻塞其他 Topic 的发送与转发。
func TestAdmin_DeleteTopicWaitsForSend(t *testing.T) {
	t.Parallel()
	for _, isolation := range []string{"READ-COMMITTED", "REPEATABLE-READ"} {
		t.Run(isolation, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			session := openDB(t, dbName(t, db), "transaction_isolation", "'"+isolation+"'")
			defer closeDB(session)
			createTopic(t, db, "t", 1, nil)
			createTopic(t, db, "u", 1, nil)
			send(t, newProducer(t, db), "t", 3)
			relayAll(t, db)

			writer := session.Begin()
			require.NoError(t, writer.Error)
			defer writer.Rollback()
			send(t, newProducer(t, writer), "t", 1)
			deleted := make(chan error, 1)
			go func() { deleted <- dbmq.NewAdminClient(session).DeleteTopics(bg, []string{"t"}) }()
			require.Eventually(t, func() bool { return messagesIn(t, db, "t", 0) == 0 }, 10*time.Second, 20*time.Millisecond)

			ctx, cancel := context.WithTimeout(bg, 5*time.Second)
			defer cancel()
			_, err := newProducer(t, session).Send(ctx, dbmq.ProducerMessage{Topic: "u", Value: []byte("1")})
			require.NoError(t, err)
			relayAll(t, session)
			assert.EqualValues(t, 1, messagesIn(t, db, "u", 0))
			require.Empty(t, deleted, "没有等待未提交的发送")

			require.NoError(t, writer.Commit().Error)
			require.NoError(t, <-deleted)
			assert.Zero(t, pendingIn(t, db))
			assert.Zero(t, messagesIn(t, db, "t", 0))
		})
	}
}

// 在线的 latest 消费组不得因 Topic 删除后重建而跳过消息，包括以不同大小写重建。
func TestAdmin_RecreateTopicKeepsPosition(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"t", "T"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			startCoordinator(t, db)
			createTopic(t, db, name, 1, nil)
			cfg := dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", ConsumeStrategy: dbmq.ConsumeFromLatest}
			c := startConsumer(t, cfg, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 3)
			got := pollBatch(t, c, 3)
			require.Len(t, got, 3)
			c.Acknowledge(got...)
			require.NoError(t, c.CommitSync(bg))

			admin := dbmq.NewAdminClient(db)
			require.NoError(t, admin.DeleteTopics(bg, []string{"t"}))
			createTopic(t, db, "t", 4, nil) // 新增的分区也须从头消费
			c.Close()
			want := send(t, newProducer(t, db), "t", 12)
			c = startConsumer(t, cfg, "t")
			waitReady(t, c)
			got = pollBatch(t, c, 12)
			assert.ElementsMatch(t, want, numbersOf(got))
		})
	}
}

// 重建时名称只差大小写、重音或尾部空格，数据库视为同一行进度，消费者改为订阅新名称后须能接着它消费，而不是每次重启都重新定位。
func TestAdmin_RecreateTopicSimilarName(t *testing.T) {
	t.Parallel()
	for old, name := range map[string]string{"café": "cafe", "Straße": "Strasse", "orders ": "orders", "Orders": "orders"} {
		t.Run(old, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			startCoordinator(t, db)
			require.NoError(t, db.Exec("INSERT INTO mq_topics (topic_name, partition_count, configs, created_at) VALUES (?, 1, '{}', NOW())", old).Error)
			cfg := dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", ConsumeStrategy: dbmq.ConsumeFromLatest}
			c := startConsumer(t, cfg, old)
			waitReady(t, c)
			require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(bg, []string{old}))
			createTopic(t, db, name, 2, nil)
			c.Close()
			for range 2 {
				want := send(t, newProducer(t, db), name, 4)
				c = startConsumer(t, cfg, name)
				waitReady(t, c)
				got := pollBatch(t, c, 4)
				assert.ElementsMatch(t, want, numbersOf(got))
				c.Acknowledge(got...)
				require.NoError(t, c.CommitSync(bg))
				c.Close()
			}
			// 清理的低水位线须能找到进度
			require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET offline = FALSE").Error)
			topics, err := topicrepo.New(db).GetAll(bg)
			require.NoError(t, err)
			low, _, err := consumerprogressrepo.New(db).GetLowWatermarks(bg, topics)
			require.NoError(t, err)
			for p, seq := range low {
				assert.Positive(t, seq, p)
			}
		})
	}
}

// 创建 Topic 时补全进度，不得重新写入期间被删除的消费组。
func TestAdmin_FillPartitionsDeletedGroup(t *testing.T) {
	t.Parallel()
	for _, isolation := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
		t.Run(isolation, func(t *testing.T) {
			t.Parallel()
			db := openDB(t, dbName(t, newDB(t)), "transaction_isolation", "'"+isolation+"'", "sql_safe_updates", "1")
			defer closeDB(db)
			progress := consumerprogressrepo.New(db)
			for _, g := range []string{"a", "b", "c"} {
				require.NoError(t, commitAt(bg, progress, g, 1, types.PartitionInfo{Topic: "t"}, 5))
			}
			// 查询消费组列表之后、写入 b、c 之前，b 已被删除，c 正在删除
			deleting := db.Begin()
			require.NoError(t, deleting.Error)
			deleted := false
			log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
				if !deleted && strings.HasPrefix(sql, "INSERT") {
					deleted = true
					require.NoError(t, consumerprogressrepo.New(db).DeleteByGroup(bg, "b"))
					require.NoError(t, consumerprogressrepo.New(deleting).DeleteByGroup(bg, "c"))
					time.AfterFunc(500*time.Millisecond, func() { deleting.Commit() })
				}
			}}
			require.NoError(t, consumerprogressrepo.FillPartitions(db.Session(&gorm.Session{Logger: log}), "t", 3))
			require.True(t, deleted)
			time.Sleep(time.Second) // 等待 c 删除完成
			var rows []string
			require.NoError(t, db.Raw("SELECT CONCAT(group_id, `partition`, ':', last_consumed_seq) FROM mq_consumer_group_progress ORDER BY 1").Scan(&rows).Error)
			assert.Equal(t, []string{"a0:5", "a1:-1", "a2:-1"}, rows)
		})
	}
}

// 删除 Topic 的事务可能持续数秒（Topic 很多或网络延迟高），期间不得阻塞其他 Topic 的提交。
func TestAdmin_DeleteTopicsKeepsCommitsUnblocked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	progress := consumerprogressrepo.New(db)
	for _, topic := range []string{"other", "deleted"} {
		createTopic(t, db, topic, 1, nil)
		require.NoError(t, commitAt(bg, progress, "g", 1, types.PartitionInfo{Topic: topic}, 5))
	}
	commits := 0
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		if strings.HasPrefix(sql, "DELETE") && strings.Contains(sql, "mq_consumer_group_progress") { // 事务尚未结束
			commits++
			ctx, cancel := context.WithTimeout(bg, 2*time.Second)
			defer cancel()
			assert.NoError(t, commitAt(ctx, progress, "g", 1, types.PartitionInfo{Topic: "other"}, 6))
		}
	}}
	require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: log})).DeleteTopics(bg, []string{"deleted"}))
	assert.Equal(t, 1, commits)
	assert.EqualValues(t, 1, countRows(t, db, "mq_consumer_group_progress"))
}

// 在使用方的事务中创建 Topic，事务结束前不得阻塞其他 Topic 的提交。
func TestAdmin_CreateTopicInUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	progress := consumerprogressrepo.New(db)
	for _, topic := range []string{"other", "recreated"} {
		require.NoError(t, commitAt(bg, progress, "g", 1, types.PartitionInfo{Topic: topic}, 5))
	}
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		for _, topic := range []string{"new", "Recreated"} {
			createTopic(t, tx, topic, 2, nil)
			ctx, cancel := context.WithTimeout(bg, 2*time.Second)
			defer cancel()
			assert.NoError(t, commitAt(ctx, progress, "g", 1, types.PartitionInfo{Topic: "other"}, 6), "创建 "+topic)
			assert.NoError(t, commitAt(ctx, progress, "g2", 1, types.PartitionInfo{Topic: "other"}, 6), "创建 "+topic)
		}
		return nil
	}))
	assert.EqualValues(t, 5, committed(t, db, "g", "Recreated", 0))
}

// 删除 Topic 期间向它发送，应得知 Topic 不存在，而不是数据库的死锁错误；多个管理员以不同顺序同时删除时也不得死锁。
func TestAdmin_DeleteTopicNoDeadlockErrors(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	topics := []string{"a", "b", "c", "d"}
	isDeadlock := func(err error) bool {
		var mysqlErr *mysqldriver.MySQLError
		return errors.As(err, &mysqlErr) && mysqlErr.Number == 1213
	}
	var deadlocks, sent atomic.Int64
	ctx, stop := context.WithCancel(bg)
	var senders sync.WaitGroup
	p := newProducer(t, db)
	for i := range 16 {
		senders.Go(func() {
			for ctx.Err() == nil {
				_, err := p.Send(bg, dbmq.ProducerMessage{Topic: topics[i%len(topics)], Value: []byte("1")})
				if err == nil {
					sent.Add(1)
				} else if isDeadlock(err) {
					deadlocks.Add(1)
				}
			}
		})
	}
	stopRelay := relayLoop(t, db, 1000)
	for range 10 {
		for _, topic := range topics {
			createTopic(t, db, topic, 1, nil)
		}
		time.Sleep(50 * time.Millisecond)
		var admins sync.WaitGroup
		for i := range 4 {
			names := slices.Clone(topics)
			if i%2 == 1 {
				slices.Reverse(names)
			}
			admins.Go(func() {
				if isDeadlock(dbmq.NewAdminClient(db).DeleteTopics(bg, names)) {
					t.Error("删除 Topic 时死锁")
				}
			})
		}
		admins.Wait()
		for _, topic := range topics {
			assert.Zero(t, messagesIn(t, db, topic, 0))
		}
	}
	stop()
	senders.Wait()
	stopRelay()
	assert.Zero(t, countRows(t, db, "mq_message_batches"))
	assert.Zero(t, pendingIn(t, db))
	assert.Positive(t, sent.Load())
	assert.Zero(t, deadlocks.Load(), "发送返回了死锁错误")
}

// 备份等长事务期间删除 Topic 不得锁住其他 Topic 的行：刚删除的行尚未被 purge 时，优化器会倾向于全表扫描。
func TestAdmin_DeleteTopicDuringLongTransaction(t *testing.T) {
	t.Parallel()
	const rows = 5000
	for table, prepare := range map[string]func(t *testing.T, db *gorm.DB){
		"mq_inbox": func(t *testing.T, db *gorm.DB) {
			sendBatch(t, newProducer(t, db), "big", rows)
			send(t, newProducer(t, db), "other", 20)
		},
		"mq_messages": func(t *testing.T, db *gorm.DB) {
			sendBatch(t, newProducer(t, db), "big", rows)
			send(t, newProducer(t, db), "other", 20)
			relayAll(t, db)
		},
		"mq_message_batches": func(t *testing.T, db *gorm.DB) {
			for _, topic := range []string{"other", "big"} {
				require.NoError(t, db.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id, last_seq)"+
					" WITH RECURSIVE c(i) AS (SELECT /*+ SET_VAR(cte_max_recursion_depth = 10000) */ 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?) SELECT ?, 0, 1, 0, i FROM c", rows, topic).Error)
			}
			send(t, newProducer(t, db), "other", 20)
			relayAll(t, db)
		},
	} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "big", 1, nil)
			createTopic(t, db, "other", 1, nil)
			prepare(t, db)
			require.NoError(t, db.Exec("ANALYZE TABLE mq_inbox, mq_messages, mq_message_batches").Error)

			snapshot := db.Begin()
			require.NoError(t, snapshot.Error)
			defer snapshot.Rollback()
			countRows(t, snapshot, "mq_topics")
			open := db.Begin()
			require.NoError(t, open.Error)
			defer open.Rollback()
			require.NoError(t, open.Exec("SELECT * FROM "+table+" WHERE topic = 'other' ORDER BY id DESC LIMIT 1 FOR UPDATE").Error)

			ctx, cancel := context.WithTimeout(bg, 10*time.Second)
			defer cancel()
			require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(ctx, []string{"big"}))
			require.NoError(t, open.Rollback().Error)
			relayAll(t, db)
			assert.EqualValues(t, 20, messagesIn(t, db, "other", 0))
			assert.Zero(t, messagesIn(t, db, "big", 0))
			assert.Zero(t, countRows(t, db.Where("topic = 'big' AND pending = 1"), "mq_inbox"))
		})
	}
}
