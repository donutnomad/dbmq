//go:build integration

package regression

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 长事务（如备份）期间，同一事务中先后发送的消息不得乱序，无论提交发生在编号过程中的哪一刻。
func TestSequencer_PurgeLagKeepsOrder(t *testing.T) {
	t.Parallel()
	for name, uncommitted := range map[string]int{
		"few-uncommitted":  0,
		"many-uncommitted": 25_000, // 待编号的批次多到需要分页
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			blockPurge(t, db, 200_000)
			if uncommitted > 0 {
				open := db.Begin()
				require.NoError(t, open.Error)
				defer open.Rollback()
				require.NoError(t, open.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id)"+
					" SELECT 'other', 0, 0, 0 FROM digits a, digits b, digits c, digits d, digits e LIMIT ?", uncommitted).Error)
			}

			ctx, stop := context.WithCancel(bg)
			defer stop()
			var sequencers, writers sync.WaitGroup
			for range 2 {
				repo := messagerepo.New(openDB(t, dbName(t, db)))
				sequencers.Go(func() {
					for ctx.Err() == nil {
						if _, err := repo.AssignSeqs(ctx, 2000); err != nil && ctx.Err() == nil {
							t.Error(err)
							return
						}
					}
				})
			}
			const perTx = 5
			sent := make([]int, 20)
			deadline := time.Now().Add(8 * time.Second)
			writerDB := openDB(t, dbName(t, db))
			for w := range sent {
				writers.Go(func() {
					for time.Now().Before(deadline) {
						err := writerDB.Transaction(func(tx *gorm.DB) error {
							p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
							for i := 0; i < perTx && err == nil; i++ {
								_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: strconv.Itoa(w), Value: fmt.Appendf(nil, "%d", sent[w]+i)})
								time.Sleep(3 * time.Millisecond)
							}
							return err
						})
						if err != nil {
							t.Error(err)
							return
						}
						sent[w] += perTx
					}
				})
			}
			writers.Wait()
			total := 0
			for _, n := range sent {
				total += n
			}
			require.Eventually(t, func() bool {
				var pending int64
				err := db.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE topic = 't' AND last_seq IS NULL").Scan(&pending).Error
				return err == nil && pending == 0
			}, 20*time.Second, 50*time.Millisecond)
			stop()
			sequencers.Wait()

			next, received, disorder := map[string]int{}, 0, 0
			for after := int64(0); ; {
				ms, err := messagerepo.New(db).Fetch(bg, "t", 0, after, 1000)
				require.NoError(t, err)
				if len(ms) == 0 {
					break
				}
				for _, m := range ms {
					n, err := strconv.Atoi(string(m.Body))
					require.NoError(t, err)
					if n != next[m.MessageKey] {
						disorder++
					}
					next[m.MessageKey] = n + 1
				}
				received += len(ms)
				after = ms[len(ms)-1].Seq
			}
			assert.Equal(t, total, received)
			assert.Zero(t, disorder, "共 %d 条消息", total)
		})
	}
}

// 在使用方的事务中发送时 ctx 到期，已执行的写入须撤销：使用方仍可能提交该事务，
// 残留的消息没有批次，永远不会被消费和清理。
func TestProducer_ContextExpiredInUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var expire func()
	db.Logger = &sqlHook{Interface: db.Logger, fn: func(sql string, _ time.Duration) {
		if expire != nil && strings.HasPrefix(sql, "INSERT INTO `mq_messages`") {
			expire()
			expire = nil
		}
	}}
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		p := newProducer(t, tx)
		if _, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")}); err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(bg)
		expire = cancel // 消息写入后、批次写入前到期
		_, err := p.Send(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("2")})
		require.Nil(t, expire, "未在消息写入后到期")
		require.ErrorIs(t, err, context.Canceled)
		_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("3")})
		return err
	}))
	assert.EqualValues(t, 2, messagesIn(t, db, "t", 0))
	assignAll(t, db)
	ms, err := messagerepo.New(db).Fetch(bg, "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, ms, 2)
	assert.Equal(t, []string{"1", "3"}, []string{string(ms[0].Body), string(ms[1].Body)})
}

// 消息表较小时，清理不得等待其他未提交的发送，也不得因此阻塞编号。
func TestCleanup_SmallTableNotBlocked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "old", 1, nil)
	createTopic(t, db, "other", 1, nil)
	repo := messagerepo.New(db)
	for range 30 {
		require.NoError(t, repo.CreateBatch(bg, messagesOf("old", 100)))
	}
	assignAll(t, db)
	require.NoError(t, db.Exec("ANALYZE TABLE mq_messages, mq_message_batches").Error)

	tx := db.Begin()
	require.NoError(t, tx.Error)
	defer tx.Rollback()
	send(t, newProducer(t, tx), "other", 1)
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	n, err := repo.DeleteExpired(ctx, "", "old", 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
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
	repo := messagerepo.New(db)
	for range 40 {
		require.NoError(t, repo.CreateBatch(bg, messagesOf("a", 1000)))
	}
	require.NoError(t, repo.CreateBatch(bg, messagesOf("b", 10)))
	assignAll(t, db)
	backdate(t, db, 8)

	done := make(chan error, 1)
	go func() { done <- newCoordinator(db).CleanupExpiredMessages(bg) }()
	require.Eventually(t, func() bool { return messagesIn(t, db, "b", 0) == 0 }, 30*time.Second, 10*time.Millisecond)
	assert.Positive(t, messagesIn(t, db, "a", 0), "b 须等 a 全部清理完")
	require.NoError(t, <-done)
	assert.Zero(t, messagesIn(t, db, "a", 0))
}

func messagesOf(topic string, n int) []*message.Message {
	ms := make([]*message.Message, n)
	for i := range ms {
		ms[i] = &message.Message{Topic: topic, Body: []byte("1")}
	}
	return ms
}

// 有写入的长事务期间重启协调器后，新实例须能立即编号：它若先用普通查询，该查询随已编号的批次数变慢，
// 数百万批次时每次都会超时，新消息永远不可消费。
func TestSequencer_RestartDuringLongTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	blockPurge(t, db, 400_000)
	p := newProducer(t, db)
	fastest := func(assign func() (int, error)) time.Duration {
		best := time.Hour
		for range 5 {
			send(t, p, "t", 1)
			start := time.Now()
			n, err := assign()
			best = min(best, time.Since(start))
			require.NoError(t, err)
			require.Equal(t, 1, n)
		}
		return best
	}
	running := messagerepo.New(db)
	for range 2 {
		_, err := running.AssignSeqs(bg, 2000)
		require.NoError(t, err)
	}
	base := fastest(func() (int, error) { return running.AssignSeqs(bg, 2000) })
	restarted := fastest(func() (int, error) { return messagerepo.New(db).AssignSeqs(bg, 2000) })
	assert.Less(t, restarted, 3*base+50*time.Millisecond, "一直运行的实例用时 %v", base)
}

// 未提交的批次数略少于一页时，其后已提交的批次须一次编完，不能每轮只编寥寥几个。
func TestSequencer_NearlyFullPageOfUncommitted(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	blockPurge(t, db, 100_000)
	insert := func(db *gorm.DB, n int) {
		require.NoError(t, db.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id)"+
			" SELECT 'other', 0, 0, 0 FROM digits a, digits b, digits c, digits d, digits e LIMIT ?", n).Error)
	}
	open := db.Begin()
	require.NoError(t, open.Error)
	defer open.Rollback()
	insert(open, 9_999)
	insert(db, 5_000)
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	n, err := messagerepo.New(db).AssignSeqs(ctx, 2000)
	require.NoError(t, err)
	assert.Equal(t, 5_000, n)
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
			for range 10 {
				createTopic(t, session, "t", 1, nil)
				time.Sleep(50 * time.Millisecond)
				require.NoError(t, dbmq.NewAdminClient(session).DeleteTopics(bg, []string{"t"}))
				time.Sleep(30 * time.Millisecond)
				assert.Zero(t, messagesIn(t, db, "t", 0))
				assert.Zero(t, countRows(t, db, "mq_message_batches"))
			}
			stop()
			senders.Wait()
		})
	}
}

// 写入方插入消息之后、登记批次之前尚未持有 Topic 的锁。删除 Topic 不得等待这些未提交的消息，也不得阻塞其他 Topic 的发送：
// 否则会与写入方反复死锁，写入频繁时一直删不完。
func TestAdmin_DeleteTopicIgnoresUncommitted(t *testing.T) {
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

			writer := session.Begin()
			require.NoError(t, writer.Error)
			defer writer.Rollback()
			require.NoError(t, writer.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, payload) VALUES ('t', 0, '', '{}', '1')").Error)

			ctx, cancel := context.WithTimeout(bg, 10*time.Second)
			defer cancel()
			require.NoError(t, dbmq.NewAdminClient(session).DeleteTopics(ctx, []string{"t"}))
			_, err := newProducer(t, session).Send(ctx, dbmq.ProducerMessage{Topic: "u", Value: []byte("1")})
			require.NoError(t, err)
			assert.Zero(t, messagesIn(t, db, "t", 0))
			assert.EqualValues(t, 1, countRows(t, db, "mq_message_batches"))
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
			assert.ElementsMatch(t, want, lo.Map(got, func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }))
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
				assert.ElementsMatch(t, want, lo.Map(got, func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }))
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
				require.NoError(t, progress.CommitOffset(bg, g, 1, types.PartitionInfo{Topic: "t"}, 5))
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
		require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: topic}, 5))
	}
	commits := 0
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		if strings.HasPrefix(sql, "DELETE") && strings.Contains(sql, "mq_consumer_group_progress") { // 事务尚未结束
			commits++
			ctx, cancel := context.WithTimeout(bg, 2*time.Second)
			defer cancel()
			assert.NoError(t, progress.CommitOffset(ctx, "g", 1, types.PartitionInfo{Topic: "other"}, 6))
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
		require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: topic}, 5))
	}
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		for _, topic := range []string{"new", "Recreated"} {
			createTopic(t, tx, topic, 2, nil)
			ctx, cancel := context.WithTimeout(bg, 2*time.Second)
			defer cancel()
			assert.NoError(t, progress.CommitOffset(ctx, "g", 1, types.PartitionInfo{Topic: "other"}, 6), "创建 "+topic)
			assert.NoError(t, progress.CommitOffset(ctx, "g2", 1, types.PartitionInfo{Topic: "other"}, 6), "创建 "+topic)
		}
		return nil
	}))
	assert.EqualValues(t, 5, committed(t, db, "g", "Recreated", 0))
}

// 到数据库的网络往返较长时，不得误判为 purge 滞后而一直使用往返次数多得多的编号方式。
func TestSequencer_NetworkLatencyIsNotPurgeLag(t *testing.T) {
	t.Parallel()
	const roundTrip = 40 * time.Millisecond
	db := newDB(t)
	repo := messagerepo.New(interfaces.Plain(openSlow(t, db, roundTrip/2, 100<<20)))
	fastest := time.Hour
	for range 10 {
		start := time.Now()
		_, err := repo.AssignSeqs(bg, 100)
		require.NoError(t, err)
		fastest = min(fastest, time.Since(start))
	}
	assert.Less(t, fastest, 3*roundTrip, "空闲时应只需一次往返")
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
	assert.Positive(t, sent.Load())
	assert.Zero(t, deadlocks.Load(), "发送返回了死锁错误")
}

// 备份等长事务期间删除 Topic 不得锁住其他 Topic 的行：刚删除的行尚未被 purge 时，优化器会倾向于全表扫描。
func TestAdmin_DeleteTopicDuringLongTransaction(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"mq_messages", "mq_message_batches"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "big", 1, nil)
			createTopic(t, db, "other", 1, nil)
			require.NoError(t, db.Exec("CREATE TABLE digits (i INT PRIMARY KEY)").Error)
			require.NoError(t, db.Exec("INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)").Error)
			const rows = 5000
			if table == "mq_messages" {
				values := make([]*message.Message, rows)
				for i := range values {
					values[i] = &message.Message{Topic: "big", Body: []byte("1")}
				}
				require.NoError(t, messagerepo.New(db).CreateBatch(bg, values))
			} else {
				for _, topic := range []string{"other", "big"} {
					require.NoError(t, db.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id)"+
						" SELECT ?, 0, 1, 0 FROM digits a, digits b, digits c, digits d LIMIT ?", topic, rows).Error)
				}
			}
			send(t, newProducer(t, db), "other", 20)
			require.NoError(t, db.Exec("ANALYZE TABLE mq_messages, mq_message_batches").Error)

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
			assert.EqualValues(t, 20, messagesIn(t, db, "other", 0))
			assert.Zero(t, messagesIn(t, db, "big", 0))
		})
	}
}

// 以其他分区数重建 Topic 后，元数据缓存未过期的生产者须立即按新的分区数选择分区，否则同一个 Key 会与其他生产者发往不同的分区。
func TestProducer_RecreatedTopicKeepsKeyOrder(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	old := newProducer(t, db)
	send(t, old, "t", 1)
	require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(bg, []string{"t"}))
	createTopic(t, db, "t", 8, nil)
	fresh := newProducer(t, db)
	for i := range 20 {
		var partitions []uint
		for _, p := range []*dbmq.Producer{old, fresh} {
			r, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: fmt.Sprint(i), Value: []byte("1")})
			require.NoError(t, err)
			partitions = append(partitions, r.Partition)
		}
		assert.Equal(t, partitions[0], partitions[1], "Key %d", i)
	}
}
