//go:build integration

package regression

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// blockPurge 开启一个持有快照并有未提交写入的长事务，期间转发 rows 条消息，使 idx_pending 累积无法 purge 的旧条目
func blockPurge(t *testing.T, db *gorm.DB, rows int) {
	t.Helper()
	require.NoError(t, db.Exec("CREATE TABLE long_tx (id INT PRIMARY KEY)").Error)
	long := db.Begin()
	require.NoError(t, long.Error)
	t.Cleanup(func() { long.Rollback() })
	countRows(t, long, "mq_topics")
	require.NoError(t, long.Exec("INSERT INTO long_tx VALUES (1)").Error) // 有写入的事务才会使查询扫过旧条目
	const perTx = 10_000                                                  // 分批提交：大事务写 binlog 时，整个 MySQL 的提交都会停顿数秒，干扰并行的其他用例
	for ; rows > 0; rows -= perTx {
		insertInbox(t, db, "filler", min(rows, perTx))
		require.NoError(t, db.Exec("UPDATE mq_inbox SET pending = NULL WHERE pending = 1").Error)
	}
}

// insertInbox 用一条语句写入 n 条待转发的消息
func insertInbox(t *testing.T, db *gorm.DB, topic string, n int) {
	t.Helper()
	require.NoError(t, db.Exec("INSERT INTO mq_inbox (topic, message_key, headers, payload, size_bytes) WITH RECURSIVE c(i) AS"+
		" (SELECT /*+ SET_VAR(cte_max_recursion_depth = 1000000) */ 1 UNION ALL SELECT i + 1 FROM c WHERE i < ?) SELECT ?, '', '{}', '1', 1 FROM c", n, topic).Error)
}

// 多个实例同时转发、各生产者的事务提交得有快有慢时，按 seq 读取的消费者不得越过任何消息，同一个生产者的消息不得乱序或重复。
func TestRelay_NeverSkipsNorReorders(t *testing.T) {
	t.Parallel()
	for name, prepare := range map[string]func(t *testing.T, db *gorm.DB){
		"平时":  func(*testing.T, *gorm.DB) {},
		"长事务": func(t *testing.T, db *gorm.DB) { blockPurge(t, db, 50_000) },
		"大量未提交": func(t *testing.T, db *gorm.DB) {
			open := db.Begin()
			require.NoError(t, open.Error)
			t.Cleanup(func() { open.Rollback() })
			insertInbox(t, open, "t", 5000)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			prepare(t, db)
			for range 3 {
				defer relayLoop(t, db, 20)()
			}
			const writers, perTx = 12, 4
			writerDB := openDB(t, dbName(t, db))
			defer closeDB(writerDB)
			var wg sync.WaitGroup
			sent := make([]int, writers)
			deadline := time.Now().Add(5 * time.Second)
			for w := range sent {
				wg.Go(func() {
					for time.Now().Before(deadline) {
						err := writerDB.Transaction(func(tx *gorm.DB) error {
							p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
							for i := 0; i < perTx && err == nil; i++ {
								_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: strconv.Itoa(w), Value: fmt.Appendf(nil, "%d", sent[w]+i)})
								time.Sleep(rand.N(3 * time.Millisecond))
							}
							return err
						})
						if !assert.NoError(t, err) {
							return
						}
						sent[w] += perTx
					}
				})
			}
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()

			next, received, last := make([]int, writers), 0, int64(0)
			read := func() int {
				ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, last, 200)
				require.NoError(t, err)
				for _, m := range ms {
					require.Greater(t, m.Seq, last)
					last = m.Seq
					w, err := strconv.Atoi(m.MessageKey)
					require.NoError(t, err)
					require.Equal(t, strconv.Itoa(next[w]), string(m.Body), "生产者 %d 的消息乱序或被越过", w)
					next[w]++
				}
				received += len(ms)
				return len(ms)
			}
			for running := true; running; {
				select {
				case <-done:
					running = false
				default:
					read()
				}
			}
			waitRelayed(t, db)
			for read() > 0 {
			}
			assert.Equal(t, sent, next)
			t.Logf("共 %d 条", received)
		})
	}
}

// 尚未提交的事务不得阻塞其他消息，不论它写入了多少；长事务期间，转发的耗时须有限。
func TestRelay_OpenTransactions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	blockPurge(t, db, 100_000)
	open := db.Begin()
	require.NoError(t, open.Error)
	defer open.Rollback()
	send(t, newProducer(t, open), "t", 20)
	want := send(t, newProducer(t, db), "t", 3)

	repo := inboxrepo.New(interfaces.Plain(db))
	n, partitions, err := repo.Relay(bg, 10)
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	assert.Len(t, partitions, 1)
	ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, ms, 3)
	assert.Equal(t, want[0], numberOf(ms[0].Body))

	fastest := time.Hour
	for range 5 {
		start := time.Now()
		n, _, err := repo.Relay(bg, 1000)
		require.NoError(t, err)
		require.Zero(t, n)
		fastest = min(fastest, time.Since(start))
	}
	t.Logf("空查 %v", fastest)
	assert.Less(t, fastest, 200*time.Millisecond)
}

// 另一个实例转发到一半时，本实例须等它结束：它提交了就不再转发这些消息，回滚了就由本实例转发，都不得乱序。
func TestRelay_OtherInstanceMidway(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("提交=%v", commit), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			p := newProducer(t, db)
			want := send(t, p, "t", 1)
			other := db.Begin()
			require.NoError(t, other.Error)
			defer other.Rollback()
			n, _, err := inboxrepo.New(other).Relay(bg, 10)
			require.NoError(t, err)
			require.Equal(t, 1, n)
			want = append(want, send(t, p, "t", 1)...)

			repo := inboxrepo.New(interfaces.Plain(db))
			type result struct {
				n   int
				err error
			}
			done := make(chan result, 1)
			go func() {
				n, _, err := repo.Relay(bg, 10)
				done <- result{n, err}
			}()
			require.Eventually(t, func() bool { return waiting(t, db, "mq_message_sequence") > 0 }, 5*time.Second, 5*time.Millisecond)
			if commit {
				require.NoError(t, other.Commit().Error)
				assert.Equal(t, result{0, nil}, <-done, "其中一条已由其他实例转发，须重新读取")
			} else {
				require.NoError(t, other.Rollback().Error)
				assert.Equal(t, result{2, nil}, <-done)
			}
			relayAll(t, db)
			ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, 0, 10)
			require.NoError(t, err)
			require.Len(t, ms, 2)
			assert.Equal(t, want, []int64{numberOf(ms[0].Body), numberOf(ms[1].Body)})
		})
	}
}

// 协调器反复在任意时刻异常退出时，消息不得丢失、重复转发或乱序。
func TestRelay_InstanceCrashes(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	stop := make(chan struct{})
	var crashing sync.WaitGroup
	for range 2 {
		crashing.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				conn := openDB(t, dbName(t, db))
				c := newCoordinator(conn)
				c.Start()
				time.Sleep(rand.N(300 * time.Millisecond))
				closeDB(conn) // 断开连接而没有正常停止
				c.Stop()
			}
		})
	}
	p := newProducer(t, db)
	var want []int64
	for start := time.Now(); time.Since(start) < 8*time.Second; {
		want = append(want, sendBatch(t, p, "t", 1+rand.IntN(30))...)
	}
	close(stop)
	crashing.Wait()
	startCoordinator(t, db)
	waitRelayed(t, db)
	var got []int64
	require.NoError(t, db.Raw("SELECT payload->>'$.n' FROM (SELECT id, CONVERT(payload USING utf8mb4) AS payload FROM mq_messages) m ORDER BY id").Scan(&got).Error)
	assert.Equal(t, want, got)
	var batched int64
	require.NoError(t, db.Raw("SELECT SUM(last_id - first_id + 1) FROM mq_message_batches").Scan(&batched).Error)
	assert.EqualValues(t, len(want), batched)
}

// 转发途中主机断电，数据库收不到断开信号：它占用的锁须很快释放，其他实例才能继续转发，否则整个队列停止消费。
func TestRelay_HostLost(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	want := send(t, newProducer(t, db), "t", 3)
	lost, frozen := openFaulty(t, db, "INTO mq_messages", true)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	go func() { _, _, _ = inboxrepo.New(interfaces.Plain(lost)).Relay(ctx, 100) }()
	select {
	case <-frozen:
	case <-time.After(10 * time.Second):
		t.Fatal("未执行到转发语句")
	}
	want = append(want, send(t, newProducer(t, db), "t", 3)...) // 期间仍可发送
	startCoordinator(t, db)
	waitRelayed(t, db)
	ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, ms, 6)
	for i, m := range ms {
		assert.Equal(t, want[i], numberOf(m.Body))
	}
}

// 非 Leader 实例降低空闲检查频率，但 Leader 不可用时仍须及时转发。
func TestRelay_Standby(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	require.NoError(t, db.Exec("INSERT INTO mq_coordinator_leader_lock (lock_name, leader_ip, expire_time) VALUES ('dbmq:coordinator', 'other', DATE_ADD(NOW(3), INTERVAL 1 HOUR))").Error)
	coord := newCoordinator(db)
	coord.Start()
	defer coord.Stop()
	p := newProducer(t, db)
	for range 3 {
		send(t, p, "t", 1)
		require.Eventually(t, func() bool { return pendingIn(t, db) == 0 }, 3*time.Second, 20*time.Millisecond)
	}
	assert.False(t, coord.IsLeader())
}

// 协调器定时删除已转发的消息，否则收件箱会一直增长；未提交的发送不得阻塞删除。sql_safe_updates 开启时同样如此。
func TestRelay_DeletesRelayed(t *testing.T) {
	t.Parallel()
	for _, safe := range []string{"0", "1"} {
		t.Run("sql_safe_updates="+safe, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 3, nil)
			open := db.Begin()
			require.NoError(t, open.Error)
			defer open.Rollback()
			send(t, newProducer(t, open), "t", 1)
			sendBatch(t, newProducer(t, db), "t", 2500)

			session := openDB(t, dbName(t, db), "sql_safe_updates", safe)
			startCoordinator(t, session)
			t.Cleanup(func() { closeDB(session) })
			require.Eventually(t, func() bool { return countRows(t, db, "mq_inbox") == 0 }, 20*time.Second, 50*time.Millisecond)
			assert.EqualValues(t, 2500, countRows(t, db, "mq_messages"))
			require.NoError(t, open.Commit().Error)
			require.Eventually(t, func() bool { return countRows(t, db, "mq_messages") == 2501 && countRows(t, db, "mq_inbox") == 0 }, 20*time.Second, 50*time.Millisecond)
		})
	}
}

// Topic 不存在时须报错且全部不写入，不论 sql_mode、条数，也不论是否在使用方的事务中。
func TestSend_UnknownTopic(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 1, nil)
	var unknown *dbmq.ErrUnknownTopicOrPartition
	for _, mode := range []string{"''", "'STRICT_TRANS_TABLES'"} {
		db := openDB(t, dbName(t, base), "sql_mode", mode)
		defer closeDB(db)
		for _, valid := range []int{0, 1, 250} {
			ms := append(numbered("t", valid), numbered("missing", 2)...)
			_, err := newProducer(t, db).SendBatch(bg, ms...)
			require.ErrorAs(t, err, &unknown)
			assert.Equal(t, "missing", unknown.Topic)
			require.NoError(t, db.Transaction(func(tx *gorm.DB) error { // 使用方忽略错误并提交
				_, err := newProducer(t, tx).SendBatch(bg, ms...)
				require.ErrorAs(t, err, &unknown)
				return nil
			}))
			assert.Zero(t, countRows(t, base, "mq_inbox"), "sql_mode=%s，%d 条", mode, valid)
		}
	}
}

// 在使用方的事务中发送很多消息时 ctx 到期，已执行的写入须撤销：使用方仍可能提交该事务。
func TestSend_ContextExpiredInUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var expire func()
	db.Logger = &sqlHook{Interface: db.Logger, fn: func(sql string, _ time.Duration) {
		if expire != nil && strings.Contains(sql, "INTO mq_inbox") {
			expire()
			expire = nil
		}
	}}
	var want []int64
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		p := newProducer(t, tx)
		want = send(t, p, "t", 1)
		ctx, cancel := context.WithCancel(bg)
		expire = cancel // 多条 INSERT 中的第一条之后到期
		_, err := p.SendBatch(ctx, numbered("t", 250)...)
		require.Nil(t, expire, "未在写入后到期")
		require.ErrorIs(t, err, context.Canceled)
		want = append(want, send(t, p, "t", 1)...)
		return nil
	}))
	relayAll(t, db)
	ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, 0, 1000)
	require.NoError(t, err)
	require.Len(t, ms, 2)
	assert.Equal(t, want, []int64{numberOf(ms[0].Body), numberOf(ms[1].Body)})
}

// 使用方的会话设置不同（自增步长、关闭嵌套事务）时，一次发送很多消息也须全部转发，且保持顺序。
func TestSend_UserSessionSettings(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	stepped := openDB(t, dbName(t, db), "auto_increment_increment", "7", "auto_increment_offset", "3")
	defer closeDB(stepped)
	stepped.Config.DisableNestedTransaction = true
	want := sendBatch(t, newProducer(t, stepped), "t", 250)
	require.NoError(t, stepped.Transaction(func(tx *gorm.DB) error {
		want = append(want, sendBatch(t, newProducer(t, tx), "t", 250)...)
		return nil
	}))
	relayAll(t, stepped)
	ms, err := fetchFrom(bg, messagerepo.New(db), "t", 0, 0, 1000)
	require.NoError(t, err)
	var got []int64
	for _, m := range ms {
		got = append(got, numberOf(m.Body))
	}
	assert.Equal(t, want, got)
}

// 会话时区处于夏令时回拨后的重复一小时内，seq 仍不得小于当前的 Unix 微秒数，否则主库切换后可能小于消费者的位置。
func TestRelay_DaylightSaving(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	const repeated = 1793514600 // 2026-11-01 06:30 UTC，美东第二个 01:30
	var zone *string
	require.NoError(t, db.Raw("SELECT CONVERT_TZ('2026-11-01 06:30:00', 'UTC', 'America/New_York')").Scan(&zone).Error)
	if zone == nil {
		t.Skip("MySQL 未导入时区表")
	}
	session := openDB(t, dbName(t, db), "time_zone", "'America/New_York'", "timestamp", "1793514600.5")
	defer closeDB(session)
	send(t, newProducer(t, session), "t", 1)
	relayAll(t, session)
	seqs := seqsOf(t, db, "t", 0)
	require.Len(t, seqs, 1)
	assert.GreaterOrEqual(t, seqs[0], int64(repeated)*1e6)
}
