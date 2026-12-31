//go:build integration

package regression

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// primary 模拟可以切换的主库：经 db 执行的 SQL 中，@@server_uuid 为当前实例的标识。
// 切换时丢失的事务由用例直接改动数据来模拟
type primary struct {
	db *gorm.DB
	id *atomic.Int64
}

func newPrimary(t *testing.T, db *gorm.DB) primary {
	t.Helper()
	pool, err := db.DB()
	require.NoError(t, err)
	p := primary{id: new(atomic.Int64)}
	p.db, err = gorm.Open(mysql.New(mysql.Config{Conn: primaryPool{pool, p.id}, SkipInitializeWithVersion: true}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return p
}

func (p primary) failover() { p.id.Add(1) }

type primaryPool struct {
	gorm.ConnPool
	id *atomic.Int64
}

func (p primaryPool) rewrite(query string) string {
	return strings.ReplaceAll(query, "@@server_uuid", fmt.Sprintf("'server-%d'", p.id.Load()))
}

func (p primaryPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return p.ConnPool.ExecContext(ctx, p.rewrite(query), args...)
}

func (p primaryPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return p.ConnPool.QueryContext(ctx, p.rewrite(query), args...)
}

func (p primaryPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return p.ConnPool.QueryRowContext(ctx, p.rewrite(query), args...)
}

func (p primaryPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.ConnPool.(*sql.DB).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &primaryTx{primaryPool{tx, p.id}, tx}, nil
}

type primaryTx struct {
	primaryPool
	tx *sql.Tx
}

func (t *primaryTx) Commit() error   { return t.tx.Commit() }
func (t *primaryTx) Rollback() error { return t.tx.Rollback() }

// ledger 记录每条消息的处理次数，与队列在同一个库
type ledger struct {
	t  *testing.T
	db *gorm.DB
}

func newLedger(t *testing.T, db *gorm.DB) ledger {
	t.Helper()
	require.NoError(t, db.Exec("CREATE TABLE biz (id BIGINT PRIMARY KEY, times INT NOT NULL)").Error)
	return ledger{t, db}
}

func (l ledger) record(db *gorm.DB, ms ...dbmq.ConsumerMessage) error {
	for _, m := range ms {
		if err := db.Exec("INSERT INTO biz VALUES (?, 1) ON DUPLICATE KEY UPDATE times = times + 1", m.ID).Error; err != nil {
			return err
		}
	}
	return nil
}

// waitAll 反复调用 work，直到 want 条消息都有处理结果
func (l ledger) waitAll(want int64, work func()) {
	l.t.Helper()
	var n int64
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); {
		work()
		require.NoError(l.t, l.db.Raw("SELECT COUNT(*) FROM biz").Scan(&n).Error)
		if n >= want {
			return
		}
	}
	assert.Equal(l.t, want, n, "有消息没有处理结果")
}

// 异步复制的故障切换丢失了处理结果，而进度本就尚未写入，因此没有回退：同样须重新投递，不能让此前投递或确认的位置越过它们。
func TestFailover_ResultsLostBeforeCommit(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"自动提交", "手动提交", "确认后提交"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			biz, p := newLedger(t, db), newPrimary(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: p.db, GroupID: "g", EnableAutoCommit: mode == "自动提交", AutoCommitInterval: time.Minute}, "t")
			waitReady(t, c)
			producer := newProducer(t, db)
			send(t, producer, "t", 5)
			ms := pollBatch(t, c, 5)
			start := committed(t, db, "g", "t", 0)
			switch mode {
			case "自动提交", "确认后提交":
				require.NoError(t, biz.record(db, ms...))
				c.Acknowledge(ms...)
			case "手动提交":
				require.NoError(t, biz.record(db, ms...))
			}

			require.NoError(t, db.Exec("DELETE FROM biz").Error)
			require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", start).Error)
			p.failover()

			switch mode {
			case "手动提交": // 通常返回错误；恰有心跳先发现时，忽略并返回 nil
				_ = c.CommitMessages(bg, ms...)
			case "确认后提交":
				_ = c.CommitSync(bg)
			}
			require.Equal(t, start, committed(t, db, "g", "t", 0))
			send(t, producer, "t", 1)
			biz.waitAll(6, func() {
				ms, _ := c.Poll(bg, 200*time.Millisecond)
				switch mode {
				case "自动提交":
					require.NoError(t, biz.record(db, ms...))
					c.Acknowledge(ms...)
				default:
					require.NoError(t, biz.record(db, ms...))
					_ = c.CommitMessages(bg, ms...)
				}
			})
		})
	}
}

// 消费组刚登记进度就发生切换，整行进度丢失：从登记时的位置重新投递。
func TestFailover_ProgressRowLost(t *testing.T) {
	t.Parallel()
	for _, latest := range []bool{false, true} {
		for _, commit := range []bool{false, true} { // 由提交发现，或由心跳发现
			t.Run(fmt.Sprintf("latest=%v/提交=%v", latest, commit), func(t *testing.T) {
				t.Parallel()
				db := newDB(t)
				createTopic(t, db, "t", 1, nil)
				biz, p := newLedger(t, db), newPrimary(t, db)
				startCoordinator(t, db)
				producer := newProducer(t, db)
				cfg := dbmq.ConsumerConfig{DB: p.db, GroupID: "g", ConsumeStrategy: dbmq.ConsumeFromEarliest}
				if latest {
					send(t, producer, "t", 3)
					require.Eventually(t, func() bool { return len(seqsOf(t, db, "t", 0)) == 3 }, 10*time.Second, 20*time.Millisecond)
					cfg.ConsumeStrategy = dbmq.ConsumeFromLatest
				}
				c := startConsumer(t, cfg, "t")
				waitReady(t, c)
				send(t, producer, "t", 4)
				ms := pollBatch(t, c, 4)
				require.NoError(t, biz.record(db, ms[:2]...))
				require.NoError(t, c.CommitMessages(bg, ms[:2]...))

				require.NoError(t, db.Exec("DELETE FROM biz").Error)
				require.NoError(t, db.Exec("DELETE FROM mq_consumer_group_progress").Error)
				p.failover()
				if commit {
					// 若心跳先发现，则此前投递的消息的提交被忽略并返回 nil
					_ = c.CommitMessages(bg, ms[2:]...)
				}
				biz.waitAll(4, func() {
					ms, _ := c.Poll(bg, 200*time.Millisecond)
					require.NoError(t, biz.record(db, ms...))
					_ = c.CommitMessages(bg, ms...)
				})
				var n int64
				require.NoError(t, db.Raw("SELECT COUNT(*) FROM biz").Scan(&n).Error)
				assert.EqualValues(t, 4, n, "latest 策略不得投递登记之前的消息")
			})
		}
	}
}

// 消费组刚分到分区就发生切换，分配与登记都丢失：重新分到后，latest 策略也不能跳过切换后发送的消息。
func TestFailover_AssignmentLost(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p := newPrimary(t, db)
	startCoordinator(t, p.db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: p.db, GroupID: "g", ConsumeStrategy: dbmq.ConsumeFromLatest}, "t")
	waitReady(t, c)

	for _, table := range []string{"mq_consumer_group_progress", "mq_consumer_heartbeats", "mq_consumer_group_generations"} {
		require.NoError(t, db.Exec("DELETE FROM "+table).Error)
	}
	p.failover()
	sent := send(t, newProducer(t, db), "t", 5)
	waitRelayed(t, db)
	require.Eventually(t, func() bool { // 不调用 Poll，由心跳发现
		var n int64
		require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_consumer_group_progress").Scan(&n).Error)
		return n == 1
	}, readyTimeout, pollWait, "应重新分到分区并登记")
	assert.ElementsMatch(t, sent, numbersOf(pollBatch(t, c, 5)))
}

// 已提交的进度与处理结果随故障切换丢失，此时已有新消息：切换后的首次 Poll 就须从数据库中的进度开始投递，
// 不能先按内存中的位置投递新消息，使它们先于丢失了处理结果的旧消息处理
func TestFailover_FirstPoll(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("自动提交=%v", auto), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			p := newPrimary(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: p.db, GroupID: "g", EnableAutoCommit: auto, AutoCommitInterval: time.Minute}, "t")
			waitReady(t, c)
			producer := newProducer(t, db)
			finish := func(ms []dbmq.ConsumerMessage) {
				c.Acknowledge(ms...)
				require.NoError(t, c.CommitSync(bg))
			}
			for range 5 { // 可能恰由心跳先发现，因此重复几次
				send(t, producer, "t", 5)
				ms := pollBatch(t, c, 5)
				finish(ms)
				send(t, producer, "t", 1)
				waitRelayed(t, db)
				require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", ms[1].Seq).Error)
				p.failover()
				again, err := c.Poll(bg, pollWait)
				require.NoError(t, err)
				require.NotEmpty(t, again)
				require.Equal(t, ms[2].ID, again[0].ID, "先投递了丢失的消息之后的")
				require.Len(t, again, 4)
				finish(again)
			}
		})
	}
}

// 一次重新均衡随故障切换丢失，而消费者已用它的代际在新主库上写入过进度。上一次重新均衡恰由现在的 Leader 执行时，它看不出变化，
// 仍须重新均衡，使代际大于进度行中的：否则此后的提交都会被当作旧代际忽略，消费永久停住
func TestFailover_GenerationLost(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("自动提交=%v", auto), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			p := newPrimary(t, db)
			startCoordinator(t, p.db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: p.db, GroupID: "g", EnableAutoCommit: auto, AutoCommitInterval: 100 * time.Millisecond}, "t")
			waitReady(t, c)
			time.Sleep(1500 * time.Millisecond) // 使丢失的代际不大于当前时间
			require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress p JOIN mq_consumer_group_generations g USING (group_id) SET p.generation_id = g.generation_id + 1").Error)
			p.failover()
			send(t, newProducer(t, db), "t", 5)
			require.Eventually(t, func() bool {
				ms, _ := c.Poll(bg, 100*time.Millisecond)
				if c.Acknowledge(ms...); !auto {
					_ = c.CommitSync(bg)
				}
				seqs := seqsOf(t, db, "t", 0)
				return len(seqs) == 5 && committed(t, db, "g", "t", 0) == slices.Max(seqs)
			}, 10*time.Second, 20*time.Millisecond, "提交一直被忽略")

			// 只在切换后重新均衡一次
			generation := func() (id uint) {
				require.NoError(t, db.Raw("SELECT generation_id FROM mq_consumer_group_generations").Scan(&id).Error)
				return id
			}
			before := generation()
			time.Sleep(2 * time.Second)
			assert.Equal(t, before, generation())
		})
	}
}

// 在旧主库上读到待转发的消息之后切换，它们没有复制，新主库上同一 ID 是其他 Topic 的消息：不得按旧主库上读到的转发
func TestFailover_RelayChecksServer(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "old", 1, nil)
	createTopic(t, db, "new", 1, nil)
	p := newPrimary(t, db)
	send(t, newProducer(t, db), "old", 2)
	switched := false
	require.NoError(t, p.db.Callback().Row().After("gorm:row").Register("switch", func(tx *gorm.DB) {
		if !switched && strings.Contains(tx.Statement.SQL.String(), "FROM mq_inbox") { // 已读到待转发的消息
			switched = true
			require.NoError(t, db.Exec("UPDATE mq_inbox SET topic = 'new'").Error)
			p.failover()
		}
	}))
	repo := inboxrepo.New(p.db)
	for _, want := range []int{0, 2} { // 第一次因切换而放弃，须重新读取
		n, _, err := repo.Relay(bg, 100)
		require.NoError(t, err)
		require.Equal(t, want, n)
		require.True(t, switched)
	}
	assert.Zero(t, messagesIn(t, db, "old", 0))
	assert.EqualValues(t, 2, messagesIn(t, db, "new", 0))
}

// 拉取消息的每条语句都须核对实例：读取位置之后才切换的，新实例上同一 ID 可能是其他消息，也可能还没有
func TestFetch_ServerChanged(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	createTopic(t, db, "empty", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	relayAll(t, db)
	p := newPrimary(t, db)
	repo := messagerepo.New(p.db)
	requests := []message.FetchRequest{{Topic: "empty", Limit: 10}, {Topic: "t", Limit: 10}}

	ms, _, err := repo.FetchBatch(bg, "server-0", requests)
	require.NoError(t, err)
	require.Len(t, ms, 5)
	for _, m := range ms {
		assert.Equal(t, "t", m.Topic)
		assert.NotEmpty(t, m.Body)
	}
	ms, _, err = repo.FetchBatch(bg, "server-0", requests[:1])
	require.NoError(t, err)
	assert.Empty(t, ms)

	statements := 0
	require.NoError(t, p.db.Callback().Row().Before("gorm:row").Register("switch", func(*gorm.DB) {
		if statements++; statements == 2 {
			p.failover()
		}
	}))
	_, _, err = repo.FetchBatch(bg, "server-0", requests)
	assert.ErrorIs(t, err, message.ErrServerChanged)
	assert.Equal(t, 2, statements)
	_, _, err = repo.FetchBatch(bg, "server-0", requests)
	assert.ErrorIs(t, err, message.ErrServerChanged)
	_, _, err = repo.FetchBatch(bg, "server-0", requests[:1])
	assert.ErrorIs(t, err, message.ErrServerChanged)
	ms, _, err = repo.FetchBatch(bg, "server-1", requests)
	require.NoError(t, err)
	assert.Len(t, ms, 5)
}

// 故障切换丢失了处理结果与进度时，这些消息须重新投递，正在进行的清理不得按旧主库上的低水位线删除它们。
func TestFailover_CleanupKeepsLostResults(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, &dbmq.TopicConfig{RetentionMs: lo.ToPtr[int64](1)})
	const total = 40000
	_, err := newProducer(t, db).SendBatch(bg, lo.Times(total, func(int) dbmq.ProducerMessage {
		return dbmq.ProducerMessage{Topic: "t", Value: []byte(`{}`)}
	})...)
	require.NoError(t, err)
	relayAll(t, db)
	time.Sleep(10 * time.Millisecond)
	server := newPrimary(t, db)
	require.NoError(t, heartbeatrepo.New(db).Register(bg, "g", "c", []string{"t"}))
	partition := types.PartitionInfo{Topic: "t"}
	seqs, err := messagerepo.New(db).GetLatestSeqs(bg, []types.PartitionInfo{partition})
	require.NoError(t, err)
	latest := seqs[partition]
	require.NoError(t, registerAt(bg, consumerprogressrepo.New(db), "g", 1, partition, latest, -1))
	count := func() (n int64) {
		require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_messages").Scan(&n).Error)
		return n
	}

	done := make(chan error, 1)
	go func() { done <- newCoordinatorTimeout(server.db, time.Second).CleanupExpiredMessages(bg) }()
	require.Eventually(t, func() bool { return count() < total }, 10*time.Second, time.Millisecond)
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = -1").Error)
	server.failover()
	time.Sleep(200 * time.Millisecond) // 进行中的一批仍可能删除
	remaining := count()
	require.NotZero(t, remaining)
	require.NoError(t, <-done)
	require.Equal(t, remaining, count())

	// 重新处理之后照常清理
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", latest).Error)
	require.NoError(t, newCoordinatorTimeout(server.db, time.Second).CleanupExpiredMessages(bg))
	require.Zero(t, count())
}

// 连接仍连着旧主库时，在其上查到的批次与心跳不能用于清理新主库。
func TestFailover_CleanupChecksServer(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 3)
	relayAll(t, db)
	require.NoError(t, heartbeatrepo.New(db).Register(bg, "g", "c", []string{"t"}))
	time.Sleep(10 * time.Millisecond)
	server := newPrimary(t, db)
	messages, heartbeats := messagerepo.New(server.db), heartbeatrepo.New(server.db)
	expire := func(serverID string) (int64, error) {
		n, _, err := messages.DeleteExpired(bg, serverID, "t", 0, 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
		return n, err
	}
	_, err := expire("server-1")
	require.ErrorIs(t, err, message.ErrServerChanged)
	n, err := heartbeats.DeleteExpired(bg, "server-1", time.Millisecond, 10)
	require.NoError(t, err)
	require.Zero(t, n)
	server.failover()
	n, err = expire("server-1")
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	n, err = heartbeats.DeleteExpired(bg, "server-1", time.Millisecond, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}
