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

// inTx 在同一个事务中处理并提交进度
func (l ledger) inTx(db *gorm.DB, c *dbmq.Consumer, ms ...dbmq.ConsumerMessage) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := l.record(tx, ms...); err != nil {
			return err
		}
		return c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...)
	})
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
	for _, mode := range []string{"自动提交", "手动提交", "确认后提交", "业务事务"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			biz, p := newLedger(t, db), newPrimary(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{p.db}, GroupID: "g", EnableAutoCommit: mode == "自动提交", AutoCommitInterval: time.Minute}, "t")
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
			case "业务事务": // 尚未经 Poll 确认该事务是否提交
				require.NoError(t, biz.inTx(p.db, c, ms[:3]...))
			}

			require.NoError(t, db.Exec("DELETE FROM biz").Error)
			require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", start).Error)
			p.failover()

			switch mode {
			case "手动提交": // 通常返回错误；恰有心跳先发现时，忽略并返回 nil
				_ = c.CommitMessages(bg, ms...)
			case "确认后提交":
				_ = c.CommitSync(bg)
			case "业务事务":
				require.Error(t, biz.inTx(p.db, c, ms[3:]...))
			}
			require.Equal(t, start, committed(t, db, "g", "t", 0))
			send(t, producer, "t", 1)
			biz.waitAll(6, func() {
				ms, _ := c.Poll(bg, 200*time.Millisecond)
				switch mode {
				case "业务事务":
					_ = biz.inTx(p.db, c, ms...)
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

// 在业务事务中提交时，进度没有写入就必须报错，否则业务随事务提交，而消息还会投递，业务重复执行。
func TestFailover_CommitInTxRejected(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	biz, p := newLedger(t, db), newPrimary(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{p.db}, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 10)
	ms := pollBatch(t, c, 10)
	split := func(ms []dbmq.ConsumerMessage) (parts [2][]dbmq.ConsumerMessage) {
		for _, m := range ms {
			parts[m.Partition] = append(parts[m.Partition], m)
		}
		require.NotEmpty(t, parts[0])
		require.NotEmpty(t, parts[1])
		return parts
	}
	before := split(ms)
	p.failover()
	// 第一次由提交发现，之后已重新投递，旧的一批不得再提交
	for range 3 {
		require.Error(t, biz.inTx(p.db, c, before[0]...))
		require.Error(t, biz.inTx(p.db, c, before[1]...))
	}
	again := split(pollBatch(t, c, 10))
	require.Error(t, biz.inTx(p.db, c, append(before[0][:1:1], again[1]...)...), "混有旧的消息")
	require.NoError(t, biz.inTx(p.db, c, again[0]...))
	require.Error(t, biz.inTx(p.db, c, again[1]...), "已随上一批作废，将重新投递")
	require.NoError(t, biz.inTx(p.db, c, pollBatch(t, c, len(again[1]))...))
	biz.waitAll(10, func() {})
	var times int64
	require.NoError(t, db.Raw("SELECT SUM(times) FROM biz").Scan(&times).Error)
	assert.EqualValues(t, 10, times, "业务重复执行")
	assert.Empty(t, poll(t, c))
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

// 分区已在重新均衡中移走时，在业务事务中提交必须报错：消息会由新的持有者处理，业务不得随事务提交。
func TestCommit_InUserTransactionRevoked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	cfg := dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}
	c1 := startConsumer(t, cfg, "t")
	waitReady(t, c1)
	send(t, newProducer(t, db), "t", 10)
	ms := pollBatch(t, c1, 10)

	// 新的持有者已提交，而本实例尚未得知重新均衡
	start := committed(t, db, "g", "t", 0)
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET generation_id = generation_id + 1, last_consumed_seq = ?, last_delivery = 1", ms[0].Seq).Error)
	require.Error(t, biz.inTx(db, c1, ms...))
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET generation_id = generation_id - 1, last_consumed_seq = ?, last_delivery = 0", start).Error)
	ms = pollBatch(t, c1, 10)

	c2 := startConsumer(t, cfg, "t")
	waitReady(t, c2)
	waitOwned(t, c1, 1)
	kept := partitionsOf(poll(t, c1))
	for _, m := range ms {
		err := biz.inTx(db, c1, m)
		if !kept[m.Partition] {
			require.Error(t, err)
			require.NoError(t, c1.CommitMessage(bg, m), "不在事务中时忽略")
		} else {
			require.NoError(t, err)
		}
	}
	biz.waitAll(10, func() {
		for _, c := range []*dbmq.Consumer{c1, c2} {
			if ms, _ := c.Poll(bg, pollWait); len(ms) > 0 {
				require.NoError(t, biz.inTx(db, c, ms...))
			}
		}
	})
	var times int64
	require.NoError(t, db.Raw("SELECT SUM(times) FROM biz").Scan(&times).Error)
	assert.EqualValues(t, 10, times, "业务重复执行")
}

// 业务事务已提交，随后切换主库，没有丢失事务：Poll 发现后须先重新读取进度，不得按原来的位置再投递一次已处理的消息
func TestFailover_CommittedNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	biz, p := newLedger(t, db), newPrimary(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{p.db}, GroupID: "g"}, "t")
	waitReady(t, c)
	producer := newProducer(t, db)
	for range 5 { // 可能恰由心跳先发现，因此重复几次
		send(t, producer, "t", 5)
		ms := pollBatch(t, c, 5)
		require.NoError(t, biz.inTx(p.db, c, ms...))
		p.failover()
		for range 2 {
			again, err := c.Poll(bg, 0)
			require.NoError(t, err)
			require.Empty(t, again)
		}
	}
	(&handover{t: t, db: db, biz: biz}).finish(25, c)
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
				require.Eventually(t, func() bool {
					var pending int64
					return db.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE last_seq IS NULL").Scan(&pending).Error == nil && pending == 0
				}, readyTimeout, 5*time.Millisecond)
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

// purge 滞后时的编号分两个事务：在旧主库上查出候选之后切换的，不得按它为新主库上的批次编号。
// 旧主库已为较早的批次编号而随切换丢失时，候选中只有较晚的，它先编号会使同一分区的消息乱序
func TestFailover_LaggingSequencer(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p, producer := newPrimary(t, db), newProducer(t, db)
	send(t, producer, "t", 1)
	send(t, producer, "t", 1)
	require.NoError(t, db.Exec("UPDATE mq_message_batches SET last_seq = 1 ORDER BY id LIMIT 1").Error) // 旧主库上已编号
	switched := false
	require.NoError(t, p.db.Callback().Row().After("gorm:row").Register("switch", func(tx *gorm.DB) {
		if !switched && strings.Contains(tx.Statement.SQL.String(), "ORDER BY `id` DESC") { // 已查出候选
			switched = true
			require.NoError(t, db.Exec("UPDATE mq_message_batches SET last_seq = NULL").Error)
			p.failover()
		}
	}))
	repo := messagerepo.New(p.db) // 首次按 purge 滞后处理
	for range 2 {
		_, err := repo.AssignSeqs(bg, 100)
		require.NoError(t, err)
	}
	require.True(t, switched)
	var ids []int64
	require.NoError(t, db.Raw("SELECT id FROM mq_message_batches WHERE last_seq IS NOT NULL ORDER BY last_seq").Scan(&ids).Error)
	require.Len(t, ids, 2)
	assert.IsIncreasing(t, ids)
}

// 拉取消息的每条语句都须核对实例：读取位置之后才切换的，新实例上同一 ID 可能是其他消息，也可能还没有
func TestFetch_ServerChanged(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	createTopic(t, db, "empty", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	assignAll(t, db)
	p := newPrimary(t, db)
	repo := messagerepo.New(p.db)
	requests := []message.FetchRequest{{Topic: "empty", Limit: 10}, {Topic: "t", Limit: 10}}
	assigned := []types.PartitionInfo{{Topic: "empty"}, {Topic: "t"}}

	ms, _, err := repo.FetchBatch(bg, "server-0", assigned, requests)
	require.NoError(t, err)
	require.Len(t, ms, 5)
	for _, m := range ms {
		assert.Equal(t, "t", m.Topic)
		assert.NotEmpty(t, m.Body)
	}
	ms, _, err = repo.FetchBatch(bg, "server-0", assigned, requests[:1])
	require.NoError(t, err)
	assert.Empty(t, ms)

	statements := 0
	require.NoError(t, p.db.Callback().Row().Before("gorm:row").Register("switch", func(*gorm.DB) {
		if statements++; statements == 2 {
			p.failover()
		}
	}))
	_, _, err = repo.FetchBatch(bg, "server-0", assigned, requests)
	assert.ErrorIs(t, err, message.ErrServerChanged)
	assert.Equal(t, 2, statements)
	_, _, err = repo.FetchBatch(bg, "server-0", assigned, requests)
	assert.ErrorIs(t, err, message.ErrServerChanged)
	_, _, err = repo.FetchBatch(bg, "server-0", assigned, requests[:1])
	assert.ErrorIs(t, err, message.ErrServerChanged)
	ms, _, err = repo.FetchBatch(bg, "server-1", assigned, requests)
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
	assignAll(t, db)
	time.Sleep(10 * time.Millisecond)
	server := newPrimary(t, db)
	require.NoError(t, heartbeatrepo.New(db).Register(bg, "g", "c", []string{"t"}))
	partition := types.PartitionInfo{Topic: "t"}
	latest, err := messagerepo.New(db).GetLatestSeq(bg, "t", 0)
	require.NoError(t, err)
	require.NoError(t, consumerprogressrepo.New(db).CommitWithSubscriptionRegistration(bg, "g", 1, partition, latest, -1))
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
	assignAll(t, db)
	require.NoError(t, heartbeatrepo.New(db).Register(bg, "g", "c", []string{"t"}))
	time.Sleep(10 * time.Millisecond)
	server := newPrimary(t, db)
	messages, heartbeats := messagerepo.New(server.db), heartbeatrepo.New(server.db)
	expire := func(serverID string) (int64, error) {
		return messages.DeleteExpired(bg, serverID, "t", 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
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
