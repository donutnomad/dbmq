//go:build integration

package regression

import (
	"context"
	"database/sql"
	"net"
	"os"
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
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// lossySettings 是会漏读而数据库不报错的会话设置，见 interfaces.BadSession
var lossySettings = [][]string{
	{"transaction_isolation", "'READ-UNCOMMITTED'"},
	{"sql_select_limit", "1"},
	{"sql_select_limit", "1000"},
	{"sql_select_limit", "0"}, // 不能写在 DSN 中：gorm.Open 查询版本时没有结果，会失败
}

// 每条新连接都有这样的设置（全局变量或 DSN）时，须明确报错。
func TestSession_LossyRejected(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings[:3] {
		t.Run(strings.Join(setting, "="), func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 2, nil)
			db := openDB(t, dbName(t, base), setting...)
			defer closeDB(db)
			repo, server := messagerepo.New(interfaces.Plain(db)), serverUUID(t, db)
			requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}

			send(t, newProducer(t, base), "t", 1)
			_, err := repo.AssignSeqs(bg, 10)
			require.ErrorIs(t, err, interfaces.ErrBadSession)
			assignAll(t, base)
			_, _, err = repo.FetchBatch(bg, server, partitionsIn(requests), requests)
			require.ErrorIs(t, err, interfaces.ErrBadSession)
			_, err = repo.Fetch(bg, "t", 0, 0, 10)
			require.ErrorIs(t, err, interfaces.ErrBadSession)
			_, _, err = consumerprogressrepo.New(interfaces.Plain(db)).GetCommittedOffsets(bg, "g", partitionsIn(requests))
			require.ErrorIs(t, err, interfaces.ErrBadSession)
		})
	}
}

// 核对会话的条件不得误拒正常的连接。
func TestSession_Accepted(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 2, nil)
	send(t, newProducer(t, base), "t", 1)
	assignAll(t, base)
	server := serverUUID(t, base)
	requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}
	for _, params := range [][]string{
		{"interpolateParams", "true"},
		{"charset", "utf8mb4", "collation", "utf8mb4_bin"},
		{"charset", "latin1"},
		{"clientFoundRows", "true"},
		{"sql_select_limit", "18446744073709551615"},
		{"sql_mode", "'ANSI,TRADITIONAL,NO_BACKSLASH_ESCAPES,NO_UNSIGNED_SUBTRACTION'"},
		{"sql_mode", "''", "interpolateParams", "true"},
		{"transaction_isolation", "'SERIALIZABLE'"},
		{"transaction_isolation", "'READ-COMMITTED'"},
	} {
		db := openDB(t, dbName(t, base), params...)
		defer closeDB(db)
		repo := messagerepo.New(interfaces.Plain(db))
		send(t, newProducer(t, base), "t", 1)
		n, err := repo.AssignSeqs(bg, 10)
		require.NoError(t, err, params)
		require.Equal(t, 1, n)
		for range 2 {
			_, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
			require.NoError(t, err, params)
		}
	}
}

// spoil 使连接池中的 n 条连接带有 setting
func spoil(t *testing.T, db *gorm.DB, n int, setting []string) {
	t.Helper()
	pool, err := db.DB()
	require.NoError(t, err)
	conns := make([]*sql.Conn, n)
	for i := range conns {
		conns[i], err = pool.Conn(bg)
		require.NoError(t, err)
		_, err = conns[i].ExecContext(bg, "SET SESSION "+setting[0]+" = "+setting[1])
		require.NoError(t, err)
	}
	for _, conn := range conns {
		require.NoError(t, conn.Close())
	}
}

// 使用方在共用的连接池中并发执行过 SET SESSION，只影响其中一些连接：database/sql 优先使用最近归还的连接，只报错而不断开它们，
// 或每次失败只断开一条的话，消费会长时间停住。
func TestSession_LossyConnectionsDropped(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings {
		t.Run(strings.Join(setting, "="), func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 3, nil)
			p := newProducer(t, base)
			db := openDB(t, dbName(t, base)) // 协调器与消费者共用
			defer closeDB(db)
			spoil := func(db *gorm.DB, n int) { spoil(t, db, n, setting) }

			// 每种操作都须首次就成功，不能依赖其他操作先丢弃了这些连接
			alone := openDB(t, dbName(t, base))
			defer closeDB(alone)
			repo, server := messagerepo.New(interfaces.Plain(alone)), serverUUID(t, alone)
			requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}, {Topic: "t", Partition: 2, Limit: 10}}
			total := 0
			for range 3 {
				send(t, p, "t", 3)
				spoil(alone, 8)
				n, err := repo.AssignSeqs(bg, 100)
				require.NoError(t, err)
				require.Equal(t, 3, n)
				total += 3
				spoil(alone, 8)
				ms, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
				require.NoError(t, err)
				require.Len(t, ms, total)
				spoil(alone, 8)
				_, _, err = consumerprogressrepo.New(interfaces.Plain(alone)).GetCommittedOffsets(bg, "g", partitionsIn(requests))
				require.NoError(t, err)
				for i := range requests {
					requests[i].AfterSeq = ms[len(ms)-1].Seq
				}
				spoil(alone, 8)
				_, err = repo.HasNew(bg, requests)
				require.NoError(t, err)
				for i := range requests {
					requests[i].AfterSeq = 0
				}
			}

			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
			waitReady(t, c)
			require.NoError(t, c.CommitMessages(bg, pollBatch(t, c, total)...))
			for range 5 {
				spoil(db, 6)
				for range 4 {
					send(t, p, "t", 3)
					got, start := 0, time.Now()
					for got < 3 {
						require.Less(t, time.Since(start), 10*time.Second, "消费停住")
						ms, err := c.Poll(bg, 200*time.Millisecond)
						if err != nil { // 其他 goroutine 可能恰好归还了一条
							require.ErrorIs(t, err, interfaces.ErrBadSession)
							continue
						}
						require.NoError(t, c.CommitMessages(bg, ms...))
						got += len(ms)
					}
					require.Equal(t, 3, got)
				}
			}
		})
	}
}

// 连接池占满时，取到的可能是其他 goroutine 刚归还的连接，不得误认为新建的连接也不对而停止重试。
func TestSession_LossyConnectionsBusyPool(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	busy := openDB(t, dbName(t, db))
	defer closeDB(busy)
	pool, err := busy.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(4)
	pool.SetMaxIdleConns(4)
	progress := consumerprogressrepo.New(interfaces.Plain(busy))
	for range 5 {
		var wg sync.WaitGroup
		ctx, cancel := context.WithTimeout(bg, 1200*time.Millisecond)
		var lastFailed atomic.Int64
		start := time.Now()
		for range 8 {
			wg.Go(func() {
				for ctx.Err() == nil {
					if _, _, err := progress.GetCommittedOffsets(bg, "g", []types.PartitionInfo{{Topic: "t"}}); err != nil {
						assert.ErrorIs(t, err, interfaces.ErrBadSession)
						lastFailed.Store(int64(time.Since(start)))
					}
					time.Sleep(time.Millisecond)
				}
			})
		}
		spoil(t, busy, 4, lossySettings[0])
		wg.Wait()
		cancel()
		assert.Less(t, time.Duration(lastFailed.Load()), 500*time.Millisecond)
	}
}

// 每条新连接都不对时，不得因不停地重试而不停地新建连接：会耗尽本机端口。
func TestSession_LossyConnectRate(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 1, nil)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Params = dbName(t, base), true, map[string]string{"transaction_isolation": "'READ-UNCOMMITTED'"}
	var dials atomic.Int64
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return new(net.Dialer).DialContext(ctx, network, addr)
	}
	connector, err := mysqldriver.NewConnector(cfg)
	require.NoError(t, err)
	pool := sql.OpenDB(connector)
	defer pool.Close()
	pool.SetMaxIdleConns(8)
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)

	progress := consumerprogressrepo.New(interfaces.Plain(db))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for start := time.Now(); time.Since(start) < 3*time.Second; {
				_, _, err := progress.GetCommittedOffsets(bg, "g", []types.PartitionInfo{{Topic: "t"}})
				assert.ErrorIs(t, err, interfaces.ErrBadSession)
			}
		})
	}
	wg.Wait()
	assert.Less(t, dials.Load(), int64(300)) // 不加限制时有数千条
	t.Log("新建连接数", dials.Load())
}

// lossyPool 中符合 use 的语句，或 use("BEGIN") 为真时的事务，由会话设置会造成漏读的连接执行
type lossyPool struct {
	gorm.ConnPool
	lossy gorm.ConnPool
	use   func(query string) bool
}

// newLossyPool 返回的 DB 不会丢弃连接，因此每条语句的核对结果都会返回
func newLossyPool(t *testing.T, base *gorm.DB, setting []string) (*gorm.DB, *lossyPool) {
	t.Helper()
	lossy := openDB(t, dbName(t, base))
	t.Cleanup(func() { closeDB(lossy) })
	conns, err := lossy.DB()
	require.NoError(t, err)
	conns.SetMaxOpenConns(1)
	require.NoError(t, lossy.Exec("SET SESSION "+setting[0]+" = "+setting[1]).Error)
	pool := &lossyPool{ConnPool: interfaces.Plain(base).WithContext(bg).Statement.ConnPool, lossy: interfaces.Plain(lossy).WithContext(bg).Statement.ConnPool}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool, SkipInitializeWithVersion: true}), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)
	return db, pool
}

func (p *lossyPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if p.use != nil && p.use(query) {
		return p.lossy.QueryContext(ctx, query, args...)
	}
	return p.ConnPool.QueryContext(ctx, query, args...)
}

func (p *lossyPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	pool := p.ConnPool
	if p.use != nil && p.use("BEGIN") {
		pool = p.lossy
	}
	return pool.(gorm.ConnPoolBeginner).BeginTx(ctx, opts)
}

// 连接池中的连接可能各不相同，因此拉取、读取进度的每一条语句都须各自核对。
func TestSession_EveryStatementChecked(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings {
		base := newDB(t)
		createTopic(t, base, "t", 2, nil)
		send(t, newProducer(t, base), "t", 4)
		assignAll(t, base)
		db, pool := newLossyPool(t, base, setting)
		repo, progress, server := messagerepo.New(db), consumerprogressrepo.New(db), serverUUID(t, base)
		requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}
		for name, contains := range map[string]string{"读取位置": "`last_seq` > ", "读取消息": "FROM mq_messages m FORCE INDEX"} {
			pool.use = func(query string) bool { return strings.Contains(query, contains) }
			_, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
			require.ErrorIs(t, err, interfaces.ErrBadSession, "%s %v", name, setting)
		}
		pool.use = func(query string) bool { return strings.Contains(query, "mq_consumer_group_progress") }
		_, _, err := progress.GetCommittedOffsets(bg, "g", partitionsIn(requests))
		require.ErrorIs(t, err, interfaces.ErrBadSession, setting)

		pool.use = nil
		ms, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
		require.NoError(t, err)
		require.Len(t, ms, 4)
		for i := range requests {
			requests[i].AfterSeq = 1 << 62
		}
		pool.use = func(query string) bool { return strings.Contains(query, "idx_last_seq") }
		_, err = repo.HasNew(bg, requests)
		require.ErrorIs(t, err, interfaces.ErrBadSession, "已知范围之后的扫描 %v", setting)

		hit := false
		pool.use = func(query string) bool {
			hit = hit || strings.Contains(query, "MAX_EXECUTION_TIME")
			return hit
		}
		for start := time.Now(); !hit; { // 首次编号按 purge 滞后处理，不用这条语句
			require.Less(t, time.Since(start), 20*time.Second)
			send(t, newProducer(t, base), "t", 1)
			_, err = repo.AssignSeqs(bg, 100)
		}
		require.ErrorIs(t, err, interfaces.ErrBadSession, "编号 %v", setting)
	}
}

// 长事务使 purge 滞后时改用事务来编号。查找候选时只查到较晚的批次，会使同一分区乱序。
func TestSession_SequencerPurgeLag(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 1, nil)
	blockPurge(t, base, 200_000)
	db, pool := newLossyPool(t, base, lossySettings[1])
	repo := messagerepo.New(db)
	p := newProducer(t, base)
	lagged := 0
	pool.use = func(query string) bool {
		if query == "BEGIN" {
			lagged++
		}
		return query == "BEGIN" && lagged == 1 // 即查找候选的事务
	}
	for start := time.Now(); lagged == 0; {
		require.Less(t, time.Since(start), 20*time.Second)
		send(t, p, "t", 3)
		if _, err := repo.AssignSeqs(bg, 100); lagged > 0 {
			require.ErrorIs(t, err, interfaces.ErrBadSession)
		}
	}
	pool.use = nil
	for range 3 {
		_, err := repo.AssignSeqs(bg, 100)
		require.NoError(t, err)
	}
	var disorder int
	require.NoError(t, base.Raw("SELECT COUNT(*) FROM mq_message_batches a JOIN mq_message_batches b ON a.topic = 't' AND b.topic = 't' AND a.id < b.id AND a.last_seq > b.last_seq").Scan(&disorder).Error)
	assert.Zero(t, disorder)
}

// 低水位线有误会删除尚未消费的消息：截断时会漏掉消费组，READ UNCOMMITTED 会读到业务事务中未提交、随后回滚的进度。
func TestSession_CleanupKeepsUnconsumed(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings[:3] {
		t.Run(strings.Join(setting, "="), func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 1, nil)
			send(t, newProducer(t, base), "t", 20)
			assignAll(t, base)
			backdate(t, base, 8)
			// g 尚未消费，其他消费组订阅的是另一个 Topic
			require.NoError(t, base.Exec(`INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat)
				WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
				SELECT 'a', i, 1, '["other"]', '[]', FALSE, NOW(3) FROM n UNION ALL SELECT 'g', '1', 1, '["t"]', '[]', FALSE, NOW(3)`).Error)
			progress := consumerprogressrepo.New(base)
			require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: "t"}, 0))
			tx := base.Begin()
			defer tx.Rollback()
			require.NoError(t, tx.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = 1 << 62").Error)

			db := openDB(t, dbName(t, base), setting...)
			defer closeDB(db)
			require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
			require.NoError(t, tx.Rollback().Error)
			assert.EqualValues(t, 20, messagesIn(t, base, "t", 0))
		})
	}
}

// 清理时不得读到其他事务中尚未提交、随后回滚的保留时间。
func TestSession_CleanupUncommittedRetention(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 1, nil)
	send(t, newProducer(t, base), "t", 20)
	assignAll(t, base)
	backdate(t, base, 2)
	tx := base.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec("UPDATE mq_topics SET configs = JSON_SET(configs, '$.retention_ms', 86400000)").Error)
	db := openDB(t, dbName(t, base), lossySettings[0]...)
	defer closeDB(db)
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	assert.EqualValues(t, 20, messagesIn(t, base, "t", 0))
}

// 管理接口的会话设置了 sql_select_limit 时，删除 Topic 不得残留消息；重建后，各消费组都不得漏收
func TestSession_RecreateTopicSelectLimit(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	limited := openDB(t, dbName(t, db), "sql_select_limit", "1")
	defer closeDB(limited)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	require.NoError(t, messagerepo.DeleteTopicRemainder(limited, "t"))
	require.Zero(t, countRows(t, db, "mq_messages"))
	require.Zero(t, countRows(t, db, "mq_message_batches"))

	for _, group := range []string{"g1", "g2", "g3"} {
		require.NoError(t, db.Create(&consumerprogressrepo.ProgressPO{GroupID: group, Topic: "t"}).Error)
	}
	require.NoError(t, consumerprogressrepo.FillPartitions(limited, "t", 4))
	require.EqualValues(t, 12, countRows(t, db, "mq_consumer_group_progress"))
}
