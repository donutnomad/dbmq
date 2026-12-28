//go:build integration

package regression

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

func dbName(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var name string
	require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&name).Error)
	return name
}

// freezingProxy 转发 MySQL 流量。客户端发出包含 trigger 的内容后停止转发且不关闭连接，
// 等价于客户端主机断电：服务器收不到断开信号。返回代理地址和冻结信号
func freezingProxy(t *testing.T, server, trigger string) (string, <-chan struct{}) {
	t.Helper()
	return faultyProxy(t, server, trigger, true)
}

// faultyProxy 同 freezingProxy；all 为 false 时只有发出 trigger 的那条连接静默，其他连接与新连接正常，
// 等价于防火墙丢弃了该会话
func faultyProxy(t *testing.T, server, trigger string, all bool) (string, <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var (
		fired  atomic.Bool
		signal = make(chan struct{})
		mu     sync.Mutex
		conns  []net.Conn
	)
	track := func(c net.Conn) {
		mu.Lock()
		defer mu.Unlock()
		conns = append(conns, c)
	}
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	pipe := func(dst, src net.Conn, silent *atomic.Bool, fromClient bool) {
		buf := make([]byte, 64<<10)
		for {
			n, err := src.Read(buf)
			if silent.Load() || all && fired.Load() {
				return // 连接保持打开
			}
			if err != nil {
				dst.Close()
				return
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
			if fromClient && bytes.Contains(buf[:n], []byte(trigger)) && fired.CompareAndSwap(false, true) {
				silent.Store(true)
				close(signal)
			}
		}
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			track(c)
			if all && fired.Load() {
				continue
			}
			s, err := net.Dial("tcp", server)
			if err != nil {
				c.Close()
				continue
			}
			track(s)
			silent := new(atomic.Bool)
			go pipe(s, c, silent, true)
			go pipe(c, s, silent, false)
		}
	}()
	return ln.Addr().String(), signal
}

// 编号途中主机断电，其他实例必须能立即继续编号，否则整个队列停止消费直到 wait_timeout（默认 8 小时）。
func TestSequencer_HostLostWhileAssigning(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	server := cfg.Addr
	addr, frozen := freezingProxy(t, server, "UPDATE mq_message_")
	cfg.Addr, cfg.DBName, cfg.ParseTime = addr, dbName(t, db), true
	lost, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	send(t, newProducer(t, db), "t", 3)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	go func() { _, _ = messagerepo.New(lost).AssignSeqs(ctx, 100) }()
	select {
	case <-frozen:
	case <-time.After(10 * time.Second):
		t.Fatal("未执行到编号语句")
	}
	send(t, newProducer(t, db), "t", 3)
	ctx, cancelAssign := context.WithTimeout(bg, 10*time.Second)
	defer cancelAssign()
	for len(seqsOf(t, db, "t", 0)) < 6 {
		_, err := messagerepo.New(db).AssignSeqs(ctx, 100)
		require.NoError(t, err, "健康的实例无法编号")
	}
}

// 单条写入执行后主机随即断电，不得留下未结束的事务：遗留的行锁会保留到 wait_timeout（默认 8 小时）。
// Leader 清理心跳时断电，会使某个消费者的心跳无法写入，其消费组再也无法重新均衡。
func TestSingleWrite_HostLostLeavesNoLock(t *testing.T) {
	t.Parallel()
	partition := types.PartitionInfo{Topic: "t"}
	for name, c := range map[string]struct {
		trigger string
		write   func(ctx context.Context, db interfaces.DB) error
	}{
		"清理过期心跳": {"DELETE FROM `mq_consumer_heartbeats`", func(ctx context.Context, db interfaces.DB) error {
			_, err := heartbeatrepo.New(db).DeleteExpired(ctx, "", time.Hour, 500)
			return err
		}},
		"标记下线": {"UPDATE `mq_consumer_heartbeats`", func(ctx context.Context, db interfaces.DB) error {
			return heartbeatrepo.New(db).MarkOffline(ctx, "g", "c")
		}},
		"删除进度": {"FROM mq_consumer_group_progress WHERE", func(ctx context.Context, db interfaces.DB) error {
			return consumerprogressrepo.New(db).DeleteByGroup(ctx, "g")
		}},
		"添加手动规则": {"INSERT INTO `mq_manual_partition_assignments`", func(ctx context.Context, db interfaces.DB) error {
			return manualassignmentrepo.New(db).Create(ctx, &manualassignment.Assignment{GroupID: "g", ConsumerIDPattern: "c", Topic: "t"})
		}},
		"创建 Topic": {"INSERT INTO `mq_topics`", func(ctx context.Context, db interfaces.DB) error {
			return dbmq.NewAdminClient(db).CreateTopics(ctx, []dbmq.NewTopicRequest{{Name: "new", NumPartitions: 1}}).Results[0].Error
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			heartbeats := heartbeatrepo.New(db)
			require.NoError(t, heartbeats.Upsert(bg, "g", "c", []string{"t"}))
			require.NoError(t, commitAt(bg, consumerprogressrepo.New(db), "g", 1, partition, 1))
			lost, frozen := openFaulty(t, db, c.trigger, true)

			ctx, cancel := context.WithCancel(bg)
			defer cancel()
			go func() { _ = c.write(ctx, interfaces.Plain(lost)) }()
			select {
			case <-frozen:
			case <-time.After(10 * time.Second):
				t.Fatal("未执行到该语句")
			}
			time.Sleep(time.Second) // 等待服务器执行完该语句
			assert.Zero(t, openTransactions(t, db), "遗留了未结束的事务")
			ctx, cancelUpsert := context.WithTimeout(bg, 5*time.Second)
			defer cancelUpsert()
			assert.NoError(t, heartbeats.Upsert(ctx, "g", "c", []string{"t"}), "心跳无法写入")
		})
	}
}

// openFaulty 返回经由 faultyProxy 的连接池
func openFaulty(t *testing.T, db *gorm.DB, trigger string, all bool) (*gorm.DB, <-chan struct{}) {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	addr, fired := faultyProxy(t, cfg.Addr, trigger, all)
	cfg.Addr, cfg.DBName, cfg.ParseTime = addr, dbName(t, db), true
	cfg.InterpolateParams = true // 使语句随 trigger 一次发出
	faulty, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return faulty, fired
}

// 数据库主机断电、网络中断时，已发出的语句不会再有应答，连接也不会断开。
// 所有操作都须按 ctx 的期限返回，包括正在提交的事务，此后同一连接池须能继续使用。
func TestContext_HonoredWhenConnectionSilent(t *testing.T) {
	t.Parallel()
	const (
		commit         = "autocommit = 1"
		explicitCommit = "\x03COMMIT" // 0x03 为 COM_QUERY，避免匹配到 READ UNCOMMITTED
	)
	for name, c := range map[string]struct {
		trigger string
		op      func(ctx context.Context, db *gorm.DB) error
	}{
		"发送": {commit, func(ctx context.Context, db *gorm.DB) error {
			p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db})
			if err == nil {
				_, err = p.Send(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
			}
			return err
		}},
		"重新均衡": {commit, func(ctx context.Context, db *gorm.DB) error {
			_, err := consumergrouprepo.New(interfaces.Plain(db)).IncrementAndUpdateAssignments(ctx, "g", nil)
			return err
		}},
		"编号": {explicitCommit, func(ctx context.Context, db *gorm.DB) error {
			_, err := messagerepo.New(interfaces.Plain(db)).AssignSeqs(ctx, 100)
			return err
		}},
		"回滚": {"ROLLBACK", func(ctx context.Context, db *gorm.DB) error {
			return interfaces.Plain(db).WithContext(ctx).Transaction(func(tx *gorm.DB) error { return errors.New("rollback") })
		}},
		"创建 Topic": {"INSERT INTO `mq_topics`", func(ctx context.Context, db *gorm.DB) error {
			return dbmq.NewAdminClient(db).CreateTopicIfNotExist(ctx, dbmq.NewTopicRequest{Name: "new", NumPartitions: 1})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			send(t, newProducer(t, db), "t", 1)
			faulty, fired := openFaulty(t, db, c.trigger, false)
			run := func() error {
				ctx, cancel := context.WithTimeout(bg, 2*time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- c.op(ctx, faulty) }()
				select {
				case err := <-done:
					return err
				case <-time.After(10 * time.Second):
					t.Fatal("ctx 到期后仍未返回")
					return nil
				}
			}
			require.Error(t, run())
			select {
			case <-fired:
			default:
				t.Fatal("未执行到该语句")
			}
			if name == "回滚" {
				require.EqualError(t, run(), "rollback")
			} else {
				require.NoError(t, run(), "静默的连接不得留在连接池中")
			}
		})
	}
}

// 事务结束后恢复会话设置时连接静默，也须按 ctx 的期限返回。
func TestSnapshot_RestoreHonorsContext(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	faulty, fired := openFaulty(t, db, "autocommit = 1", false)
	for range 2 {
		ctx, cancel := context.WithTimeout(bg, time.Second)
		start := time.Now()
		_, err := query.NewConsumerQuery(interfaces.Plain(faulty)).GetConsumerGroupMetrics(ctx, "g")
		cancel()
		require.NoError(t, err, "查询已经完成；静默的连接不得留在连接池中")
		assert.Less(t, time.Since(start), 3*time.Second)
	}
	select {
	case <-fired:
	default:
		t.Fatal("未执行到该语句")
	}
}

// 区分大小写的库中，仅大小写不同的 Topic 不得共用消费进度，也不得再创建这样的 Topic。
func TestTopics_CaseSensitiveDatabase(t *testing.T) {
	t.Parallel()
	db := newEmptyDB(t)
	require.NoError(t, db.Exec("ALTER DATABASE COLLATE utf8mb4_bin").Error)
	require.NoError(t, dbmq.NewAdminClient(db).InitDB())
	createTopic(t, db, "Orders", 1, nil)
	var invalid *dbmq.ErrInvalidTopic
	assert.ErrorAs(t, dbmq.NewAdminClient(db).CreateTopicIfNotExist(bg, dbmq.NewTopicRequest{Name: "orders", NumPartitions: 1}), &invalid)

	require.NoError(t, db.Exec("INSERT INTO mq_topics (topic_name, partition_count, configs, created_at) VALUES ('orders', 1, '{}', NOW())").Error)
	upper, lower := types.PartitionInfo{Topic: "Orders"}, types.PartitionInfo{Topic: "orders"}
	progress := consumerprogressrepo.New(db)
	require.NoError(t, commitAll(bg, progress, "g", 1, map[types.PartitionInfo]int64{upper: 10, lower: 20}))
	got, _, err := progress.GetCommittedOffsets(bg, "g", []types.PartitionInfo{upper, lower})
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"Orders": 10, "orders": 20}, lo.SliceToMap(got, func(p *consumerprogress.Progress) (string, int64) { return p.Topic, p.LastConsumedSeq }))

	require.NoError(t, heartbeatrepo.New(db).Upsert(bg, "g", "c", []string{"Orders", "orders"}))
	topics, err := topicrepo.New(db).GetAll(bg)
	require.NoError(t, err)
	watermarks, _, err := progress.GetLowWatermarks(bg, topics)
	require.NoError(t, err)
	assert.LessOrEqual(t, watermarks[upper], int64(10), "未消费的消息不得清理")
}

// 多个仪表板同时刷新时，只有一个请求统计积压，其余等待其结果。统计耗时较长时，等待者不得报错，也不得一直占用数据库连接。
func TestAPI_SummaryWaitsForSlowLag(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 3)
	assignAll(t, db)
	generation, err := consumergrouprepo.New(db).IncrementGenerationID(bg, "g")
	require.NoError(t, err)
	require.NoError(t, commitAt(bg, consumerprogressrepo.New(db), "g", generation, types.PartitionInfo{Topic: "t"}, 0))

	require.NoError(t, db.Connection(func(conn *gorm.DB) error { // 使统计等待 17 秒
		require.NoError(t, conn.Exec("LOCK TABLES mq_message_batches WRITE").Error)
		defer conn.Exec("UNLOCK TABLES")
		q := query.NewConsumerQuery(interfaces.Plain(db))
		var wg sync.WaitGroup
		defer wg.Wait()
		for range 5 {
			wg.Go(func() {
				summary, err := q.GetAllConsumerGroupsSummary(bg)
				if assert.NoError(t, err) && assert.Len(t, summary, 1) {
					assert.EqualValues(t, 3, summary[0].Lag)
				}
			})
		}
		time.Sleep(time.Second)
		ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
		defer cancel()
		_, err := q.GetAllConsumerGroupsSummary(ctx)
		assert.ErrorIs(t, err, context.DeadlineExceeded, "等待须受 ctx 限制")
		other := openDB(t, dbName(t, db))
		defer closeDB(other)
		assert.LessOrEqual(t, openTransactions(t, other), int64(1))
		time.Sleep(16 * time.Second)
		return conn.Exec("UNLOCK TABLES").Error
	}))
}

// 只读快照中途主机断电时，遗留的快照会使整个数据库停止 purge，须很快释放。
func TestSnapshot_HostLostReleased(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		trigger string
		op      func(ctx context.Context, db *gorm.DB) error
	}{
		"编号": {"FROM mq_message_sequence", func(ctx context.Context, db *gorm.DB) error {
			_, err := messagerepo.New(interfaces.Plain(db)).AssignSeqs(ctx, 100)
			return err
		}},
		"统计": {"mq_consumer_group_progress", func(ctx context.Context, db *gorm.DB) error {
			_, err := query.NewConsumerQuery(interfaces.Plain(db)).GetStaleProgress(ctx, 5)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			send(t, newProducer(t, db), "t", 1)
			lost, fired := openFaulty(t, db, c.trigger, true)
			ctx, cancel := context.WithCancel(bg)
			defer cancel()
			go func() { _ = c.op(ctx, lost) }()
			select {
			case <-fired:
			case <-time.After(10 * time.Second):
				t.Fatal("未执行到该语句")
			}
			time.Sleep(time.Second) // 等待服务器执行完该语句
			assert.Eventually(t, func() bool { return openTransactions(t, db) == 0 }, 25*time.Second, 500*time.Millisecond, "遗留了快照")
		})
	}
}

// 生产者发送中途主机断电后，对消息表执行 DDL 不得长时间等待：等待期间该表的所有读写都会排在它后面，收发全部停摆。
func TestProducer_HostLostThenDDL(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	lost, fired := openFaulty(t, db, "INSERT INTO `mq_messages`", true)
	p := newProducer(t, lost)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	go func() { _, _ = p.Send(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")}) }()
	select {
	case <-fired:
	case <-time.After(10 * time.Second):
		t.Fatal("未执行到该语句")
	}
	require.Eventually(t, func() bool { return openTransactions(t, db) == 1 }, 5*time.Second, 50*time.Millisecond)

	ddl, stop := context.WithTimeout(bg, 30*time.Second)
	defer stop()
	require.NoError(t, db.WithContext(ddl).Exec("ALTER TABLE mq_messages COMMENT = 'x', ALGORITHM = COPY").Error)
	send(t, newProducer(t, db), "t", 1)
	assignAll(t, db)
	assert.EqualValues(t, 1, messagesIn(t, db, "t", 0), "未提交的消息应已回滚")
}

// openTransactions 返回当前库中未结束的事务数。不能查 INNODB_TRX：它有缓存，100 毫秒内有人读过就不刷新，多个用例同时查询时一直是旧的
func openTransactions(t *testing.T, db *gorm.DB) (n int64) {
	t.Helper()
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM performance_schema.events_transactions_current e JOIN performance_schema.threads h USING (THREAD_ID)"+
		" WHERE e.STATE = 'ACTIVE' AND e.AUTOCOMMIT = 'NO' AND h.PROCESSLIST_DB = DATABASE()").Scan(&n).Error)
	return n
}

// 会被其他实例等待的事务空闲过久时，MySQL 必须断开它并释放行锁；正常结束的事务不得改变连接的会话设置。
func TestGuarded_ReleasesOrphanLocks(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	other := openDB(t, dbName(t, db))
	defer closeDB(other)
	timeout := func() (v int) {
		require.NoError(t, db.Raw("SELECT @@SESSION.wait_timeout").Scan(&v).Error)
		return
	}
	writeTimeout := func(db *gorm.DB) (v int) {
		require.NoError(t, db.Raw("SELECT @@SESSION.net_write_timeout").Scan(&v).Error)
		return
	}
	require.NoError(t, db.Exec("SET SESSION wait_timeout = 1234, SESSION net_write_timeout = 56").Error)
	guarded := interfaces.Plain(db)

	const lock = "UPDATE mq_message_sequence SET next_seq = next_seq + 1 WHERE id = 1"
	require.NoError(t, guarded.WithContext(bg).Transaction(func(tx *gorm.DB) error {
		assert.Equal(t, 15, writeTimeout(tx), "返回大量数据时断电，同样须及时释放锁")
		return tx.Exec(lock).Error
	}))
	assert.Equal(t, 1234, timeout(), "提交后应恢复")
	assert.Equal(t, 56, writeTimeout(db), "提交后应恢复")
	require.Error(t, guarded.WithContext(bg).Transaction(func(tx *gorm.DB) error {
		return fmt.Errorf("rollback")
	}))
	assert.Equal(t, 1234, timeout(), "回滚后应恢复")
	assert.Equal(t, 56, writeTimeout(db), "回滚后应恢复")

	// 隔离级别与只读仅作用于该事务，不得影响这条连接的后续语句
	createTopic(t, other, "t", 1, nil)
	uncommitted := other.Begin()
	require.NoError(t, uncommitted.Error)
	defer uncommitted.Rollback()
	require.NoError(t, uncommitted.Exec("DELETE FROM mq_topics").Error)
	for _, commit := range []bool{true, false} {
		_ = guarded.WithContext(bg).Transaction(func(tx *gorm.DB) error {
			assert.Zero(t, countRows(t, tx, "mq_topics"))
			assert.ErrorContains(t, tx.Exec(lock).Error, "READ ONLY")
			if !commit {
				return errors.New("rollback")
			}
			return nil
		}, &sql.TxOptions{Isolation: sql.LevelReadUncommitted, ReadOnly: true})
		assert.EqualValues(t, 1, countRows(t, db, "mq_topics"), "隔离级别延续到了下一条语句")
		assert.NoError(t, db.Exec(lock).Error)
		assert.Equal(t, 1234, timeout())
	}

	require.Error(t, guarded.WithContext(bg).Transaction(func(tx *gorm.DB) error {
		require.NoError(t, tx.Exec(lock).Error)
		ctx, cancel := context.WithTimeout(bg, 40*time.Second)
		defer cancel()
		// 本事务此时不再发送任何语句，与主机断电等价
		require.NoError(t, other.WithContext(ctx).Exec(lock).Error, "行锁未被释放")
		return nil
	}), "被断开的事务不得报告成功")
	assert.Greater(t, timeout(), 1000, "被断开的连接不得留在连接池中")
}

// 使用方的 gorm 配置不得影响正确性，也不得让语句缓存随发送量增长。
func TestProducer_UserGormConfig(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 2, nil)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Loc = dbName(t, base), true, time.Local
	db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent), PrepareStmt: true, CreateBatchSize: 20, TranslateError: true,
	})
	require.NoError(t, err)
	defer closeDB(db)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(8)

	p := newProducer(t, db)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		want = map[int64]string{}
	)
	for w := range 6 {
		wg.Go(func() {
			for b := range 10 {
				ms := make([]dbmq.ProducerMessage, 60)
				for i := range ms {
					ms[i] = dbmq.ProducerMessage{Topic: "t", Value: fmt.Appendf(nil, `"%d-%d-%d"`, w, b, i)}
				}
				rs, err := p.SendBatch(bg, ms...)
				if !assert.NoError(t, err) {
					return
				}
				mu.Lock()
				for i, r := range rs {
					want[r.Offset] = string(ms[i].Value)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	// 使用方传入自己的事务
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		r, err := newProducer(t, tx).Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`"tx"`)})
		if err == nil {
			want[r.Offset] = `"tx"`
		}
		return err
	}))
	_ = db.Transaction(func(tx *gorm.DB) error {
		_, err := newProducer(t, tx).Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`"rolled back"`)})
		require.NoError(t, err)
		return fmt.Errorf("rollback")
	})
	assignAll(t, db)

	got, total := map[int64]string{}, 0
	for partition := range uint(2) {
		ms, err := fetchFrom(bg, messagerepo.New(db), "t", partition, 0, 10000)
		require.NoError(t, err)
		for _, m := range ms {
			got[m.ID] = string(m.Body)
			total++
		}
	}
	require.Len(t, want, 3601)
	assert.Equal(t, want, got)
	assert.Equal(t, len(want), total, "消息重复")
	assert.Less(t, len(db.ConnPool.(*gorm.PreparedStmtDB).Stmts.Keys()), 20, "语句缓存随发送量增长")
	assert.Equal(t, 20, db.Config.CreateBatchSize, "不得修改使用方的配置")
}

// 使用方的命名策略、全局回调与插件（读写分离、填充 ID 等）不得影响本库。
func TestUserGormPlugins(t *testing.T) {
	t.Parallel()
	base := newEmptyDB(t)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Loc = dbName(t, base), true, time.Local
	db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent), NamingStrategy: schema.NamingStrategy{NoLowerCase: true},
	})
	require.NoError(t, err)
	defer closeDB(db)
	replica, err := openDB(t, "").DB() // 相当于尚未同步的从库
	require.NoError(t, err)
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("replica", func(tx *gorm.DB) { tx.Statement.ConnPool = replica }))
	require.NoError(t, db.Callback().Row().Before("gorm:row").Register("replica", func(tx *gorm.DB) { tx.Statement.ConnPool = replica }))
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("ids", func(tx *gorm.DB) {
		for i := range tx.Statement.ReflectValue.Len() {
			_ = tx.Statement.Schema.PrioritizedPrimaryField.Set(tx.Statement.Context, tx.Statement.ReflectValue.Index(i), time.Now().UnixNano()+int64(i*7))
		}
	}))

	admin := dbmq.NewAdminClient(db)
	require.NoError(t, admin.InitDB())
	for range 2 { // 服务重启时 Topic 已存在
		require.NoError(t, admin.CreateTopicIfNotExist(bg, dbmq.NewTopicRequest{Name: "t", NumPartitions: 1}))
	}
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)
	want := send(t, newProducer(t, db), "t", 10)
	got := pollBatch(t, c, 10)
	assert.Equal(t, want, lo.Map(got, func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }))
	c.Acknowledge(got...)
	require.NoError(t, c.CommitSync(bg))
}

type hookOrder struct{ ID int64 }

func (*hookOrder) AfterCreate(tx *gorm.DB) error {
	p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
	if err != nil {
		return err
	}
	_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
	return err
}

// 在 gorm 钩子中用钩子的 tx 发送，消息须与业务数据一起提交，业务语句不得重复执行。
func TestProducer_SendInGormHook(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	require.NoError(t, db.AutoMigrate(&hookOrder{}))
	require.NoError(t, db.Create(&hookOrder{}).Error)
	assert.EqualValues(t, 1, countRows(t, db, "hook_orders"))
	assert.EqualValues(t, 1, countRows(t, db, "mq_messages"))
	assert.EqualValues(t, 1, countRows(t, db, "mq_message_batches"))

	rollback := errors.New("rollback")
	require.ErrorIs(t, db.Transaction(func(tx *gorm.DB) error {
		return cmp.Or(tx.Create(&hookOrder{}).Error, rollback)
	}), rollback)
	assert.EqualValues(t, 1, countRows(t, db, "mq_messages"), "须随业务事务回滚")
}

// 保留时间为负数表示永久保留。心跳的保留时间过短时，不得删除在线消费者的心跳，否则会清理它们尚未消费的消息。
func TestCleanup_NegativeRetention(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		messages, heartbeats time.Duration
	}{
		"消息永久保留":   {-1, 0},
		"心跳永久保留":   {time.Millisecond, -1},
		"心跳保留时间过短": {time.Millisecond, time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			if c.messages > 0 { // 在线但未消费
				require.NoError(t, heartbeatrepo.New(db).Upsert(bg, "g", "c", []string{"t"}))
			}
			send(t, newProducer(t, db), "t", 5)
			co := dbmq.NewCoordinator(dbmq.CoordinatorConfig{
				LockTable: "mq_coordinator_leader_lock", NodeAddr: "regression", DB: db,
				RetentionCheckInterval: 200 * time.Millisecond, DefaultRetentionAge: c.messages, HeartbeatRetentionAge: c.heartbeats,
			})
			co.Start()
			defer co.Stop()
			time.Sleep(3 * time.Second)
			assert.Len(t, seqsOf(t, db, "t", 0), 5)
			if c.messages > 0 {
				assert.EqualValues(t, 1, countRows(t, db, "mq_consumer_heartbeats"))
			}
		})
	}
}

// 漏停的旧版生产者必须收到错误：写入成功却没有批次的消息永远不会被消费。
func TestLegacyProducer_Rejected(t *testing.T) {
	t.Parallel()
	const insert = "INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 0, '', '{}', '{}')"
	created := newDB(t)
	createTopic(t, created, "t", 1, nil)
	for name, db := range map[string]*gorm.DB{"新建": created, "迁移": newLegacyDB(t, 2, 0)} {
		if name == "迁移" {
			require.NoError(t, db.Exec(insert).Error)
			require.NoError(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, false))
		}
		// 非严格模式下，缺少值的 NOT NULL 列只产生警告，不能依赖它
		require.NoError(t, db.Connection(func(tx *gorm.DB) error {
			require.NoError(t, tx.Exec("SET SESSION sql_mode = ''").Error)
			assert.ErrorContains(t, tx.Exec(insert).Error, "generated column", name)
			return nil
		}))
		// 旧版 InitDB 的 AutoMigrate 会尝试把 body 改回 JSON，不得因此破坏新版
		require.Error(t, db.Exec("ALTER TABLE mq_messages MODIFY COLUMN body JSON NOT NULL").Error)
		require.NoError(t, dbmq.NewAdminClient(db).InitDB())
		require.NoError(t, dbmq.NewAdminClient(db).InitDB(), "可重复执行")
		send(t, newProducer(t, db), "t", 1)
	}
}

// 生产者时钟超前的消息排在前面时，不得妨碍后面过期消息的清理。
func TestCleanup_NotBlockedByAheadClock(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p, repo := newProducer(t, db), messagerepo.New(db)
	send(t, p, "t", 300)
	assignAll(t, db)
	backdate(t, db, 8)
	require.NoError(t, db.Exec("UPDATE mq_message_batches SET created_at = NOW() ORDER BY id LIMIT 45").Error)

	var total int64
	for after, more := int64(0), true; more; more = after > 0 {
		n, next, err := repo.DeleteExpired(bg, "", "t", 0, after, math.MaxInt64, time.Now().Add(-24*time.Hour), 20)
		require.NoError(t, err)
		total, after = total+n, next
	}
	assert.EqualValues(t, 255, total)
	assert.Len(t, seqsOf(t, db, "t", 0), 45, "未过期的消息不得删除")
}

// 仅尾部空格、重音或表情不同的 Topic 名，数据库视为相同，分区分配却视为不同：创建、删除时须报错。
// 发送时仍可使用这样的写法：只要消费者的写法正确，就能收到。
func TestAdmin_TopicNamesEqualInDatabase(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.NoError(t, db.Exec("ALTER TABLE mq_topics MODIFY topic_name varchar(255) COLLATE utf8mb4_unicode_ci NOT NULL").Error)
	admin := dbmq.NewAdminClient(db)
	create := func(name string) error {
		return admin.CreateTopicIfNotExist(bg, dbmq.NewTopicRequest{Name: name, NumPartitions: 1})
	}
	var (
		invalid *dbmq.ErrInvalidTopic
		unknown *dbmq.ErrUnknownTopicOrPartition
	)
	require.ErrorAs(t, create("orders "), &invalid)
	require.NoError(t, db.Exec("INSERT INTO mq_topics (topic_name, partition_count, configs, created_at) VALUES ('orders ', 1, '{}', NOW())").Error)
	require.NoError(t, create("café"))
	require.NoError(t, create("a😀"))
	for _, name := range []string{"orders", "cafe", "a🎉"} {
		assert.ErrorAs(t, create(name), &invalid, name)
		send(t, newProducer(t, db), name, 1)
		assert.ErrorAs(t, admin.DeleteTopics(bg, []string{name}), &unknown, name)
	}
	var topics []string
	require.NoError(t, db.Raw("SELECT DISTINCT BINARY topic FROM mq_messages").Scan(&topics).Error)
	assert.ElementsMatch(t, []string{"orders ", "café", "a😀"}, topics, "须以实际的名称写入")
	for _, name := range []string{"orders ", "café", "CAFÉ", "a😀"} {
		assert.NoError(t, create(name), name)
		send(t, newProducer(t, db), name, 1)
	}
	desc, err := admin.DescribeTopics(bg, []string{"café", "CAFÉ"})
	require.NoError(t, err)
	assert.Equal(t, "café", desc["CAFÉ"].Name)
	_, err = admin.DescribeTopics(bg, []string{"cafe"})
	assert.ErrorAs(t, err, &unknown)
	assert.NoError(t, admin.DeleteTopics(bg, []string{"orders ", "CAFÉ", "a😀", "café"}), "重复的名称只删除一次")
	assert.Zero(t, countRows(t, db, "mq_topics"))
}

// 删除 Topic 期间，其他 Topic 的写入不得被阻塞；删除后不得残留。
func TestAdmin_DeleteTopicsLarge(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 2, nil)
	createTopic(t, db, "b", 1, nil)
	p := newProducer(t, db)
	for range 25 {
		ms := make([]dbmq.ProducerMessage, 200)
		for i := range ms {
			ms[i] = dbmq.ProducerMessage{Topic: "a", Value: []byte(`{}`)}
		}
		_, err := p.SendBatch(bg, ms...)
		require.NoError(t, err)
	}
	assignAll(t, db)
	kept := send(t, p, "b", 3)
	admin := dbmq.NewAdminClient(db)
	require.Error(t, admin.DeleteTopics(bg, []string{"a", "missing"}))
	require.Len(t, seqsOf(t, db, "a", 0), 2500, "有不存在的 Topic 时不得删除任何内容")

	require.NoError(t, admin.DeleteTopics(bg, []string{"a"}))
	for _, table := range []string{"mq_messages", "mq_message_batches"} {
		var topics []string
		require.NoError(t, db.Table(table).Pluck("topic", &topics).Error)
		assert.Len(t, topics, len(kept), table)
		assert.NotContains(t, topics, "a", table)
	}
}

// 多个分区一次提交：新旧代际、乱序与重复提交都只进不退。
func TestCommit_MultiPartition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	send(t, newProducer(t, db), "t", 30)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	defer c.Close()
	waitReady(t, c)
	ms := pollBatch(t, c, 30)
	last := map[uint]int64{}
	for _, m := range ms {
		last[m.Partition] = max(last[m.Partition], m.Seq)
	}
	c.Acknowledge(ms...)
	require.NoError(t, c.CommitSync(bg))
	require.Len(t, last, 3)
	for partition, seq := range last {
		assert.Equal(t, seq, committed(t, db, "g", "t", partition))
	}
	err := c.CommitMessage(bg, dbmq.ConsumerMessage{ID: ms[0].ID, Topic: "t", Partition: 0})
	assert.ErrorContains(t, err, "Seq is required", "没有 Seq 的提交不得静默忽略")
}

// 滞后进度查询的开销只取决于进度行数。曾因优化器不利用索引顺序，每行进度都扫描并排序整个分区。
func TestStaleProgress_ReadsOnlyIndexEnds(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 300)
	assignAll(t, db)
	require.NoError(t, db.Exec("UPDATE mq_message_batches SET created_at = DATE_SUB(NOW(), INTERVAL 10 DAY) ORDER BY id LIMIT 200").Error)
	seqs := seqsOf(t, db, "t", 0)
	for g := range 40 {
		require.NoError(t, commitAt(bg, consumerprogressrepo.New(db), fmt.Sprint(g), 1, types.PartitionInfo{Topic: "t"}, seqs[100+g*5]))
	}
	require.NoError(t, db.Exec("ANALYZE TABLE mq_message_batches, mq_messages, mq_consumer_group_progress").Error)

	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1) // 会话状态变量只统计当前连接
	reads := func() (n int64) {
		require.NoError(t, db.Raw("SELECT SUM(VARIABLE_VALUE) FROM performance_schema.session_status WHERE VARIABLE_NAME IN ('Handler_read_first', 'Handler_read_key', 'Handler_read_last', 'Handler_read_next', 'Handler_read_prev')").Scan(&n).Error)
		return n
	}
	before := reads()
	stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 5)
	require.NoError(t, err)
	used := reads() - before
	assert.Len(t, stale, 20)
	assert.IsDecreasing(t, lo.Map(stale, func(s query.StaleProgressDTO, _ int) int64 { return s.LagCount }))
	assert.Less(t, used, int64(1000), "读取的索引条目数")
}

// 时间相同的消息翻页时不得重复或遗漏。
func TestMessageList_StablePaging(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 60)
	require.NoError(t, db.Exec("UPDATE mq_messages SET created_at = NOW()").Error)
	seen := map[int64]bool{}
	for offset := int64(0); offset < 60; offset += 7 {
		page, err := query.NewMessageQuery(db).Search(bg, query.MessageSearchRequest{Topic: "t", Offset: offset, Limit: 7})
		require.NoError(t, err)
		for _, m := range page.Messages {
			assert.False(t, seen[m.ID], "消息 %d 重复", m.ID)
			seen[m.ID] = true
		}
	}
	assert.Len(t, seen, 60)
}

// 起止时间相同时，分页的顺序与内容仍须正确：MySQL 对 >= x AND <= x 不按要求倒序。
func TestMessageList_SameFromAndTo(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	send(t, newProducer(t, db), "t", 300)
	at := time.Now().Truncate(time.Second).Add(-time.Hour)
	require.NoError(t, db.Exec("UPDATE mq_messages SET created_at = ? + INTERVAL id % 40 SECOND", at).Error)
	x := at.Add(7 * time.Second)
	y := x.Add(300 * time.Nanosecond) // 驱动只保留到微秒，与 x 相同
	for partition := range uint(3) {
		search := func(offset int64, limit int) (ids []int64) {
			page, err := query.NewMessageQuery(db).Search(bg, query.MessageSearchRequest{Topic: "t", Partition: &partition, FromTime: &x, ToTime: &y, Offset: offset, Limit: limit})
			require.NoError(t, err)
			for _, m := range page.Messages {
				ids = append(ids, m.ID)
			}
			return ids
		}
		var want, got []int64
		require.NoError(t, db.Raw("SELECT id FROM mq_messages WHERE `partition` = ? AND id % 40 = 7 ORDER BY id DESC", partition).Scan(&want).Error)
		require.GreaterOrEqual(t, len(want), 2)
		for offset := range want {
			got = append(got, search(int64(offset), 1)...)
		}
		assert.Equal(t, want, got)
		assert.Equal(t, want, search(0, 100))
	}
}

// 读取消息表统计时出错，不得把修改过会话变量的连接留在使用方的连接池中。
func TestTableStats_RestoresSession(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	pool := openDB(t, dbName(t, db))
	t.Cleanup(func() { closeDB(pool) })
	sqlDB, err := pool.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	const expiry = "SELECT @@SESSION.information_schema_stats_expiry"
	var before, after int64
	require.NoError(t, pool.Raw(expiry).Scan(&before).Error)
	require.NotZero(t, before)
	require.NoError(t, pool.Callback().Row().Before("gorm:row").Register("fail", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "TABLE_ROWS") {
			_ = tx.AddError(errors.New("查询失败"))
		}
	}))
	_, err = query.NewClusterQuery(pool).GetMessageTableStats(bg)
	require.Error(t, err)
	require.NoError(t, pool.Raw(expiry).Scan(&after).Error)
	assert.Equal(t, before, after)
}

// 多个实例同时首次初始化同一个库，都必须成功。
func TestInitDB_Concurrent(t *testing.T) {
	t.Parallel()
	db := newEmptyDB(t)
	var wg sync.WaitGroup
	errs := make([]error, 6)
	for i := range errs {
		wg.Go(func() { errs[i] = dbmq.NewAdminClient(db).InitDB() })
	}
	wg.Wait()
	for _, err := range errs {
		assert.NoError(t, err)
	}
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 1)
	assignAll(t, db)
	assert.Len(t, seqsOf(t, db, "t", 0), 1)
}

// 生产者缓存了元数据后，Topic 被删除或以更少的分区重建，不得写入永远不会被消费的消息。
func TestProducer_TopicDeletedOrRecreated(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	admin := dbmq.NewAdminClient(db)
	createTopic(t, db, "t", 8, nil)
	createTopic(t, db, "other", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 8)
	send(t, p, "other", 1)
	count := func(topic string) (n int64) {
		require.NoError(t, db.Model(&messagerepo.MessagePO{}).Where("topic = ?", topic).Count(&n).Error)
		return n
	}

	require.NoError(t, admin.DeleteTopics(bg, []string{"t"}))
	_, err := p.SendBatch(bg, dbmq.ProducerMessage{Topic: "other", Value: []byte("1")}, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
	var unknown *dbmq.ErrUnknownTopicOrPartition
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, "t", unknown.Topic)
	assert.Zero(t, count("t"))
	assert.EqualValues(t, 1, count("other"), "整批须回滚")

	createTopic(t, db, "t", 8, nil)
	send(t, p, "t", 8)
	require.NoError(t, admin.DeleteTopics(bg, []string{"t"}))
	createTopic(t, db, "t", 2, nil)
	send(t, p, "t", 8)
	var bad int64
	require.NoError(t, db.Model(&messagerepo.MessagePO{}).Where("topic = 't' AND `partition` >= 2").Count(&bad).Error)
	assert.Zero(t, bad)
	assert.EqualValues(t, 8, count("t"))
}
