//go:build integration

package regression

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type txKey struct{}

type gormDB = gorm.DB // 避免嵌入的字段名与方法 DB() 冲突

// dbOrTx 使用 ctx 中的事务，没有时使用连接池
type dbOrTx struct{ *gormDB }

func (d dbOrTx) WithContext(ctx context.Context) *gorm.DB {
	if tx, ok := ctx.Value(txKey{}).(*gorm.DB); ok {
		return tx.WithContext(ctx)
	}
	return d.gormDB.WithContext(ctx)
}

// 在使用方的事务中发送，元数据缓存期内 Topic 以更少的分区重建过：重试后成功，且不得阻塞其他生产者。
// 若以回滚到保存点撤销首次写入，REPEATABLE READ 下会锁住消息表的末尾，直到使用方的事务结束。
func TestProducer_TopicChangedInUserTransaction(t *testing.T) {
	t.Parallel()
	// 一批的批次由多条语句写入时，撤销不得有遗漏
	for name, c := range map[string]struct{ partitions, batchSize int }{"逐条发送": {2, 1}, "批量发送": {600, 600}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "other", 1, nil)
			createTopic(t, db, "t", c.partitions, nil)
			producer, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: dbOrTx{db}})
			require.NoError(t, err)
			batch := slices.Repeat([]dbmq.ProducerMessage{{Topic: "t", Value: []byte("1")}}, c.batchSize)
			_, err = producer.SendBatch(bg, batch...)
			require.NoError(t, err)
			require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(bg, []string{"t"}))
			createTopic(t, db, "t", c.partitions-1, nil)

			require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
				for range 3 {
					_, err := producer.SendBatch(context.WithValue(bg, txKey{}, tx), batch...)
					require.NoError(t, err)
				}
				ctx, cancel := context.WithTimeout(bg, 3*time.Second)
				defer cancel()
				_, err = newProducer(t, db).Send(ctx, dbmq.ProducerMessage{Topic: "other", Value: []byte("1")})
				assert.NoError(t, err, "其他生产者被阻塞")
				return nil
			}))
			var covered int64
			require.NoError(t, db.Raw("SELECT SUM(last_id - first_id + 1) FROM mq_message_batches WHERE topic = 't'").Scan(&covered).Error)
			assert.EqualValues(t, 3*c.batchSize, covered)
			assert.EqualValues(t, 3*c.batchSize, countRows(t, db.Where("topic = 't'"), "mq_messages"))
		})
	}
}

// 只有少数几个大消费组时，重新均衡不得锁住其他消费组的心跳，否则 Leader 此时断电会使所有消费组停顿约 15 秒。
func TestRebalance_LocksOnlyItsGroup(t *testing.T) {
	t.Parallel()
	const members = 100
	for name, assigned := range map[string]int{"更新分配": members, "清空分配": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			for _, group := range []string{"a", "b", "c"} {
				require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES (?, 1)", group).Error)
				for i := range members {
					require.NoError(t, db.Exec("INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, subscribed_topics, assigned_partitions, generation_id, last_heartbeat, offline)"+
						` VALUES (?, ?, '["t"]', '[{"topic":"t","partition":0}]', 1, NOW(3), FALSE)`, group, fmt.Sprintf("c%03d", i)).Error)
				}
			}
			require.NoError(t, db.Exec("ANALYZE TABLE mq_consumer_heartbeats").Error)
			others := db.Begin()
			require.NoError(t, others.Error)
			defer others.Rollback()
			require.NoError(t, others.Exec("UPDATE mq_consumer_heartbeats SET last_heartbeat = NOW(3) WHERE group_id = 'a' AND consumer_id = 'c000'").Error)
			require.NoError(t, others.Exec("UPDATE mq_consumer_heartbeats SET last_heartbeat = NOW(3) WHERE group_id = 'c' AND consumer_id = 'c099'").Error)

			assignments := make(map[string][]types.PartitionInfo)
			for i := range assigned {
				assignments[fmt.Sprintf("c%03d", i)] = []types.PartitionInfo{{Topic: "t", Partition: uint(i)}}
			}
			ctx, cancel := context.WithTimeout(bg, 5*time.Second)
			defer cancel()
			_, err := consumergrouprepo.New(db).IncrementAndUpdateAssignments(ctx, "b", assignments)
			assert.NoError(t, err, "被其他消费组的心跳阻塞")
		})
	}
}

// 事务的快照建立后，Topic 被其他会话删除：再创建时须真正创建，不能因快照中仍存在而报告成功。
func TestAdmin_CreateTopicWithStaleSnapshot(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		require.EqualValues(t, 1, countRows(t, tx, "mq_topics")) // 建立快照
		admin := dbmq.NewAdminClient(tx)
		require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(bg, []string{"t"}))
		require.NoError(t, admin.CreateTopicIfNotExist(bg, dbmq.NewTopicRequest{Name: "t", NumPartitions: 1}))
		_, err := newProducer(t, tx).Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead}))
	assert.EqualValues(t, 1, countRows(t, db, "mq_topics"))
	assert.EqualValues(t, 1, countRows(t, db, "mq_message_batches"))
}

// 在事务中发送到不存在的 Topic 后，其他会话须能立即创建它，之后在同一事务中重发须成功。
func TestProducer_CreateTopicAfterUnknownInUserTransaction(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(t *testing.T, db *gorm.DB) *gorm.DB{
		"往返1毫秒内": func(t *testing.T, db *gorm.DB) *gorm.DB { return db },
		"往返60毫秒": func(t *testing.T, db *gorm.DB) *gorm.DB { return openSlow(t, db, 30*time.Millisecond, 10<<20) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "other", 1, nil)
			require.NoError(t, open(t, db).Transaction(func(tx *gorm.DB) error {
				p := newProducer(t, tx)
				_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
				var unknown *dbmq.ErrUnknownTopicOrPartition
				require.ErrorAs(t, err, &unknown)
				ctx, cancel := context.WithTimeout(bg, 3*time.Second)
				defer cancel()
				require.NoError(t, dbmq.NewAdminClient(db).CreateTopic(ctx, dbmq.NewTopicRequest{Name: "t", NumPartitions: 1}))
				send(t, p, "t", 1)
				return nil
			}))
		})
	}
}

// 连接池已被使用方的事务占满时，在事务中发送到不存在的 Topic 须很快返回，不得久等空闲连接。
func TestProducer_UnknownTopicPoolExhausted(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	pool := openDB(t, dbName(t, db))
	t.Cleanup(func() { closeDB(pool) })
	sqlDB, err := pool.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	_ = pool.Transaction(func(tx *gorm.DB) error {
		start := time.Now()
		_, err := newProducer(t, tx).Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
		require.ErrorAs(t, err, new(*dbmq.ErrUnknownTopicOrPartition))
		assert.Less(t, time.Since(start), 700*time.Millisecond)
		return err
	})
}

// 事务的快照建立后，Topic 才创建或以其他分区数重建：在该事务中发送须成功，并使用当前的分区数。
func TestProducer_StaleSnapshot(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "rebuilt", 1, nil)
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		require.EqualValues(t, 1, countRows(t, tx, "mq_topics")) // 建立快照
		require.NoError(t, dbmq.NewAdminClient(db).DeleteTopics(bg, []string{"rebuilt"}))
		createTopic(t, db, "rebuilt", 8, nil)
		createTopic(t, db, "new", 1, nil)
		p := newProducer(t, tx)
		send(t, p, "new", 1)
		send(t, p, "rebuilt", 8)
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead}))
	assert.EqualValues(t, 1, messagesIn(t, db, "rebuilt", 7))
}

// 删除占大部分行的消费组时，不得等待或锁住其他消费组的心跳、进度与规则。
func TestDeleteGroup_LocksOnlyItsGroup(t *testing.T) {
	t.Parallel()
	for table, others := range map[string]string{ // 锁住其他消费组的行
		"mq_consumer_heartbeats":          "UPDATE mq_consumer_heartbeats SET generation_id = 2 WHERE group_id = ? AND consumer_id = 'c000'",
		"mq_consumer_group_progress":      "UPDATE mq_consumer_group_progress SET generation_id = 2 WHERE group_id = ? AND topic = 't' AND `partition` = 0",
		"mq_manual_partition_assignments": "UPDATE mq_manual_partition_assignments SET updated_at = NOW(3) WHERE group_id = ? AND consumer_id_pattern = 'x' AND topic = 't' AND `partition` = 0",
	} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			insert := func(group string, i int) {
				id := fmt.Sprintf("c%03d", i)
				require.NoError(t, db.Exec("INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, subscribed_topics, assigned_partitions, generation_id, last_heartbeat, offline) VALUES (?, ?, '[]', '[]', 1, NOW(3), TRUE)", group, id).Error)
				require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, generation_id) VALUES (?, 't', ?, 1)", group, i).Error)
				require.NoError(t, db.Exec("INSERT INTO mq_manual_partition_assignments (group_id, topic, `partition`, consumer_id_pattern) VALUES (?, 't', ?, 'x')", group, i).Error)
			}
			insert("a", 0)
			for i := range 200 {
				insert("b", i)
			}
			insert("c", 0)
			require.NoError(t, db.Exec("ANALYZE TABLE "+table).Error)
			tx := db.Begin()
			require.NoError(t, tx.Error)
			defer tx.Rollback()
			for _, group := range []string{"a", "c"} {
				require.NoError(t, tx.Exec(others, group).Error)
			}
			ctx, cancel := context.WithTimeout(bg, 4*time.Second)
			defer cancel()
			assert.NoError(t, consumergrouprepo.New(db).Delete(ctx, "b"), "被其他消费组阻塞")
		})
	}
}

// 会话开启 sql_safe_updates 时不允许全表扫描的写入。多个离线消费组消费过唯一的 Topic 时，删除该 Topic 不得因此报错。
func TestAdmin_DeleteTopicSafeUpdates(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	safe := openDB(t, dbName(t, db), "sql_safe_updates", "1")
	defer closeDB(safe)
	createTopic(t, db, "t", 1, nil)
	for i := range 20 {
		require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, generation_id) VALUES (?, 't', 0, 1)", fmt.Sprintf("g%d", i)).Error)
	}
	require.NoError(t, dbmq.NewAdminClient(safe).DeleteTopics(bg, []string{"t"}))
	assert.Zero(t, countRows(t, db, "mq_consumer_group_progress"))
}

// lockTables 使 tables 的写入一直等待，直到 unlock。reason 为"行锁"时锁住现有的行，如同之前的写入挂在提交阶段；
// 为"表锁"时如同全局读锁（FLUSH TABLES WITH READ LOCK），只作用于这些表
func lockTables(t *testing.T, db *gorm.DB, reason string, tables ...string) (unlock func()) {
	t.Helper()
	pool, err := db.DB()
	require.NoError(t, err)
	conn, err := pool.Conn(bg)
	require.NoError(t, err)
	exec := func(stmt string) {
		_, err := conn.ExecContext(bg, stmt)
		require.NoError(t, err)
	}
	if reason == "行锁" {
		exec("BEGIN")
		for _, table := range tables {
			exec("UPDATE " + table + " SET " + map[string]string{
				"mq_consumer_heartbeats":             "offline_at = NOW()",
				"mq_coordinator_leader_lock":         "version = version + 1",
				"mq_coordinator_leader_lock_members": "pid = pid + 1",
			}[table])
		}
	} else {
		exec("LOCK TABLES " + strings.Join(tables, " READ, ") + " READ")
	}
	return sync.OnceFunc(func() {
		_, _ = conn.ExecContext(bg, "ROLLBACK")
		_, _ = conn.ExecContext(bg, "UNLOCK TABLES")
		_ = conn.Close()
	})
}

// waiting 返回数据库中正在执行或等待、含有 text 的语句数
func waiting(t *testing.T, db *gorm.DB, text string) (n int) {
	t.Helper()
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM information_schema.processlist WHERE db = DATABASE() AND id <> CONNECTION_ID() AND info LIKE ?", "%"+text+"%").Scan(&n).Error)
	return n
}

// 写入被挂起时，心跳与选主的写入超时后仍在数据库中等待，不能每次重试都多出一条，否则会占满 max_connections；写入恢复后须很快恢复正常。
func TestBlockedWrites_DoNotPileUp(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"行锁", "表锁"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			coordinator := newCoordinatorTimeout(db, time.Minute)
			coordinator.Start()
			t.Cleanup(coordinator.Stop)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", HeartbeatOperationTimeout: 500 * time.Millisecond}, "t")
			waitReady(t, c)
			unlock := lockTables(t, db, reason, "mq_consumer_heartbeats", "mq_coordinator_leader_lock", "mq_coordinator_leader_lock_members")
			defer unlock()
			time.Sleep(13 * time.Second) // 选主每 5 秒一次，时限也是 5 秒
			assert.LessOrEqual(t, waiting(t, db, "INTO mq_consumer_heartbeats"), 1, "心跳")
			assert.LessOrEqual(t, waiting(t, db, "mq_consumer_heartbeats"), 3, "心跳及其检查")
			assert.LessOrEqual(t, waiting(t, db, "INTO mq_coordinator_leader_lock_members"), 1, "选主的成员")
			// 续约与重新抢锁是两种语句
			assert.LessOrEqual(t, waiting(t, db, "UPDATE mq_coordinator_leader_lock ")+waiting(t, db, "INTO mq_coordinator_leader_lock "), 1, "选主锁")

			unlock()
			unlocked := time.Now()
			require.Eventually(t, func() bool {
				var fresh int
				return db.Raw("SELECT COUNT(*) FROM mq_consumer_heartbeats WHERE last_heartbeat > NOW(3) - INTERVAL 400000 MICROSECOND").Scan(&fresh).Error == nil && fresh == 1
			}, 5*time.Second, 10*time.Millisecond)
			assert.Less(t, time.Since(unlocked), 2*time.Second)
			require.Eventually(t, coordinator.IsLeader, 15*time.Second, 50*time.Millisecond)
			send(t, newProducer(t, db), "t", 3)
			require.NoError(t, c.CommitMessages(bg, pollBatch(t, c, 3)...))
		})
	}
}

// 写入挂起往往是主库出了故障，而切换主库时已有的连接不一定会断开（如修改 DNS）：仍被锁住时须更换连接，否则会一直留在旧主库上
func TestBlockedWrites_ChangeConnection(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"行锁", "表锁"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			var name string
			require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&name).Error)
			one := openDB(t, name)
			t.Cleanup(func() { closeDB(one) })
			pool, err := one.DB()
			require.NoError(t, err)
			pool.SetMaxOpenConns(1)
			connection := func() (id int64) {
				require.NoError(t, one.Raw("SELECT CONNECTION_ID()").Scan(&id).Error)
				return id
			}
			heartbeats := heartbeatrepo.New(one)
			require.NoError(t, heartbeats.Upsert(bg, "g", "c", []string{"t"}))
			unlock := lockTables(t, db, reason, "mq_consumer_heartbeats")
			defer unlock()
			for range 3 {
				before := connection()
				ctx, cancel := context.WithTimeout(bg, 1200*time.Millisecond)
				require.Error(t, heartbeats.Upsert(ctx, "g", "c", []string{"t"}))
				cancel()
				assert.NotEqual(t, before, connection())
			}
			unlock()
			require.NoError(t, heartbeats.Upsert(bg, "g", "c", []string{"t"}))
		})
	}
}

// slowConn 发出的语句中含有 text 的，排队 delay 后才由数据库执行，不受客户端断开连接的影响
type slowConn struct {
	net.Conn
	text  []byte
	delay time.Duration
}

func (c *slowConn) Write(b []byte) (int, error) {
	if !bytes.Contains(b, c.text) {
		return c.Conn.Write(b)
	}
	query := bytes.Clone(b)
	time.AfterFunc(c.delay, func() { _, _ = c.Conn.Write(query) })
	return len(b), nil
}

func (c *slowConn) Close() error {
	time.AfterFunc(2*c.delay, func() { _ = c.Conn.Close() })
	return c.Conn.SetReadDeadline(time.Now())
}

// 数据库过载，每条语句都要排队，超时之后才执行：心跳须照常更新，不能因上一次超时就一直只检查行有没有被锁住，否则在线的消费者会被判为离线。
func TestBlockedWrites_Overloaded(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.InterpolateParams = dbName(t, db), true, true
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &slowConn{Conn: conn, text: []byte("mq_consumer_heartbeats"), delay: 600 * time.Millisecond}, nil
	}
	connector, err := mysqldriver.NewConnector(cfg)
	require.NoError(t, err)
	pool := sql.OpenDB(connector)
	defer pool.Close()
	slow, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)

	heartbeats := heartbeatrepo.New(slow)
	updated := make(map[string]bool)
	for range 6 {
		ctx, cancel := context.WithTimeout(bg, 300*time.Millisecond)
		require.Error(t, heartbeats.Upsert(ctx, "g", "c", []string{"t"}))
		cancel()
		time.Sleep(500 * time.Millisecond)
		var last string
		require.NoError(t, db.Raw("SELECT CAST(last_heartbeat AS CHAR) FROM mq_consumer_heartbeats").Scan(&last).Error)
		updated[last] = true
	}
	assert.GreaterOrEqual(t, len(updated), 3)
}

// 等待全局读锁或 DDL 时，ctx 到期后语句不得继续留在数据库中等待：lock_wait_timeout 默认长达一年
func TestBlockedWrites_EndWithContext(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 1)
	assignAll(t, db)
	send(t, newProducer(t, db), "t", 1)
	p := types.PartitionInfo{Topic: "t"}
	progress := consumerprogressrepo.New(db)
	require.NoError(t, progress.CommitOffset(bg, "g", 1, p, 1))
	_, server, err := progress.GetCommittedOffsets(bg, "g", []types.PartitionInfo{p})
	require.NoError(t, err)
	lagging, normal := messagerepo.New(db), messagerepo.New(db) // 首次按 purge 滞后处理
	_, err = normal.AssignSeqs(bg, 100)
	require.NoError(t, err)
	send(t, newProducer(t, db), "t", 1)
	defer lockTables(t, db, "表锁", "mq_message_sequence", "mq_consumer_group_progress", "mq_message_batches")()
	for _, write := range []func(ctx context.Context) error{
		func(ctx context.Context) error {
			_, err := progress.Commit(ctx, "g", 1, server, map[types.PartitionInfo]consumerprogress.Offset{p: {Seq: 5}}, false)
			return err
		},
		func(ctx context.Context) error { _, err := lagging.AssignSeqs(ctx, 100); return err },
		func(ctx context.Context) error { _, err := normal.AssignSeqs(ctx, 100); return err },
	} {
		ctx, cancel := context.WithTimeout(bg, 800*time.Millisecond)
		require.Error(t, write(ctx))
		cancel()
	}
	time.Sleep(1500 * time.Millisecond)
	assert.Zero(t, waiting(t, db, "mq_consumer_group_progress"))
	assert.Zero(t, waiting(t, db, "mq_message_sequence"))
}
