//go:build integration

package regression

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// replicaPool 模拟只读实例：查询 read_only 时返回 readOnly
type replicaPool struct {
	*sql.DB
	readOnly *atomic.Bool
}

func (p replicaPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if p.readOnly.Load() {
		query = strings.ReplaceAll(query, "@@GLOBAL.read_only", "1")
	}
	return p.DB.QueryContext(ctx, query, args...)
}

func newReplica(t *testing.T, db *gorm.DB) (*gorm.DB, *atomic.Bool) {
	t.Helper()
	pool, err := db.DB()
	require.NoError(t, err)
	readOnly := new(atomic.Bool)
	readOnly.Store(true)
	replica, err := gorm.Open(mysql.New(mysql.Config{Conn: replicaPool{pool, readOnly}, SkipInitializeWithVersion: true}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return replica, readOnly
}

// 误连从库时必须在启动时报错：以前创建都成功，发送与心跳才不断失败；账号有 SUPER 权限时则会直接写入从库
func TestReadOnly_RejectedAtStartup(t *testing.T) {
	t.Parallel()
	db := newEmptyDB(t)
	replica, readOnly := newReplica(t, db)
	admin := dbmq.NewAdminClient(replica)

	require.ErrorIs(t, admin.InitDB(), dbmq.ErrReadOnly)
	require.ErrorIs(t, admin.MigrateToSeq(bg, true), dbmq.ErrReadOnly)
	require.ErrorIs(t, admin.RollbackFromSeq(bg, true), dbmq.ErrReadOnly)
	assert.False(t, tableExists(t, db, "mq_topics"))
	_, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: replica})
	require.ErrorIs(t, err, dbmq.ErrReadOnly)
	assert.Panics(t, func() { dbmq.MustNewProducer(dbmq.ProducerConfig{DB: replica}) })
	_, err = dbmq.NewConsumer(dbmq.ConsumerConfig{DB: replica, GroupID: "g"})
	require.ErrorIs(t, err, dbmq.ErrReadOnly)
	_, err = dbmq.NewConsumer(dbmq.ConsumerConfig{DB: dbOrTx{replica}, GroupID: "g"})
	require.ErrorIs(t, err, dbmq.ErrReadOnly, "使用方自定义的 DB 同样要检查")

	readOnly.Store(false) // 主库切换完成后重试即可
	_, err = dbmq.NewProducer(dbmq.ProducerConfig{DB: replica})
	require.NoError(t, err)
}

// 管理接口在只读实例上仍可监控；恢复可写后，不重启也能重发消息
func TestReadOnly_API(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 1)
	replica, readOnly := newReplica(t, db)
	call := newAPI(t, replica)

	assert.Equal(t, http.StatusOK, call("GET", "/topics", "", nil))
	resend := `{"messages":[{"topic":"t","messageId":1}]}`
	assert.Equal(t, http.StatusInternalServerError, call("POST", "/messages/resend", resend, nil))
	readOnly.Store(false)
	assert.Equal(t, http.StatusOK, call("POST", "/messages/resend", resend, nil))
	assert.EqualValues(t, 2, countRows(t, db, "mq_messages"))
}

// 数据库尚未就绪时，创建不得失败，由之后的操作重试
func TestReadOnly_DatabaseDown(t *testing.T) {
	t.Parallel()
	db, err := gorm.Open(mysql.New(mysql.Config{DSN: "root@tcp(127.0.0.1:1)/x", SkipInitializeWithVersion: true}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent), DisableAutomaticPing: true})
	require.NoError(t, err)
	_, err = dbmq.NewProducer(dbmq.ProducerConfig{DB: db})
	require.NoError(t, err)
	_, err = dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: "g"})
	require.NoError(t, err)
}

// 账号有 SUPER 权限时能写入只读实例：协调器在恢复可写之前不得选主和编号，否则会破坏主从一致
func TestReadOnly_Coordinator(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	replica, readOnly := newReplica(t, db)
	leaders := func() int64 { return countRows(t, db, "mq_coordinator_leader_lock") }

	stopped := newCoordinator(replica)
	stopped.Start()
	stopped.Stop()
	coord := newCoordinator(replica)
	coord.Start()
	coord.Start()
	defer coord.Stop()
	send(t, newProducer(t, db), "t", 1)
	time.Sleep(3 * time.Second)
	assert.Zero(t, leaders())
	assert.Zero(t, countRows(t, db, "mq_coordinator_leader_lock_members"))
	assert.Empty(t, seqsOf(t, db, "t", 0))

	readOnly.Store(false)
	require.Eventually(t, func() bool { return coord.IsLeader() && len(seqsOf(t, db, "t", 0)) == 1 }, 15*time.Second, 50*time.Millisecond)
	assert.False(t, stopped.IsLeader(), "已停止的不得再启动")
	assert.EqualValues(t, 1, countRows(t, db, "mq_coordinator_leader_lock_members"))
}

// demotedConnector 建立的第一个连接连着已降级为只读的旧主库，之后的连着新主库
type demotedConnector struct {
	driver.Connector
	dialed atomic.Int64
}

type demotedConn struct{ driver.Conn }

func (c demotedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	query = strings.ReplaceAll(query, "@@GLOBAL.read_only", "1")
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (c *demotedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if c.dialed.Add(1) == 1 && err == nil {
		return demotedConn{conn}, nil
	}
	return conn, err
}

// 切换主库后，连接池中的连接可能仍连着旧主库：重试时须重新建立连接，否则会一直报只读，协调器永远不启动
func TestReadOnly_StaleConnection(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	open := func() *gorm.DB {
		cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
		require.NoError(t, err)
		cfg.DBName, cfg.ParseTime, cfg.Loc = dbName(t, db), true, time.Local
		connector, err := mysqldriver.NewConnector(cfg)
		require.NoError(t, err)
		pool := sql.OpenDB(&demotedConnector{Connector: connector})
		t.Cleanup(func() { _ = pool.Close() })
		stale, err := gorm.Open(mysql.New(mysql.Config{Conn: pool, SkipInitializeWithVersion: true}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		require.NoError(t, err)
		return stale
	}

	stale := open()
	_, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: stale})
	require.ErrorIs(t, err, dbmq.ErrReadOnly)
	_, err = dbmq.NewProducer(dbmq.ProducerConfig{DB: stale})
	require.NoError(t, err)

	coord := newCoordinator(open())
	coord.Start()
	defer coord.Stop()
	require.Eventually(t, coord.IsLeader, 15*time.Second, 50*time.Millisecond)
}
