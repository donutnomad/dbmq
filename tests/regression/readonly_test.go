//go:build integration

package regression

import (
	"context"
	"database/sql"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/donutnomad/dbmq"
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
