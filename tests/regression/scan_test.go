//go:build integration

package regression

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// rowConnector 在每读到一行之后、扫描这一行之前调用 onRow
type rowConnector struct {
	driver.Connector
	onRow func(query string)
}

func (c rowConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	return rowConn{conn, c.onRow}, err
}

type rowConn struct {
	driver.Conn
	onRow func(query string)
}

func (c rowConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return hookedRows{rows, func() { c.onRow(query) }}, nil
}

type hookedRows struct {
	driver.Rows
	onRow func()
}

func (r hookedRows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if err == nil {
		r.onRow()
	}
	return err
}

// 读取某行消息时 ctx 到期：gorm 会在该行中填入其他查询留下的值，不得用来取下标，否则整个进程崩溃
func TestFetch_CanceledWhileScanning(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 3)
	assignAll(t, db)

	var (
		cancel context.CancelFunc
		n      int
	)
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Loc, cfg.InterpolateParams = dbName(t, db), true, time.Local, true
	connector, err := mysqldriver.NewConnector(cfg)
	require.NoError(t, err)
	pool := sql.OpenDB(rowConnector{connector, func(query string) {
		if !strings.Contains(query, "m.*") {
			return
		}
		if n++; n != 2 { // 第一行没有这个问题
			return
		}
		cancel()
		time.Sleep(5 * time.Millisecond) // 等待 database/sql 开始关闭 rows
		var other []struct{ Idx int }    // 分区更多的其他消费者
		require.NoError(t, db.Raw("SELECT 7 AS idx UNION ALL SELECT 7").Scan(&other).Error)
	}})
	t.Cleanup(func() { _ = pool.Close() })
	hooked, err := gorm.Open(mysql.New(mysql.Config{Conn: pool, SkipInitializeWithVersion: true}), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)

	repo := messagerepo.New(hooked)
	for range 20 { // 不一定每次都取到另一个查询留下的值
		ctx, stop := context.WithCancel(bg)
		cancel, n = stop, 0
		_, _, err := repo.FetchBatch(ctx, "", nil, []message.FetchRequest{{Topic: "t", Limit: 10}})
		stop()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 2, n)
	}
}
