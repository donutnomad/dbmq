package interfaces

import (
	"database/sql/driver"
	"errors"

	"github.com/donutnomad/dbmq/logger"
	"gorm.io/gorm"
)

// BadSession 是判断当前连接会不会漏读的 SQL 条件，有以下会话设置时为真：
//   - READ UNCOMMITTED：编号执行到一半时，会先读到较大的 seq 或已推进的计数器，较小的 seq 会被永久越过；
//     编号器会给未提交的批次编号；业务事务中尚未提交的进度会被当作已确认
//   - sql_select_limit：查询结果被截断而不报错，没有返回的消息会被当作不存在
//
// 连接在使用期间也可能变化，如使用方在共用的连接池中执行过 SET SESSION，或全局变量修改后新建了连接，因此须由每条语句自行核对。
const BadSession = "(@@transaction_isolation = 'READ-UNCOMMITTED' OR @@sql_select_limit < 18446744073709551615)"

// NoSelectLimit 加在语句末尾，使会话的 sql_select_limit 对它不起作用。没有它的话，核对结果本身也可能被截去
const NoSelectLimit = " LIMIT 18446744073709551615"

// ErrBadSession 连接符合 BadSession
var ErrBadSession = errors.New("a database connection uses transaction isolation READ-UNCOMMITTED or sql_select_limit, which would lose messages: " +
	"use READ-COMMITTED or REPEATABLE-READ, add sql_select_limit=18446744073709551615 to the DSN if it is set globally, and do not change them with SET SESSION on a shared connection pool")

// RetryBadSession 执行可以重做的 fn，返回 ErrBadSession 时断开该连接，再执行一次。
//
// 只报错是不够的：database/sql 优先使用最近归还的连接，连接池中只要有一条这样的连接，空闲的消费者就会每次都用到它，消费完全停住。
// 全局变量或 DSN 如此设置时，新建的连接也一样，仍返回错误。
func RetryBadSession(db *gorm.DB, fn func() error) error {
	err := fn()
	if errors.Is(err, ErrBadSession) && dropBadConn(db) {
		err = fn()
	}
	return err
}

// dropBadConn 取出连接池中的下一条连接，符合 BadSession 时断开它。在使用方的事务中时不处理
func dropBadConn(db *gorm.DB) (bad bool) {
	pool, ok := db.Statement.ConnPool.(txPool)
	if !ok {
		return false
	}
	ctx := db.Statement.Context
	conn, err := pool.Conn(ctx)
	if err != nil {
		return false
	}
	defer conn.Close()
	if err := conn.QueryRowContext(ctx, "SELECT "+BadSession+NoSelectLimit).Scan(&bad); err != nil || !bad {
		return false
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	logger.GetLogger().Warn("丢弃了连接池中的一条连接", "reason", ErrBadSession)
	return true
}
