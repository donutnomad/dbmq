package interfaces

import (
	"database/sql/driver"
	"errors"
	"sync"
	"time"
	"weak"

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

// RetryBadSession 执行可以重做的 fn，返回 ErrBadSession 时丢弃连接池中这样的连接，再重试。
//
// 只报错是不够的：database/sql 优先使用最近归还的连接，连接池中只要有一条这样的连接，空闲的消费者就会每次都用到它，消费完全停住。
// 全局变量或 DSN 如此设置时，新建的连接也一样，仍返回错误。
func RetryBadSession(db *gorm.DB, fn func() error) error {
	err := fn()
	for i := 0; i < 2 && errors.Is(err, ErrBadSession) && dropBadConns(db); i++ { // 重试期间，使用方可能又归还了一条
		err = fn()
	}
	return err
}

var hopeless sync.Map // 新建的连接也符合 BadSession 的连接池 weak.Pointer[sql.DB] -> 发现的时间

// dropBadConns 逐条取出连接池中的空闲连接，断开符合 BadSession 的，直到取到正常的，返回能否重试。在使用方的事务中时不处理。
// 不能每次只断开一条：使用方并发执行过 SET SESSION 时有很多条，而各处失败后要等待数秒才重试
func dropBadConns(db *gorm.DB) bool {
	pool, ok := db.Statement.ConnPool.(txPool)
	if !ok {
		return false
	}
	key := weak.Make(pool.DB)
	if at, ok := hopeless.Load(key); ok && time.Since(at.(time.Time)) < time.Second { // 否则会不停地新建连接，耗尽本机端口
		return false
	}
	dropped := 0
	defer func() {
		if dropped > 0 {
			logger.GetLogger().Warn("丢弃了连接池中的连接", "count", dropped, "reason", ErrBadSession)
		}
	}()
	ctx, bad := db.Statement.Context, false
	for range pool.Stats().Idle + 4 { // 最后几条是新建的。只多取一条不够：连接池占满时，取到的是其他 goroutine 刚归还的
		conn, err := pool.Conn(ctx)
		if err != nil {
			return false
		}
		bad = false
		err = conn.QueryRowContext(ctx, "SELECT "+BadSession+NoSelectLimit).Scan(&bad)
		if bad {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			dropped++
		}
		_ = conn.Close()
		if err == nil && !bad {
			return true
		}
	}
	if bad {
		hopeless.Store(key, time.Now())
	}
	return false
}
