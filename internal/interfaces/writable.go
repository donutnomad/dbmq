package interfaces

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"time"
	"weak"
)

// ErrBadSession 会话设置会使消费者与编号器漏读消息：READ UNCOMMITTED 下会先读到较大的 seq；sql_select_limit 会截断查询结果而不报错
var ErrBadSession = errors.New("dbmq: database connections use transaction isolation READ-UNCOMMITTED or sql_select_limit, which would lose messages: " +
	"use READ-COMMITTED or REPEATABLE-READ, and add sql_select_limit=18446744073709551615 to the DSN if it is set globally")

// CheckSession 在启动时检查一次会话设置，返回 ErrBadSession 或查询的错误。运行中不再检查，不能用 SET SESSION 修改共用连接池的连接
func CheckSession(ctx context.Context, db DB) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var bad bool
	err := db.WithContext(ctx).Raw("SELECT @@transaction_isolation = 'READ-UNCOMMITTED' OR @@sql_select_limit < 18446744073709551615" + NoSelectLimit).Scan(&bad).Error
	if err == nil && bad {
		err = ErrBadSession
	}
	return err
}

// NoSelectLimit 加在语句末尾，使会话的 sql_select_limit 对它不起作用
const NoSelectLimit = " LIMIT 18446744073709551615"

// ErrReadOnly 连接的是只读实例
var ErrReadOnly = errors.New("dbmq: the database is read-only: connect to the primary, not to a replica or a read/write splitting endpoint")

var writable sync.Map // 已确认可写的 weak.Pointer[sql.DB]，使每个请求都新建 Producer 的用法不必每次查询

// Aurora 的从库用 innodb_read_only 表示
const readOnlyQuery = "SELECT @@GLOBAL.read_only OR @@GLOBAL.innodb_read_only"

// CheckWritable 在启动时检查连接的是否为主库，是只读实例时返回 ErrReadOnly。db 须来自 Plain。
//
// 查询失败时不返回错误：程序可能先于数据库启动，由之后的操作重试。在使用方的事务中不检查。
// 查不出没有设置只读的从库，以及恰好把本次查询发到主库的读写分离地址
func CheckWritable(db DB) error {
	if db == nil {
		return nil
	}
	pool, pooled := db.WithContext(context.Background()).Statement.ConnPool.(txPool)
	if pooled {
		if _, ok := writable.Load(weak.Make(pool.DB)); ok {
			return nil
		}
		// 可能是业务事务占满了连接池，并在其中新建 Producer：等待空闲连接只会等到超时，期间事务一直持有锁
		if s := pool.Stats(); s.MaxOpenConnections > 0 && s.InUse >= s.MaxOpenConnections {
			return nil
		}
	}
	err := ConfirmWritable(db)
	if errors.Is(err, ErrReadOnly) {
		return err
	}
	if err == nil && pooled {
		writable.Store(weak.Make(pool.DB), true)
	}
	return nil
}

// ConfirmWritable 同 CheckWritable，但每次都查询，并在查询失败时返回原因
func ConfirmWritable(db DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	session := db.WithContext(ctx)
	if InTransaction(session) {
		return nil
	}
	var readOnly bool
	pool, ok := session.Statement.ConnPool.(txPool)
	if !ok {
		if err := session.Raw(readOnlyQuery).Scan(&readOnly).Error; err != nil {
			return err
		}
		if readOnly {
			return ErrReadOnly
		}
		return nil
	}

	conn, err := pool.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.QueryRowContext(ctx, readOnlyQuery).Scan(&readOnly); err != nil {
		return err
	}
	if readOnly {
		// 丢弃该连接：切换主库后它可能仍连着旧主库，若留在连接池中，重试时会一直用它
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return ErrReadOnly
	}
	return nil
}
