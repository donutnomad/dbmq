package interfaces

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"time"
	"weak"
)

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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	session := db.WithContext(ctx)
	if InTransaction(session) {
		return nil
	}
	var readOnly bool
	pool, ok := session.Statement.ConnPool.(txPool)
	if !ok {
		if err := session.Raw(readOnlyQuery).Scan(&readOnly).Error; err == nil && readOnly {
			return ErrReadOnly
		}
		return nil
	}

	key := weak.Make(pool.DB)
	if _, ok := writable.Load(key); ok {
		return nil
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return nil
	}
	defer conn.Close()
	if err := conn.QueryRowContext(ctx, readOnlyQuery).Scan(&readOnly); err != nil {
		return nil
	}
	if readOnly {
		// 丢弃该连接：切换主库后它可能仍连着旧主库，若留在连接池中，重试时会一直用它
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return ErrReadOnly
	}
	writable.Store(key, true)
	return nil
}
