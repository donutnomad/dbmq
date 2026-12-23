package interfaces

import (
	"errors"

	"github.com/go-sql-driver/mysql"
)

// RetryDeadlock 执行可以整体重做的写入，被数据库选为死锁的牺牲者时立即重试
func RetryDeadlock(fn func() error) error {
	const attempts = 5
	for i := 1; ; i++ {
		err := fn()
		var mysqlErr *mysql.MySQLError
		if i == attempts || !errors.As(err, &mysqlErr) || mysqlErr.Number != 1213 {
			return err
		}
	}
}
