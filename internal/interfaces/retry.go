package interfaces

import (
	"errors"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// RetryDeadlock 执行可以整体重做的写入，被数据库选为死锁的牺牲者时立即重试。
// db 在使用方的事务中时不重试：死锁已使整个事务回滚，此后的语句不再属于任何事务，会各自提交
func RetryDeadlock(db *gorm.DB, fn func() error) error {
	attempts := 5
	if InTransaction(db) {
		attempts = 1
	}
	for i := 1; ; i++ {
		err := fn()
		var mysqlErr *mysql.MySQLError
		if i == attempts || !errors.As(err, &mysqlErr) || mysqlErr.Number != 1213 {
			return err
		}
	}
}

// IsQueryTimeout 判断查询是否因超过 MAX_EXECUTION_TIME 而被数据库中止
func IsQueryTimeout(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 3024
}

// IsDuplicateKey 判断是否为主键或唯一键冲突；gorm 开启 TranslateError 时返回的是 gorm.ErrDuplicatedKey
func IsDuplicateKey(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.Is(err, gorm.ErrDuplicatedKey) || errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}
