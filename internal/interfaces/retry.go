package interfaces

import (
	"errors"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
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
