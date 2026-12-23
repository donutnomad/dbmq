package dbmq

import (
	"errors"
	"fmt"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestIsDuplicateKey(t *testing.T) {
	require.True(t, isDuplicateKey(fmt.Errorf("wrapped: %w", &mysqldriver.MySQLError{Number: 1062})))
	require.True(t, isDuplicateKey(gorm.ErrDuplicatedKey)) // TranslateError 开启时
	require.False(t, isDuplicateKey(&mysqldriver.MySQLError{Number: 1213}))
	require.False(t, isDuplicateKey(errors.New("other")))
}
