package interfaces

import (
	"errors"
	"fmt"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestIsDuplicateKey(t *testing.T) {
	require.True(t, IsDuplicateKey(fmt.Errorf("wrapped: %w", &mysqldriver.MySQLError{Number: 1062})))
	require.True(t, IsDuplicateKey(gorm.ErrDuplicatedKey)) // TranslateError 开启时
	require.False(t, IsDuplicateKey(&mysqldriver.MySQLError{Number: 1213}))
	require.False(t, IsDuplicateKey(errors.New("other")))
}
