package dbmqapi

import (
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// 没有赋值的 *gorm.DB 变量作为接口与 nil 比较并不相等，须在创建时报错，否则每个请求都因空指针失败
func TestNewServer_RequiresDB(t *testing.T) {
	var unset *gorm.DB
	for _, config := range []ServerConfig{{}, {DB: unset}} {
		_, err := NewServer(config)
		require.Error(t, err)
	}
}
