package dbmq

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Redis 主机不通时，订阅与取消订阅不得阻塞消费者的主循环（会耽误心跳），关闭只等待有限的时间。
func TestRedisNotifier_Unreachable(t *testing.T) {
	hang := make(chan struct{})
	client := redis.NewClient(&redis.Options{Dialer: func(context.Context, string, string) (net.Conn, error) {
		<-hang
		return nil, errors.New("unreachable")
	}})
	defer client.Close()
	defer close(hang)

	n := NewRedisNotifier(client)
	start := time.Now()
	require.NoError(t, n.Subscribe([]types.PartitionInfo{{Topic: "t", Partition: 0}, {Topic: "t", Partition: 1}}))
	require.NoError(t, n.Unsubscribe([]types.PartitionInfo{{Topic: "t", Partition: 0}}))
	assert.Less(t, time.Since(start), 100*time.Millisecond)
	assert.False(t, n.IsHealthy())
	assert.Error(t, n.Close())
	assert.Less(t, time.Since(start), notifierCloseTimeout+time.Second)
	require.NoError(t, n.Close())
	assert.Error(t, n.Subscribe([]types.PartitionInfo{{Topic: "t", Partition: 0}}))
	require.NoError(t, NewRedisNotifier(nil).Close(), "从未订阅也能关闭")
}
