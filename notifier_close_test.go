package dbmq

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// floodPubSub 持续产生通知
type floodPubSub struct{ ch chan *redis.Message }

func (floodPubSub) Subscribe(context.Context, ...string) error   { return nil }
func (floodPubSub) Unsubscribe(context.Context, ...string) error { return nil }
func (p floodPubSub) Channel() <-chan *redis.Message             { return p.ch }
func (floodPubSub) Close() error                                 { return nil }

// 关闭时恰有通知到达，不得向已关闭的 channel 写入（会使整个进程崩溃）。
func TestRedisNotifier_CloseWhileForwarding(t *testing.T) {
	ch := make(chan *redis.Message)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case ch <- &redis.Message{Channel: notifyChannel("t", 0)}:
				case <-stop:
					return
				}
			}
		})
	}
	for range 5000 {
		n := NewRedisNotifier(nil)
		n.pubsub = floodPubSub{ch}
		n.forwarding = make(chan struct{})
		go n.forwardMessages(n.pubsub, n.forwarding)
		<-n.notifyCh // 转发已开始
		require.NoError(t, n.Close())
		require.NoError(t, n.Close())
	}
	close(stop)
	wg.Wait()
	require.NoError(t, NewRedisNotifier(nil).Close(), "从未订阅也能关闭")
}

// hungNotifier 模拟 Redis 主机失联：重置请求不返回，也不理会 ctx
type hungNotifier struct {
	*FakeNotifier
	mu     sync.Mutex
	resets int
	hang   chan struct{}
}

func (n *hungNotifier) ResetMerge(context.Context, []types.PartitionInfo) error {
	n.mu.Lock()
	n.resets++
	n.mu.Unlock()
	<-n.hang
	return nil
}

func (n *hungNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.resets
}

// Redis 失联时不得拖慢消费：有积压时完全不访问 Redis；空闲时只有第一次等待受影响。
func TestConsumerActor_Poll_RedisHung(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
	defer actor.Stop()
	n := &hungNotifier{FakeNotifier: NewFakeNotifier(), hang: make(chan struct{})}
	defer close(n.hang)
	actor.notifier, actor.waiter, actor.customWaiter = n, n, false

	ctx := context.Background()
	poll := func() time.Duration {
		start := time.Now()
		_, err := actor.Poll(ctx, 20*time.Millisecond)
		require.NoError(t, err)
		return time.Since(start)
	}
	setHasNew := func(v bool) {
		mocks.message.mu.Lock()
		defer mocks.message.mu.Unlock()
		mocks.message.hasNew = v
	}

	setHasNew(true)
	poll()
	assert.Zero(t, n.count(), "有积压时不应访问 Redis")

	setHasNew(false)
	assert.Less(t, poll(), resetMergeTimeout+500*time.Millisecond)
	assert.Equal(t, 1, n.count())
	for range 5 {
		assert.Less(t, poll(), 500*time.Millisecond, "失败后应暂停重置")
	}
	assert.Equal(t, 1, n.count())
}
