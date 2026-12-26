package dbmq

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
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

// flakyNotifier 首次重置失败，之后恢复正常
type flakyNotifier struct {
	*FakeNotifier
	resets atomic.Int32
}

func (n *flakyNotifier) ResetMerge(context.Context, []types.PartitionInfo) error {
	if n.resets.Add(1) == 1 {
		return errors.New("redis unavailable")
	}
	return nil
}

// 重置合并状态失败后，生产者的通知会一直被合并掉。暂停期结束时须醒来检查，不能等满 timeout。
func TestConsumerActor_Poll_WakesAfterResetCooldown(t *testing.T) {
	t.Parallel()
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
	defer actor.Stop()
	n := &flakyNotifier{FakeNotifier: NewFakeNotifier()}
	actor.notifier, actor.waiter, actor.customWaiter = n, n, false

	time.AfterFunc(200*time.Millisecond, func() { // 开始等待之后到达的消息，没有通知
		mocks.message.mu.Lock()
		defer mocks.message.mu.Unlock()
		mocks.message.hasNew = true
		mocks.message.fetchedMessages = []*message.Message{{ID: 1, Seq: 1, Topic: "test-topic", Partition: 0}}
	})
	start := time.Now()
	messages, err := actor.Poll(context.Background(), time.Minute)
	require.NoError(t, err)
	assert.Len(t, messages, 1)
	assert.Less(t, time.Since(start), resetMergeCooldown+time.Second)
}

// slowNotifier 模拟应答慢的 Redis：重置请求在 block 关闭或 ctx 到期时才返回
type slowNotifier struct {
	*FakeNotifier
	resets atomic.Int32
	block  chan struct{}
}

func (n *slowNotifier) ResetMerge(ctx context.Context, _ []types.PartitionInfo) error {
	n.resets.Add(1)
	select {
	case <-n.block:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 调用者的 ctx 恰好在重置合并状态时到期，不代表 Redis 不可用，下一次 Poll 仍须重置，否则之后的通知会被合并掉。
func TestConsumerActor_Poll_CtxExpiresDuringReset(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
	defer actor.Stop()
	n := &slowNotifier{FakeNotifier: NewFakeNotifier(), block: make(chan struct{})}
	actor.notifier, actor.waiter, actor.customWaiter = n, n, false

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := actor.Poll(ctx, time.Minute)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 1, n.resets.Load())

	close(n.block)
	_, err = actor.Poll(context.Background(), 20*time.Millisecond)
	require.NoError(t, err)
	assert.EqualValues(t, 2, n.resets.Load())
}

// Redis 挂起，而每次 Poll 的 ctx 都比 resetMergeTimeout 更早结束时，未提交的消息仍须重新投递。
func TestConsumerActor_Poll_RedisHungShortCtx(t *testing.T) {
	for name, limit := range map[string]func(time.Duration) (context.Context, context.CancelFunc){
		"到期": func(d time.Duration) (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), d)
		},
		"取消": func(d time.Duration) (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(d, cancel)
			return ctx, cancel
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			mocks := newMockConsumerRepos()
			actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
			defer actor.Stop()
			partitions := []types.PartitionInfo{{Topic: "test-topic", Partition: 0}, {Topic: "test-topic", Partition: 1}}
			mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 2, AssignedPartitions: partitions})
			cmd := NewRebalanceCmd(context.Background(), 2, partitions)
			result, err := sendCmd(actor, cmd, cmd.ResultChan())
			require.NoError(t, errors.Join(err, result))
			n := &hungNotifier{FakeNotifier: NewFakeNotifier(), hang: make(chan struct{})}
			defer close(n.hang)
			actor.notifier, actor.waiter, actor.customWaiter = n, n, false

			setHasNew := func(v bool) {
				mocks.message.mu.Lock()
				defer mocks.message.mu.Unlock()
				mocks.message.hasNew = v
			}
			mocks.message.mu.Lock()
			mocks.message.fetchedMessages = []*message.Message{{ID: 1, Seq: 1, Topic: "test-topic", Partition: 0}}
			mocks.message.mu.Unlock()
			setHasNew(true)
			first, err := actor.Poll(context.Background(), 20*time.Millisecond)
			require.NoError(t, err)
			require.Len(t, first, 1)

			setHasNew(false) // 分区 1 没有消息，每次等待之前都要重置；分区 0 的消息处理失败，等待重投
			for start := time.Now(); ; {
				ctx, cancel := limit(100 * time.Millisecond)
				again, _ := actor.Poll(ctx, 20*time.Millisecond)
				cancel()
				if len(again) > 0 {
					break
				}
				require.Less(t, time.Since(start), resetMergeTimeout+2*time.Second, "消息一直没有重新投递")
			}
		})
	}
}
