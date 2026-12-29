package dbmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/notify"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
)

// RedisNotifier 基于 Redis PubSub 的 Notifier 实现
type RedisNotifier = notify.Notifier

// pubsubIdle 空闲多久后探测连接；探测后同样时间内仍无应答，则认为连接已失效
const pubsubIdle = 3 * time.Second

// NewRedisNotifier 创建一个新的 RedisNotifier。
//
// 使用普通的 PUBLISH/SUBSCRIBE，Redis Cluster 会把消息广播到所有节点，因此无论订阅在哪个节点都能收到。
// 不使用 SPUBLISH/SSUBSCRIBE：一个消费者的多个分区位于不同 slot，而一条连接只能订阅同一节点上的分片频道；
// 且需先探测 Redis 版本，探测失败时发布端与订阅端可能选用不同的命令，通知从此失效。
func NewRedisNotifier(client redis.UniversalClient) *RedisNotifier {
	return notify.New(func(ctx context.Context, partitions []types.PartitionInfo, ready func(), notify func(types.PartitionInfo)) error {
		return receiveRedis(ctx, client, partitionToChannels(partitions), ready, notify)
	})
}

// receiveRedis 不使用 go-redis 的 PubSub.Channel：它只在 PING 写入失败时重连，对端断电或挂起而连接未断开时会一直收不到通知
func receiveRedis(ctx context.Context, client redis.UniversalClient, channels []string, ready func(), notify func(types.PartitionInfo)) error {
	pubsub := client.Subscribe(ctx, channels...)
	defer pubsub.Close()
	defer context.AfterFunc(ctx, func() { _ = pubsub.Close() })() // 使阻塞中的 Receive 返回

	confirmed, pinged := 0, false
	for {
		msg, err := pubsub.ReceiveTimeout(ctx, pubsubIdle)
		if err != nil {
			var netErr net.Error
			if ctx.Err() != nil || pinged || !errors.As(err, &netErr) || !netErr.Timeout() || pubsub.Ping(ctx) != nil {
				return err
			}
			pinged = true
			continue
		}
		pinged = false
		switch m := msg.(type) {
		case *redis.Subscription:
			if confirmed++; confirmed == len(channels) {
				ready()
			}
		case *redis.Pong:
			// Redis 按顺序应答，此时还未确认说明没有订阅：写 SUBSCRIBE 时连接恰好被重置，go-redis 会重连但不再订阅
			if confirmed < len(channels) {
				return errors.New("subscription was lost while reconnecting")
			}
		case *redis.Message:
			if partition, err := channelToPartition(m.Channel); err == nil { // 忽略无法解析的消息
				notify(partition)
			}
		}
	}
}

// notifyChannel 构造 Pub/Sub 通知频道名（协调器发布与消费者订阅共用，保证两端一致）
func notifyChannel(topic string, partition uint) string {
	return fmt.Sprintf("mq_notify:{%s:%d}", topic, partition)
}

// partitionToChannels 将分区列表转换为 Redis channel 名称列表
func partitionToChannels(partitions []types.PartitionInfo) []string {
	return lo.Map(partitions, func(p types.PartitionInfo, _ int) string {
		return notifyChannel(p.Topic, p.Partition)
	})
}

// channelToPartition 将 Redis channel 名称解析为分区信息
// 频道格式为 "mq_notify:{topic:partition}"，从 hash tag {} 内提取 topic 与 partition，
// 以最后一个冒号分隔（topic 自身可能包含冒号）。
func channelToPartition(channel string) (types.PartitionInfo, error) {
	const prefix = "mq_notify:{"
	if !strings.HasPrefix(channel, prefix) || !strings.HasSuffix(channel, "}") {
		return types.PartitionInfo{}, fmt.Errorf("invalid channel format: %s", channel)
	}
	inner := channel[len(prefix) : len(channel)-1] // topic:partition

	idx := strings.LastIndex(inner, ":")
	if idx <= 0 {
		// idx < 0: 缺少冒号分隔；idx == 0: topic 为空，均视为非法频道
		return types.PartitionInfo{}, fmt.Errorf("invalid channel format: %s", channel)
	}
	topic := inner[:idx]
	partition, err := strconv.ParseUint(inner[idx+1:], 10, 64)
	if err != nil {
		return types.PartitionInfo{}, fmt.Errorf("invalid partition in channel %s: %w", channel, err)
	}
	return types.PartitionInfo{Topic: topic, Partition: uint(partition)}, nil
}

// FakeNotifier 用于测试的 Notifier 实现
type FakeNotifier struct {
	mu           sync.Mutex
	notifyCh     chan types.PartitionInfo
	healthy      atomic.Bool
	closed       atomic.Bool
	subscribed   map[string]struct{}     // 已订阅的 channel 集合
	subscribes   [][]types.PartitionInfo // 记录所有订阅调用
	unsubscribes [][]types.PartitionInfo // 记录所有取消订阅调用
}

// NewFakeNotifier 创建一个新的 FakeNotifier
func NewFakeNotifier() *FakeNotifier {
	n := &FakeNotifier{
		notifyCh:   make(chan types.PartitionInfo, 100),
		subscribed: make(map[string]struct{}),
	}
	n.healthy.Store(true)
	return n
}

// Subscribe 记录订阅请求
func (n *FakeNotifier) Subscribe(partitions []types.PartitionInfo) error {
	if len(partitions) == 0 {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed.Load() {
		return fmt.Errorf("notifier is closed")
	}

	n.subscribes = append(n.subscribes, partitions)

	for _, p := range partitions {
		key := fmt.Sprintf("%s:%d", p.Topic, p.Partition)
		n.subscribed[key] = struct{}{}
	}

	return nil
}

// Unsubscribe 记录取消订阅请求
func (n *FakeNotifier) Unsubscribe(partitions []types.PartitionInfo) error {
	if len(partitions) == 0 {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed.Load() {
		return nil
	}

	n.unsubscribes = append(n.unsubscribes, partitions)

	for _, p := range partitions {
		key := fmt.Sprintf("%s:%d", p.Topic, p.Partition)
		delete(n.subscribed, key)
	}

	return nil
}

// NotifyCh 返回通知 channel
func (n *FakeNotifier) NotifyCh() <-chan types.PartitionInfo {
	return n.notifyCh
}

// Close 关闭 notifier
func (n *FakeNotifier) Close() error {
	if !n.closed.CompareAndSwap(false, true) {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	close(n.notifyCh)
	return nil
}

// IsHealthy 返回连接是否健康
func (n *FakeNotifier) IsHealthy() bool {
	return n.healthy.Load() && !n.closed.Load()
}

// Notify 手动触发通知（用于测试）
func (n *FakeNotifier) Notify(partition types.PartitionInfo) bool {
	if n.closed.Load() {
		return false
	}

	// 发送到 notifyCh
	select {
	case n.notifyCh <- partition:
		return true
	default:
		return false // channel 已满
	}
}

// SetHealthy 设置健康状态（用于测试）
func (n *FakeNotifier) SetHealthy(healthy bool) {
	n.healthy.Store(healthy)
}

// GetSubscribed 返回当前已订阅的分区列表（用于测试验证）
func (n *FakeNotifier) GetSubscribed() []types.PartitionInfo {
	n.mu.Lock()
	defer n.mu.Unlock()

	var result []types.PartitionInfo
	for key := range n.subscribed {
		var topic string
		var partition uint
		_, _ = fmt.Sscanf(key, "%255[^:]:%d", &topic, &partition)
		// 更可靠的解析方式
		for i := len(key) - 1; i >= 0; i-- {
			if key[i] == ':' {
				topic = key[:i]
				_, _ = fmt.Sscanf(key[i+1:], "%d", &partition)
				break
			}
		}
		result = append(result, types.PartitionInfo{Topic: topic, Partition: partition})
	}
	return result
}

// GetSubscribeCalls 返回所有订阅调用记录（用于测试验证）
func (n *FakeNotifier) GetSubscribeCalls() [][]types.PartitionInfo {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.subscribes
}

// GetUnsubscribeCalls 返回所有取消订阅调用记录（用于测试验证）
func (n *FakeNotifier) GetUnsubscribeCalls() [][]types.PartitionInfo {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.unsubscribes
}

// Reset 重置 FakeNotifier 状态（用于测试）
func (n *FakeNotifier) Reset() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.subscribed = make(map[string]struct{})
	n.subscribes = nil
	n.unsubscribes = nil
	n.healthy.Store(true)
}

// NewShardedRedis 原样返回 client。
//
// Deprecated: 通知已改用普通的 PUBLISH/SUBSCRIBE，在单机、Sentinel 与 Cluster 下均可工作，无需包装。
func NewShardedRedis(client redis.UniversalClient) redis.UniversalClient {
	return client
}
