package dbmq

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
)

// NotifyMessage 表示从 Notifier 接收到的通知消息
type NotifyMessage struct {
	Partition types.PartitionInfo
}

// NoopWaiter 空实现，仅基于超时等待
type NoopWaiter struct{}

func (NoopWaiter) Wait(ctx context.Context, timeout time.Duration) <-chan struct{} {
	ch := make(chan struct{}, 1)
	go func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		select {
		case ch <- struct{}{}:
		default:
		}
		close(ch)
	}()
	return ch
}

// RedisNotifier 基于 Redis PubSub 的 Notifier 实现
//
// 使用普通的 PUBLISH/SUBSCRIBE，Redis Cluster 会把消息广播到所有节点，因此无论订阅在哪个节点都能收到。
// 不使用 SPUBLISH/SSUBSCRIBE：一个消费者的多个分区位于不同 slot，而一条连接只能订阅同一节点上的分片频道；
// 且需先探测 Redis 版本，探测失败时发布端与订阅端可能选用不同的命令，通知从此失效。
type RedisNotifier struct {
	redis   redis.UniversalClient
	pubsub  *redis.PubSub
	healthy atomic.Bool

	mu       sync.Mutex
	notifyCh chan NotifyMessage
	waitCh   chan struct{} // 用于 Wait() 的 channel
	done     chan struct{}
	closed   atomic.Bool

	forwarding chan struct{} // 转发 goroutine 退出后关闭；未启动时为 nil

	// 用于跟踪最后活动时间
	lastActivity atomic.Int64
}

// NewRedisNotifier 创建一个新的 RedisNotifier
func NewRedisNotifier(client redis.UniversalClient) *RedisNotifier {
	n := &RedisNotifier{
		redis:    client,
		notifyCh: make(chan NotifyMessage, 100),
		waitCh:   make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	n.healthy.Store(false)
	n.lastActivity.Store(time.Now().Unix())
	return n
}

// Subscribe 订阅指定分区的通知
func (n *RedisNotifier) Subscribe(partitions []types.PartitionInfo) error {
	if len(partitions) == 0 {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed.Load() {
		return fmt.Errorf("notifier is closed")
	}

	// 如果 pubsub 未初始化，先初始化
	if n.pubsub == nil {
		n.pubsub = n.redis.Subscribe(context.Background())
		n.healthy.Store(true)
		n.lastActivity.Store(time.Now().Unix())

		// 启动消息转发 goroutine
		n.forwarding = make(chan struct{})
		go n.forwardMessages(n.pubsub.Channel(), n.forwarding)
	}

	channels := partitionToChannels(partitions)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := n.pubsub.Subscribe(ctx, channels...); err != nil {
		n.healthy.Store(false)
		return fmt.Errorf("failed to subscribe: %w", err)
	}

	n.healthy.Store(true)
	n.lastActivity.Store(time.Now().Unix())
	return nil
}

// Unsubscribe 取消订阅指定分区的通知
func (n *RedisNotifier) Unsubscribe(partitions []types.PartitionInfo) error {
	if len(partitions) == 0 {
		return nil
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.pubsub == nil || !n.healthy.Load() {
		return nil
	}

	channels := partitionToChannels(partitions)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := n.pubsub.Unsubscribe(ctx, channels...); err != nil {
		n.healthy.Store(false)
		return fmt.Errorf("failed to unsubscribe: %w", err)
	}

	n.lastActivity.Store(time.Now().Unix())
	return nil
}

// ResetMerge 删除生产者侧的通知去重键，使下一条消息重新发布通知
func (n *RedisNotifier) ResetMerge(ctx context.Context, partitions []types.PartitionInfo) error {
	if len(partitions) == 0 {
		return nil
	}
	// 逐键 DEL：集群下各键位于不同 slot
	_, err := n.redis.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, p := range partitions {
			pipe.Del(ctx, notifyStateKey(p.Topic, p.Partition))
		}
		return nil
	})
	return err
}

// NotifyCh 返回通知 channel
func (n *RedisNotifier) NotifyCh() <-chan NotifyMessage {
	return n.notifyCh
}

// Close 关闭 notifier
func (n *RedisNotifier) Close() error {
	if !n.closed.CompareAndSwap(false, true) {
		return nil // 已经关闭
	}

	close(n.done)

	n.mu.Lock()
	defer n.mu.Unlock()

	n.healthy.Store(false)

	var err error
	if n.pubsub != nil {
		err = n.pubsub.Close()
		n.pubsub = nil
	}
	if n.forwarding != nil {
		<-n.forwarding // 转发 goroutine 可能正在写入 notifyCh，必须等它退出后才能关闭
	}
	close(n.notifyCh)
	return err
}

// IsHealthy 返回连接是否健康
func (n *RedisNotifier) IsHealthy() bool {
	return n.healthy.Load() && !n.closed.Load()
}

// Wait 等待通知到达或超时
// 返回的 channel 在有通知、超时或 ctx 取消时会收到信号
func (n *RedisNotifier) Wait(ctx context.Context, timeout time.Duration) <-chan struct{} {
	ch := make(chan struct{}, 1)

	go func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-n.done:
		case <-timer.C:
		case <-n.waitCh:
		}

		select {
		case ch <- struct{}{}:
		default:
		}
		close(ch)
	}()

	return ch
}

// forwardMessages 将 Redis 消息转发到 notifyCh 和 waitCh
func (n *RedisNotifier) forwardMessages(ch <-chan *redis.Message, exited chan<- struct{}) {
	defer close(exited)

	for {
		select {
		case <-n.done:
			return
		case msg, ok := <-ch:
			if !ok {
				n.healthy.Store(false)
				return
			}

			partition, err := channelToPartition(msg.Channel)
			if err != nil {
				continue // 忽略无法解析的消息
			}

			n.lastActivity.Store(time.Now().Unix())

			// 发送到 notifyCh
			select {
			case n.notifyCh <- NotifyMessage{Partition: partition}:
			default:
				// channel 已满，丢弃消息
			}

			// 发送到 waitCh
			select {
			case n.waitCh <- struct{}{}:
			default:
				// channel 已满
			}
		}
	}
}

// notifyKeySlot 构造用于 Redis Cluster hash tag 的内容，使同一 topic/partition
// 的状态键与通知频道 hash 到同一个 slot。go-redis 仅取 {} 内的内容计算 slot。
func notifyKeySlot(topic string, partition uint) string {
	return fmt.Sprintf("{%s:%d}", topic, partition)
}

// notifyStateKey 构造通知去重状态键（生产者侧 Lua 脚本使用）
func notifyStateKey(topic string, partition uint) string {
	return "mq_notify_state:" + notifyKeySlot(topic, partition)
}

// notifyChannel 构造 Pub/Sub 通知频道名（生产者发布与消费者订阅共用，保证两端一致）
func notifyChannel(topic string, partition uint) string {
	return "mq_notify:" + notifyKeySlot(topic, partition)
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
	notifyCh     chan NotifyMessage
	waitCh       chan struct{} // 用于 Wait() 的 channel
	healthy      atomic.Bool
	closed       atomic.Bool
	subscribed   map[string]struct{}     // 已订阅的 channel 集合
	subscribes   [][]types.PartitionInfo // 记录所有订阅调用
	unsubscribes [][]types.PartitionInfo // 记录所有取消订阅调用
}

// NewFakeNotifier 创建一个新的 FakeNotifier
func NewFakeNotifier() *FakeNotifier {
	n := &FakeNotifier{
		notifyCh:   make(chan NotifyMessage, 100),
		waitCh:     make(chan struct{}, 1),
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
func (n *FakeNotifier) NotifyCh() <-chan NotifyMessage {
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

// Wait 等待通知到达或超时
// 返回的 channel 在有通知、超时或 ctx 取消时会收到信号
func (n *FakeNotifier) Wait(ctx context.Context, timeout time.Duration) <-chan struct{} {
	ch := make(chan struct{}, 1)

	go func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-n.waitCh:
		}

		select {
		case ch <- struct{}{}:
		default:
		}
		close(ch)
	}()

	return ch
}

// Notify 手动触发通知（用于测试）
func (n *FakeNotifier) Notify(partition types.PartitionInfo) bool {
	if n.closed.Load() {
		return false
	}

	// 发送到 waitCh（非阻塞）
	select {
	case n.waitCh <- struct{}{}:
	default:
		// channel 已满，忽略
	}

	// 发送到 notifyCh
	select {
	case n.notifyCh <- NotifyMessage{Partition: partition}:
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
