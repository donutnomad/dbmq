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

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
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
//
// 所有网络操作都在后台 goroutine 中进行：Subscribe 由消费者的主循环调用，Redis 不通时不能阻塞它，否则会耽误心跳。
// 订阅生效前后到达的通知可能丢失，因此每次生效都会唤醒一次等待者，由其重新检查。
type RedisNotifier struct {
	redis   redis.UniversalClient
	healthy atomic.Bool

	mu       sync.Mutex
	channels map[string]struct{} // 要订阅的频道
	changed  chan struct{}       // channels 变化时关闭并重建
	exited   chan struct{}       // 后台 goroutine 退出后关闭；未启动时为 nil

	notifyCh chan NotifyMessage
	waitCh   chan struct{} // 用于 Wait() 的 channel
	done     chan struct{}
	closed   atomic.Bool

	uncommittedAt atomic.Int64 // 最近一次收到 notifyUncommitted 的时间（Unix 纳秒）
}

const (
	// pubsubIdle 空闲多久后探测连接；探测后同样时间内仍无应答，则认为连接已失效
	pubsubIdle = 3 * time.Second
	// pubsubRetry 订阅失败或连接断开后的重连间隔
	pubsubRetry = 500 * time.Millisecond
	// notifierCloseTimeout Close 等待后台 goroutine 退出的时间上限。Redis 不通时，go-redis 可能长时间不返回
	notifierCloseTimeout = time.Second
)

// NewRedisNotifier 创建一个新的 RedisNotifier
func NewRedisNotifier(client redis.UniversalClient) *RedisNotifier {
	return &RedisNotifier{
		redis:    client,
		channels: make(map[string]struct{}),
		changed:  make(chan struct{}),
		notifyCh: make(chan NotifyMessage, 100),
		waitCh:   make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
}

// Subscribe 订阅指定分区的通知，在后台生效
func (n *RedisNotifier) Subscribe(partitions []types.PartitionInfo) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed.Load() {
		return fmt.Errorf("notifier is closed")
	}
	before := len(n.channels)
	for _, c := range partitionToChannels(partitions) {
		n.channels[c] = struct{}{}
	}
	n.channelsChanged(before)
	if n.exited == nil && len(n.channels) > 0 {
		n.exited = make(chan struct{})
		go n.run()
	}
	return nil
}

// Unsubscribe 取消订阅指定分区的通知，在后台生效
func (n *RedisNotifier) Unsubscribe(partitions []types.PartitionInfo) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	before := len(n.channels)
	for _, c := range partitionToChannels(partitions) {
		delete(n.channels, c)
	}
	n.channelsChanged(before)
	return nil
}

// channelsChanged 频道数量与之前不同时唤醒后台 goroutine，调用时须持有 mu
func (n *RedisNotifier) channelsChanged(before int) {
	if len(n.channels) != before {
		close(n.changed)
		n.changed = make(chan struct{})
	}
}

// run 按 channels 维持订阅，直到 Close
func (n *RedisNotifier) run() {
	defer close(n.exited)
	defer close(n.notifyCh)
	logged := false
	for {
		n.mu.Lock()
		channels, changed := lo.Keys(n.channels), n.changed
		n.mu.Unlock()

		var retry <-chan time.Time
		if len(channels) > 0 {
			err := n.receive(channels, changed)
			if n.healthy.Swap(false) {
				n.wake() // 此后收不到通知，等待者须改为定期检查
				logged = false
			}
			if err != nil && !logged { // 每次失效只记录一次
				logger.GetLogger().Warn("Redis 通知订阅失效，恢复之前新消息可能延迟数秒才被发现", "component", "notifier", "error", err)
				logged = true
			}
			retry = time.After(pubsubRetry)
		}
		select {
		case <-n.done:
			return
		case <-changed:
		case <-retry:
		}
	}
}

// receive 订阅频道并接收通知，直到连接失效、频道变化或 Close。
// 不使用 go-redis 的 PubSub.Channel：它只在 PING 写入失败时重连，对端断电或挂起而连接未断开时会一直收不到通知。
// 仅在连接失效时返回错误。
func (n *RedisNotifier) receive(channels []string, changed <-chan struct{}) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pubsub := n.redis.Subscribe(ctx, channels...)
	stop := make(chan struct{})
	go func() {
		select {
		case <-n.done:
		case <-changed:
		case <-stop:
		}
		cancel()
		_ = pubsub.Close() // 使阻塞中的 Receive 返回
	}()
	defer close(stop)

	confirmed, pinged := 0, false
	for {
		msg, err := pubsub.ReceiveTimeout(ctx, pubsubIdle)
		if err != nil {
			var netErr net.Error
			if ctx.Err() != nil {
				return nil
			}
			if pinged || !errors.As(err, &netErr) || !netErr.Timeout() || pubsub.Ping(ctx) != nil {
				return err
			}
			pinged = true
			continue
		}
		pinged = false
		switch m := msg.(type) {
		case *redis.Subscription:
			if confirmed++; confirmed == len(channels) {
				n.healthy.Store(true)
				n.wake()
			}
		case *redis.Pong:
			// Redis 按顺序应答，此时还未确认说明没有订阅：写 SUBSCRIBE 时连接恰好被重置，go-redis 会重连但不再订阅
			if confirmed < len(channels) {
				return errors.New("subscription was lost while reconnecting")
			}
		case *redis.Message:
			partition, err := channelToPartition(m.Channel)
			if err != nil {
				continue // 忽略无法解析的消息
			}
			if m.Payload == notifyUncommitted {
				n.uncommittedAt.Store(time.Now().UnixNano())
			}
			select {
			case n.notifyCh <- NotifyMessage{Partition: partition}:
			default:
				// channel 已满，丢弃消息
			}
			n.wake()
		}
	}
}

func (n *RedisNotifier) wake() {
	select {
	case n.waitCh <- struct{}{}:
	default:
	}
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

// UncommittedNotifiedAt 返回最近一次收到“消息已写入但事务尚未提交”通知的时间
func (n *RedisNotifier) UncommittedNotifiedAt() time.Time {
	return time.Unix(0, n.uncommittedAt.Load())
}

// Close 关闭 notifier
func (n *RedisNotifier) Close() error {
	if !n.closed.CompareAndSwap(false, true) {
		return nil // 已经关闭
	}
	close(n.done)

	n.mu.Lock()
	exited := n.exited
	n.mu.Unlock()
	if exited == nil {
		close(n.notifyCh)
		return nil
	}
	select {
	case <-exited:
		return nil
	case <-time.After(notifierCloseTimeout):
		return errors.New("redis is not responding, the subscription will be closed in the background")
	}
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

// 通知的内容
const (
	notifyCommitted   = "new_message"
	notifyUncommitted = "uncommitted" // 在使用方的事务中写入，提交后才可见
)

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
