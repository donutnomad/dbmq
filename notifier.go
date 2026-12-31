package dbmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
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
