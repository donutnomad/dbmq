package dbmq

import (
	"github.com/donutnomad/dbmq/internal/types"
)

// Notifier 抽象消息通知接口
// 用于将 Redis PubSub 等通知机制与消费者解耦，便于测试
type Notifier interface {
	// Subscribe 订阅分区通知
	Subscribe(partitions []types.PartitionInfo) error
	// Unsubscribe 取消订阅
	Unsubscribe(partitions []types.PartitionInfo) error
	// NotifyCh 返回收到通知的分区；零值表示订阅刚生效或失效，期间的通知可能丢失
	NotifyCh() <-chan types.PartitionInfo
	// Close 关闭 notifier
	Close() error
	// IsHealthy 返回连接是否健康
	IsHealthy() bool
}
