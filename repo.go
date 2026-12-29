package dbmq

import (
	"context"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/types"
)

// 消费者用到的仓储方法，说明见 internal/domain 中各 Repo。直接连接数据库时由各 mysqlRepo 实现，经由 dbmqserver 时由 dbmqclient 实现
type (
	consumerHeartbeatRepo interface {
		Get(ctx context.Context, groupID, consumerID string) (*heartbeat.Heartbeat, error)
		Register(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error
		Upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error
		MarkOffline(ctx context.Context, groupID, consumerID string) error
	}
	consumerProgressRepo interface {
		GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) (progress []*consumerprogress.Progress, serverID string, err error)
		Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset) (stale []types.PartitionInfo, err error)
		BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error
	}
	consumerMessageRepo interface {
		FetchBatch(ctx context.Context, serverID string, requests []message.FetchRequest) (messages []*message.Message, unread bool, err error)
		GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error)
	}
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
