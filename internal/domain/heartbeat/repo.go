package heartbeat

import (
	"context"
	"time"
)

// Repo 消费者心跳仓储接口
type Repo interface {
	// Get 获取单个消费者的心跳记录
	Get(ctx context.Context, groupID, consumerID string) (*Heartbeat, error)
	// Register 首次写入心跳。沿用同一 ClientID 此前的分配，已被收回的则重置代际，使协调器重新分配：
	// 该代际并未分配给本次启动的消费者，沿用它会被当作没有分到分区，积压的消息看似不存在
	Register(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error
	// Upsert 创建或更新消费者心跳
	Upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error
	// MarkOffline 标记消费者为离线状态
	MarkOffline(ctx context.Context, groupID, consumerID string) error
	// Delete 删除消费者心跳记录
	Delete(ctx context.Context, groupID, consumerID string) error
	// DeleteByGroup 删除消费组的所有消费者心跳记录
	DeleteByGroup(ctx context.Context, groupID string) error
	// DeleteExpired 删除超过 age 没有心跳的记录,limit 限制单次最大删除数量,避免长时间锁表。
	// serverID 不为空时，所在的数据库实例不是它则不删除：故障切换后，复制延迟期间的心跳已丢失，在线的消费者可能尚未更新
	DeleteExpired(ctx context.Context, serverID string, age time.Duration, limit int) (int64, error)
	// ServerID 返回当前所在的数据库实例
	ServerID(ctx context.Context) (string, error)
	// FindActive 查找活跃消费者
	FindActive(ctx context.Context, groupID string, timeout time.Duration) ([]*Heartbeat, error)
	// FindAll 查找所有消费者（包括离线）
	FindAll(ctx context.Context, groupID string, timeout time.Duration) ([]*Heartbeat, error)
}
