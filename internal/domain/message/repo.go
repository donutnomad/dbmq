package message

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
)

// Repo 消息仓储接口
type Repo interface {
	// CreateBatch 批量创建消息
	CreateBatch(ctx context.Context, messages []*Message) error
	// Fetch 获取单分区消息
	Fetch(ctx context.Context, topic string, partition uint, afterSeq int64, limit int) ([]*Message, error)
	// FetchBatch 批量获取多分区消息
	FetchBatch(ctx context.Context, requests []FetchRequest) ([]*Message, error)
	// HasNew 是否存在 AfterSeq 之后的消息，包括已提交但尚未编号的消息
	HasNew(ctx context.Context, requests []FetchRequest) (bool, error)
	// GetLatestSeq 获取单分区最新消费序号
	GetLatestSeq(ctx context.Context, topic string, partition uint) (int64, error)
	// GetLatestSeqs 批量获取多分区最新消费序号
	GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error)
	// DeleteExpired 删除 seq < maxSeq 且早于 retentionDate 的消息，返回删除数量；小于 limit 表示已无可删
	DeleteExpired(ctx context.Context, topic string, partition uint, maxSeq int64, retentionDate time.Time, limit int) (int64, error)
	// AssignSeqs 为已提交但尚未编号的消息批次分配消费序号，返回本次编号的批次数。
	// 可由多个实例并发调用，由数据库行锁保证序号严格按可见顺序递增。
	AssignSeqs(ctx context.Context, limit int) (int, error)
}
