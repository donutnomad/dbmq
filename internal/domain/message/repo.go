package message

import (
	"context"
	"errors"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
)

// ErrServerChanged 所在的数据库实例不是调用者读取消费进度时的那个
var ErrServerChanged = errors.New("connected to a different database server")

// ErrTopicChanged 表示写入时 Topic 已不存在或分区数已改变，消息没有写入
var ErrTopicChanged = errors.New("topic no longer exists or its partition count has changed")

// Repo 消息仓储接口
type Repo interface {
	// CreateBatch 批量创建消息。Topic 不存在或分区数已改变时返回 ErrTopicChanged
	CreateBatch(ctx context.Context, messages []*Message) error
	// Fetch 获取单分区消息
	Fetch(ctx context.Context, topic string, partition uint, afterSeq int64, limit int) ([]*Message, error)
	// FetchBatch 批量获取多分区消息。总字节数有上限，积压大消息时部分分区可能本次没有返回。
	// serverID 为读取 AfterSeq 时所在的数据库实例，不符时返回 ErrServerChanged；为空则不核对。
	// assigned 为调用者当前持有的全部分区，包括这次不拉取的，用来记录各分区已查询到哪里；serverID 为空时不需要。
	// unread 为因数量或字节数的上限而没有读完、之后可能还有消息的分区
	FetchBatch(ctx context.Context, serverID string, assigned []types.PartitionInfo, requests []FetchRequest) (messages []*Message, unread map[types.PartitionInfo]bool, err error)
	// HasNew 是否存在 AfterSeq 之后的消息，包括已提交但尚未编号的消息
	HasNew(ctx context.Context, requests []FetchRequest) (bool, error)
	// GetLatestSeq 获取单分区最新消费序号
	GetLatestSeq(ctx context.Context, topic string, partition uint) (int64, error)
	// GetLatestSeqs 批量获取多分区最新消费序号
	GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error)
	// DeleteExpired 删除 seq 不大于 maxSeq 且早于 retentionDate 的消息，返回删除数量；小于 limit 表示已无可删。
	// serverID 为得到 maxSeq 时所在的数据库实例，不符时返回 ErrServerChanged；为空则不核对
	DeleteExpired(ctx context.Context, serverID, topic string, partition uint, maxSeq int64, retentionDate time.Time, limit int) (int64, error)
	// AssignSeqs 为已提交但尚未编号的消息批次分配消费序号，返回本次编号的批次数。
	// 可由多个实例并发调用，由数据库行锁保证序号严格按可见顺序递增。
	AssignSeqs(ctx context.Context, limit int) (int, error)
}
