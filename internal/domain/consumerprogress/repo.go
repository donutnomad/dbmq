package consumerprogress

import (
	"context"
	"errors"

	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
)

// ErrLost 数据库可能丢失了最近的事务，如异步复制的故障切换，须重新读取进度
var ErrLost = errors.New("consumer progress may have been lost in a database failover")

// Known 提交者所知的分区状态
type Known struct {
	Seq         int64  // 已知写入过的位置
	Generations []uint // 一直持有该分区以来，提交者经历过的代际。不得为空
}

// Skipped Commit 没有写入的分区
type Skipped struct {
	Locked   map[types.PartitionInfo]bool // 被其他事务锁住，只在 wait 为 false 时有
	Stale    map[types.PartitionInfo]bool // 已有新代际的进度
	Advanced map[types.PartitionInfo]bool // 提交者得知位置之后，其他持有者又推进了进度，其间的消息已由它处理。只在 wait 为 true 时检查
}

// Repo 消费进度仓储接口
type Repo interface {
	// GetCommittedOffsets 获取已提交的消费进度，以及读取时所在的数据库实例。partitions 为空时不查询，serverID 为空
	GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) (progress []*Progress, serverID string, err error)
	// CommitOffset 提交单分区消费进度
	CommitOffset(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedMessageID int64) error
	// BatchCommitOffsets 批量提交消费进度
	BatchCommitOffsets(ctx context.Context, groupID string, generationID uint, consumedIDs map[types.PartitionInfo]int64) error
	// Commit 同 BatchCommitOffsets，另外返回没有写入的分区。wait 表示等待行锁，在事务中须为 true，不在事务中须为 false。
	//
	// 所在的数据库实例不是 serverID，或数据库中的位置小于已知写入过的位置时返回 ErrLost：此时写入会越过处理结果已丢失的消息。
	// 其他分区可能已经写入
	Commit(ctx context.Context, groupID string, generationID uint, serverID string, consumedSeqs map[types.PartitionInfo]int64, known map[types.PartitionInfo]Known, wait bool) (Skipped, error)
	// BatchCommitOffsetsWithWatermark 登记尚无进度的分区的起始位置，已有进度的分区保持不变
	BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]ProgressWithWatermark) error
	// CommitWithSubscriptionRegistration 同 BatchCommitOffsetsWithWatermark，只登记一个分区
	CommitWithSubscriptionRegistration(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedMessageID, subscriptionStartWatermark int64) error
	// GetLowWatermarks 返回各分区的消费低水位线，即在线且订阅了该 Topic 的消费组中最低的消费位置；
	// 其中有消费组尚无进度时为 -1。没有这样的消费组的分区不在结果中
	GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (map[types.PartitionInfo]int64, error)
	// DeleteByGroup 删除消费组的消费进度
	DeleteByGroup(ctx context.Context, groupID string) error
	// DeleteByGroupTopicPartition 删除消费组在指定 (topic, partition) 上的进度
	DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error
}
