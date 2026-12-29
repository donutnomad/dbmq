package consumerprogress

import (
	"context"
	"errors"

	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
)

// ErrLost 数据库可能丢失了最近的事务，如异步复制的故障切换，须重新读取进度
var ErrLost = errors.New("consumer progress may have been lost in a database failover")

// Offset 一个分区要提交的位置
type Offset struct {
	Seq   int64
	Known int64 // 已知写入过的位置，数据库中的小于它说明已经回退；-1 表示未知
}

// GroupCommit 一个消费组的一次提交
type GroupCommit struct {
	GroupID      string
	GenerationID uint
	Offsets      map[types.PartitionInfo]Offset

	// 由 Repo.CommitGroups 填写，同 Repo.Commit 的返回值
	Stale []types.PartitionInfo
	Err   error
}

// Repo 消费进度仓储接口
type Repo interface {
	// GetCommittedOffsets 获取已提交的消费进度，以及读取时所在的数据库实例。partitions 为空时不查询，serverID 为空
	GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) (progress []*Progress, serverID string, err error)
	// Commit 批量提交消费进度，返回因已有新代际的进度而没有写入的分区。
	//
	// 所在的数据库实例不是 serverID，或数据库中的位置小于已知写入过的位置时返回 ErrLost：此时写入会越过处理结果已丢失的消息。
	// 其他分区可能已经写入
	Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]Offset) (stale []types.PartitionInfo, err error)
	// CommitGroups 同 Commit，把多个消费组的提交合并写入
	CommitGroups(ctx context.Context, serverID string, commits []*GroupCommit)
	// BatchCommitOffsetsWithWatermark 登记尚无进度的分区的起始位置，已有进度的分区保持不变
	BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]ProgressWithWatermark) error
	// GetLowWatermarks 返回各分区的消费低水位线，即在线且订阅了该 Topic 的消费组中最低的消费位置；
	// 其中有消费组尚无进度时为 -1。没有这样的消费组的分区不在结果中。serverID 为读取时所在的数据库实例
	GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (watermarks map[types.PartitionInfo]int64, serverID string, err error)
	// DeleteByGroup 删除消费组的消费进度
	DeleteByGroup(ctx context.Context, groupID string) error
	// DeleteByGroupTopicPartition 删除消费组在指定 (topic, partition) 上的进度
	DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error
}
