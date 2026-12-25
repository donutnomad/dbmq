package consumerprogress

import (
	"context"

	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
)

// Repo 消费进度仓储接口
type Repo interface {
	// GetCommittedOffsets 获取已提交的消费进度
	GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*Progress, error)
	// CommitOffset 提交单分区消费进度
	CommitOffset(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedMessageID int64) error
	// BatchCommitOffsets 批量提交消费进度
	BatchCommitOffsets(ctx context.Context, groupID string, generationID uint, consumedIDs map[types.PartitionInfo]int64) error
	// Commit 同 BatchCommitOffsets，另外返回没有写入的分区：
	//   - locked：被其他事务锁住。wait 为 true 时等待锁，不会有；为 false 时不能在事务中使用
	//   - rewound：数据库中的位置小于 known，即已知写入过的位置，说明数据库丢失了最近的事务（如异步复制的故障切换）。
	//     此时不能写入，否则丢失的那部分会被越过。值为数据库中的位置
	Commit(ctx context.Context, groupID string, generationID uint, consumedSeqs, known map[types.PartitionInfo]int64, wait bool) (locked map[types.PartitionInfo]bool, rewound map[types.PartitionInfo]int64, err error)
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
