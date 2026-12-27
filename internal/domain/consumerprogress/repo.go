package consumerprogress

import (
	"context"
	"errors"
	"slices"

	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
)

// ErrLost 数据库可能丢失了最近的事务，如异步复制的故障切换，须重新读取进度
var ErrLost = errors.New("consumer progress may have been lost in a database failover")

// Offset 一个分区要提交的位置。
//
// 每次投递（一次 Poll 中的一个分区）都有起点与唯一的标识。进度行的标识是某次投递的，就表示其起点之后的进度全部由它写入；
// 因此进度仍不超过起点，或标识是自己的，就说明这次投递的消息没有被其他投递处理过，无论后者是其他实例的，还是本实例超时后重新投递的
type Offset struct {
	Seq      int64
	Known    int64      // 已知写入过的位置，数据库中的小于它说明已经回退；-1 表示未知
	Floor    int64      // 此前在事务中提交过的位置，数据库中的小于它说明该事务已回滚；0 表示没有。只在 wait 为 true 时检查
	Retry    bool       // 此前在另一个事务中提交过同一位置：数据库中的恰为 Seq 且由这次投递写入时，说明那个事务已提交。只在 wait 为 true 时检查
	Delivery            // Seq 所属的投递
	Others   []Delivery // 一起提交的同分区的其他投递，只在 wait 为 true 时检查

	// 是否已知在同一个数据库实例上，进度曾由这次投递写入到 Seq 或其后，之后可能又由其他投递推进；nil 表示没有。只在 wait 为 true 时检查。
	// 等待行锁期间可能刚刚得知，因此须在取得锁、读取进度之后调用，可在任意 goroutine 中调用
	Written func() bool
}

func (o Offset) written() bool { return o.Written != nil && o.Written() }

// Delivery 见 Offset
type Delivery struct {
	ID   int64 // 0 表示未知
	Base int64 // 投递的起点。未知时为 math.MaxInt64，不检查是否已被其他投递处理
}

// Untouched 这次投递的消息是否没有被其他投递处理过
func (d Delivery) Untouched(p *Progress) bool {
	return p.LastConsumedSeq <= d.Base || p.LastDelivery == d.ID
}

// Repeated 由写入之前的进度 p 判断，此前提交同一位置的事务是否已提交，见 Offset.Retry
func (o Offset) Repeated(p *Progress) bool {
	return o.Retry && p.LastConsumedSeq == o.Seq && p.LastDelivery == o.ID
}

// Handled 由写入之前的进度 p 判断，要提交的消息中是否有由其他投递处理过的
func (o Offset) Handled(p *Progress) bool {
	return !o.Untouched(p) || slices.ContainsFunc(o.Others, func(d Delivery) bool { return !d.Untouched(p) })
}

// Covered 由进度 p 判断，要提交的消息是否已由这次投递自己越过：其中较晚的一批先提交了。它们不会再投递，提交必须成功，不需要写入。
// sameServer 表示 p 与 Written 来自同一个数据库实例：故障切换会丢失最近的事务，此时只能以 p 的标识为准
func (o Offset) Covered(p *Progress, sameServer bool) bool {
	return p.LastConsumedSeq >= o.Seq && (o.ID != 0 && p.LastDelivery == o.ID || sameServer && o.written()) &&
		!slices.ContainsFunc(o.Others, func(d Delivery) bool { return !d.Untouched(p) })
}

// Skipped Commit 没有写入的分区。wait 为 true 时，只要不为空就应回滚，其中也可能包括已写入的分区
type Skipped struct {
	Locked   map[types.PartitionInfo]bool // 被其他事务锁住，只在 wait 为 false 时有
	Stale    map[types.PartitionInfo]bool // 已有新代际的进度。wait 为 true 时，已知投递的改由 Advanced 判断：代际增加时分区不一定移走
	Advanced map[types.PartitionInfo]bool // 其中有消息已由其他投递处理过，见 Offset.Handled。只在 wait 为 true 时检查
	Repeated map[types.PartitionInfo]bool // 见 Offset.Repeated。只在 wait 为 true 时检查
	Undone   map[types.PartitionInfo]bool // 此前的提交已随事务回滚，写入会越过那些消息，见 Offset.Floor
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
	// 所在的数据库实例不是 serverID，或数据库中的位置小于已知写入过的位置时返回 ErrLost：此时写入会越过处理结果已丢失的消息，
	// 而符合 Offset.Covered 的不需要写入，视为成功。
	// 其他分区可能已经写入
	Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]Offset, wait bool) (Skipped, error)
	// BatchCommitOffsetsWithWatermark 登记尚无进度的分区的起始位置，已有进度的分区保持不变
	BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]ProgressWithWatermark) error
	// CommitWithSubscriptionRegistration 同 BatchCommitOffsetsWithWatermark，只登记一个分区
	CommitWithSubscriptionRegistration(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedMessageID, subscriptionStartWatermark int64) error
	// GetLowWatermarks 返回各分区的消费低水位线，即在线且订阅了该 Topic 的消费组中最低的消费位置；
	// 其中有消费组尚无进度时为 -1。没有这样的消费组的分区不在结果中。serverID 为读取时所在的数据库实例
	GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (watermarks map[types.PartitionInfo]int64, serverID string, err error)
	// DeleteByGroup 删除消费组的消费进度
	DeleteByGroup(ctx context.Context, groupID string) error
	// DeleteByGroupTopicPartition 删除消费组在指定 (topic, partition) 上的进度
	DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error
}
