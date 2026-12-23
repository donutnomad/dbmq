package consumerprogressrepo

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/types"
)

type mysqlRepo struct {
	db interfaces.DB
}

// New 创建 MySQL 实现的消费进度仓储
func New(db interfaces.DB) consumerprogress.Repo {
	return &mysqlRepo{db: db}
}

func (r *mysqlRepo) GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*consumerprogress.Progress, error) {
	if len(partitions) == 0 {
		return nil, nil
	}

	var progressRecords []ProgressPO

	var conditions []string
	var args []any
	args = append(args, groupID)

	for _, p := range partitions {
		conditions = append(conditions, "(`topic` = ? AND `partition` = ?)")
		args = append(args, p.Topic, p.Partition)
	}

	whereClause := "`group_id` = ? AND (" + strings.Join(conditions, " OR ") + ")"

	err := r.db.WithContext(ctx).
		Model(&ProgressPO{}).
		Where(whereClause, args...).
		Find(&progressRecords).Error

	if err != nil {
		return nil, err
	}
	return ToDomainSlice(progressRecords), nil
}

func (r *mysqlRepo) CommitOffset(ctx context.Context, groupID string, generationID uint, p types.PartitionInfo, lastConsumedSeq int64) error {
	return r.BatchCommitOffsets(ctx, groupID, generationID, map[types.PartitionInfo]int64{p: lastConsumedSeq})
}

func (r *mysqlRepo) BatchCommitOffsets(ctx context.Context, groupID string, generationID uint, consumedIDs map[types.PartitionInfo]int64) error {
	if len(consumedIDs) == 0 {
		return nil
	}
	now := time.Now()
	return r.upsert(ctx, "`group_id`, `topic`, `partition`, `last_consumed_seq`, `generation_id`, `updated_at`", "", sortedPartitions(consumedIDs), func(p types.PartitionInfo) []any {
		return []any{groupID, p.Topic, p.Partition, consumedIDs[p], generationID, now}
	})
}

// upsert 每条语句写入多个分区的进度并自动提交，锁不跨越网络往返：
// 若在多语句事务中途主机断电，进度行会一直被锁住，接手的消费者无法提交。
// 进度只进不退：旧代际的写入被忽略，同代际或新代际写入更小的 seq 时保留原进度。
func (r *mysqlRepo) upsert(ctx context.Context, columns, extraUpdates string, partitions []types.PartitionInfo, row func(types.PartitionInfo) []any) error {
	for chunk := range slices.Chunk(partitions, 500) {
		values := make([]string, len(chunk))
		var args []any
		for i, p := range chunk {
			rowArgs := row(p)
			values[i] = "(" + strings.TrimSuffix(strings.Repeat("?, ", len(rowArgs)), ", ") + ")"
			args = append(args, rowArgs...)
		}
		// 赋值按顺序生效，generation_id 参与其他列的判断，必须在它们之后更新
		sql := "INSERT INTO " + ProgressPO{}.TableName() + " (" + columns + ") VALUES " + strings.Join(values, ", ") +
			" ON DUPLICATE KEY UPDATE" +
			" `last_consumed_seq` = IF(VALUES(`generation_id`) >= `generation_id`, GREATEST(VALUES(`last_consumed_seq`), `last_consumed_seq`), `last_consumed_seq`)," +
			extraUpdates +
			" `updated_at` = IF(VALUES(`generation_id`) >= `generation_id`, VALUES(`updated_at`), `updated_at`)," +
			" `generation_id` = GREATEST(VALUES(`generation_id`), `generation_id`)"
		if err := r.db.WithContext(ctx).Exec(sql, args...).Error; err != nil {
			return err
		}
	}
	return nil
}

// sortedPartitions 固定加锁顺序，避免并发写入互相死锁
func sortedPartitions[V any](m map[types.PartitionInfo]V) []types.PartitionInfo {
	return slices.SortedFunc(maps.Keys(m), func(a, b types.PartitionInfo) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
}

func (r *mysqlRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	if len(progressWithWatermarks) == 0 {
		return nil
	}
	now := time.Now()
	return r.upsert(ctx, "`group_id`, `topic`, `partition`, `last_consumed_seq`, `subscription_registered_at`, `subscription_start_watermark`, `generation_id`, `updated_at`",
		" `subscription_start_watermark` = IF(`subscription_start_watermark` IS NULL AND VALUES(`generation_id`) >= `generation_id`, VALUES(`subscription_start_watermark`), `subscription_start_watermark`),",
		sortedPartitions(progressWithWatermarks), func(p types.PartitionInfo) []any {
			progress := progressWithWatermarks[p]
			return []any{groupID, p.Topic, p.Partition, progress.LastConsumedSeq, now, progress.SubscriptionStartWatermark, generationID, now}
		})
}

func (r *mysqlRepo) CommitWithSubscriptionRegistration(ctx context.Context, groupID string, generationID uint, p types.PartitionInfo, lastConsumedSeq, subscriptionStartWatermark int64) error {
	return r.BatchCommitOffsetsWithWatermark(ctx, groupID, generationID, map[types.PartitionInfo]consumerprogress.ProgressWithWatermark{
		p: {LastConsumedSeq: lastConsumedSeq, SubscriptionStartWatermark: subscriptionStartWatermark},
	})
}

type lowWatermark struct {
	Topic              string `gorm:"column:topic"`
	Partition          uint   `gorm:"column:partition"`
	LowWatermarkOffset int64  `gorm:"column:low_watermark"`
}

func (r *mysqlRepo) GetLowWatermarks(ctx context.Context) (map[types.PartitionInfo]int64, error) {
	var results []lowWatermark
	sql := `SELECT p.topic, p.` + "`partition`" + `, MIN(p.last_consumed_seq) as low_watermark
		FROM mq_consumer_group_progress p
		INNER JOIN (
			SELECT DISTINCT group_id FROM mq_consumer_heartbeats WHERE offline = FALSE
		) h ON p.group_id = h.group_id
		GROUP BY p.topic, p.` + "`partition`"
	err := r.db.WithContext(ctx).Raw(sql).Scan(&results).Error
	if err != nil {
		return nil, err
	}

	watermarks := make(map[types.PartitionInfo]int64, len(results))
	for _, res := range results {
		p := types.PartitionInfo{Topic: res.Topic, Partition: res.Partition}
		watermarks[p] = res.LowWatermarkOffset
	}

	return watermarks, nil
}

func (r *mysqlRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return r.db.WithContext(ctx).
		Where("`group_id` = ?", groupID).
		Delete(&ProgressPO{}).Error
}

func (r *mysqlRepo) DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error {
	return r.db.WithContext(ctx).
		Where("`group_id` = ? AND `topic` = ? AND `partition` = ?", groupID, topic, partition).
		Delete(&ProgressPO{}).Error
}

// 编译时接口实现检查
var _ consumerprogress.Repo = (*mysqlRepo)(nil)
