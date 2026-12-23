package consumerprogressrepo

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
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
	// 数据库比较 Topic 时不区分大小写；统一为请求的名称，否则调用方会当作没有进度。
	// 名称与请求完全相同的除外：区分大小写的库中，可能同时有仅大小写不同的 Topic
	exact, folded := make(map[string]bool), make(map[string]string)
	for _, p := range partitions {
		exact[p.Topic] = true
		folded[strings.ToLower(p.Topic)] = p.Topic
	}
	for i := range progressRecords {
		name := progressRecords[i].Topic
		if requested, ok := folded[strings.ToLower(name)]; ok && !exact[name] {
			progressRecords[i].Topic = requested
		}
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

// FillPartitions 为删除 Topic 时保留了进度的消费组补全各分区的进度，在重建 Topic 之前调用。
// 重建时新增的分区若没有进度，latest 策略的消费组会跳过分到该分区之前的消息
func FillPartitions(db *gorm.DB, topicName string, partitionCount uint) error {
	var groups []string
	if err := db.Model(&ProgressPO{}).Where("`topic` = ?", topicName).Distinct("group_id").Order("group_id").Pluck("group_id", &groups).Error; err != nil {
		return err
	}
	now := time.Now()
	for _, group := range groups {
		rows := make([]ProgressPO, partitionCount)
		for i := range rows {
			rows[i] = ProgressPO{GroupID: group, Topic: topicName, Partition: uint(i), SubscriptionRegisteredAt: now, UpdatedAt: now}
		}
		if err := db.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(rows, 1000).Error; err != nil {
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

func (r *mysqlRepo) GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (map[types.PartitionInfo]int64, error) {
	db := r.db.WithContext(ctx)
	online := db.Model(&heartbeatrepo.HeartbeatPO{}).Where("`offline` = FALSE")

	var members []heartbeatrepo.HeartbeatPO
	if err := online.Session(&gorm.Session{}).Select("group_id", "subscribed_topics").Find(&members).Error; err != nil {
		return nil, err
	}
	var rows []ProgressPO
	if err := db.Select("group_id", "topic", "`partition`", "last_consumed_seq").
		Where("`group_id` IN (?)", online.Session(&gorm.Session{}).Select("group_id")).Find(&rows).Error; err != nil {
		return nil, err
	}

	// 数据库比较消费组与 Topic 时不区分大小写，此处保持一致
	type key struct {
		group, topic string
		partition    uint
	}
	progress := make(map[key]int64, len(rows))
	for _, p := range rows {
		k := key{strings.ToLower(p.GroupID), strings.ToLower(p.Topic), p.Partition}
		if seq, ok := progress[k]; !ok || p.LastConsumedSeq < seq { // 区分大小写的库中可能重复，取较低的
			progress[k] = p.LastConsumedSeq
		}
	}
	subscribers := make(map[string]map[string]bool) // Topic -> 消费组
	for _, m := range members {
		for _, name := range m.SubscribedTopics {
			name = strings.ToLower(name)
			if subscribers[name] == nil {
				subscribers[name] = make(map[string]bool)
			}
			subscribers[name][strings.ToLower(m.GroupID)] = true
		}
	}

	watermarks := make(map[types.PartitionInfo]int64)
	for _, t := range topics {
		name := strings.ToLower(t.Name)
		for group := range subscribers[name] {
			for i := range t.PartitionCount {
				seq, ok := progress[key{group, name, i}]
				if !ok {
					seq = -1
				}
				p := types.PartitionInfo{Topic: t.Name, Partition: i}
				if low, ok := watermarks[p]; !ok || seq < low {
					watermarks[p] = seq
				}
			}
		}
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
