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
	"github.com/samber/lo"
	"gorm.io/datatypes"
	"gorm.io/gorm"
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

const groupChunkSize = 100 // 单条语句写入的消费组数

// groupsOf 返回有该 Topic 进度的消费组，excluded 除外。
//
// 按 Topic 更新或删除进度时，须先用它查出消费组，再按主键写入：没有以 topic 开头的索引，REPEATABLE READ 下直接按 Topic 写入
// 会扫描并锁住所有消费组的进度，它们直到事务结束都无法提交
func groupsOf(db *gorm.DB, topicName string, excluded []string) ([]string, error) {
	query := db.Model(&ProgressPO{}).Where("`topic` = ?", topicName)
	if len(excluded) > 0 {
		query = query.Where("`group_id` NOT IN ?", excluded)
	}
	var groups []string
	err := query.Distinct("group_id").Order("group_id").Pluck("group_id", &groups).Error
	return groups, err
}

// DeleteTopic 删除各消费组在该 Topic 的进度，excluded 除外
func DeleteTopic(db *gorm.DB, topicName string, excluded []string) error {
	groups, err := groupsOf(db, topicName, excluded)
	if err != nil {
		return err
	}
	for ids := range slices.Chunk(groups, groupChunkSize) {
		if err := db.Exec("DELETE p FROM "+ProgressPO{}.TableName()+" p FORCE INDEX (PRIMARY) WHERE p.`group_id` IN ? AND p.`topic` = ?", ids, topicName).Error; err != nil {
			return err
		}
	}
	return nil
}

// FillPartitions 使删除 Topic 时保留的进度适用于即将重建的 Topic，在写入 Topic 之前调用。
//
//   - 名称统一为新的写法：可能与原来只差大小写、重音或尾部空格，数据库视为同一行，代码中却对应不上，消费者会一直当作没有进度
//   - 补全各分区的进度：否则 latest 策略的消费组会跳过新增分区中、分到该分区之前的消息
func FillPartitions(db *gorm.DB, topicName string, partitionCount uint) error {
	table := ProgressPO{}.TableName()
	groups, err := groupsOf(db, topicName, nil)
	if err != nil {
		return err
	}
	for ids := range slices.Chunk(groups, groupChunkSize) {
		if err := db.Exec("UPDATE "+table+" FORCE INDEX (PRIMARY) SET `topic` = ? WHERE `group_id` IN ? AND `topic` = ?", topicName, ids, topicName).Error; err != nil {
			return err
		}
	}
	for _, group := range groups {
		for partitions := range slices.Chunk(lo.Range(int(partitionCount)), 1000) {
			// 消费组可能刚被删除，不能重新写入它的进度。READ COMMITTED 下须用 FOR SHARE 才会等待正在进行的删除
			err := db.Exec("INSERT IGNORE INTO "+table+" (`group_id`, `topic`, `partition`, `subscription_start_watermark`, `generation_id`)"+
				" SELECT ?, ?, n, 0, 0 FROM JSON_TABLE(?, '$[*]' COLUMNS (n INT UNSIGNED PATH '$')) AS partitions"+
				" WHERE EXISTS (SELECT 1 FROM "+table+" FORCE INDEX (PRIMARY) WHERE `group_id` = ? AND `topic` = ? FOR SHARE)",
				group, topicName, datatypes.NewJSONSlice(partitions), group, topicName).Error
			if err != nil {
				return err
			}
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
