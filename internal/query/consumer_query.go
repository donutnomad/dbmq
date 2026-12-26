package query

import (
	"cmp"
	"context"
	"database/sql"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

// ConsumerQuery 消费组查询接口
type ConsumerQuery interface {
	// GetSubscribedTopics 获取消费组订阅的 Topic 列表
	GetSubscribedTopics(ctx context.Context, groupID string) ([]string, error)
	// GetProgressRecords 获取消费组的消费进度记录 (返回 PO - 保留向后兼容)
	GetProgressRecords(ctx context.Context, groupID string) ([]consumerprogressrepo.ProgressPO, error)
	// GetProgressRecordsDTO 获取消费进度记录 (返回 DTO)
	GetProgressRecordsDTO(ctx context.Context, groupID string) ([]ProgressRecord, error)
	// GetProgressRecord 获取消费组指定分区的消费进度
	GetProgressRecord(ctx context.Context, groupID string, topic string, partition uint) (*consumerprogressrepo.ProgressPO, error)
	// GetPartitionLagStats 获取分区延迟统计
	GetPartitionLagStats(ctx context.Context, topic string, partition uint, currentOffset int64, watermark int64) (*PartitionLag, error)
	// GetConsumerGroupExtended 获取消费组扩展信息
	GetConsumerGroupExtended(ctx context.Context, groupID string) (*ConsumerGroupExtended, error)
	// GroupExists 消费组是否存在：有代际、成员、消费进度或手动分配规则
	GroupExists(ctx context.Context, groupID string) (exists bool, err error)
	// GetConsumerGroupMetrics 获取消费组完整监控指标
	GetConsumerGroupMetrics(ctx context.Context, groupID string) (*ConsumerGroupMetrics, error)
	// GetAllConsumerGroupsMetrics 获取所有消费组监控指标
	GetAllConsumerGroupsMetrics(ctx context.Context) ([]ConsumerGroupMetrics, error)
	// GetAllConsumerGroupsSummary 获取所有消费组摘要信息
	GetAllConsumerGroupsSummary(ctx context.Context) ([]ConsumerGroupMetrics, error)
	// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组信息
	GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error)
	// GetTopicSubscribers 返回订阅了 Topic 的消费组：有在线成员订阅的，以及没有在线成员但有消费进度的
	GetTopicSubscribers(ctx context.Context, topic string) ([]string, error)
	// GetStaleProgress 列出消费严重滞后的进度。
	// staleDays 表示进度上次消费的消息时间与该 partition 最新消息时间相差至少多少天才视为 stale。
	GetStaleProgress(ctx context.Context, staleDays uint) ([]StaleProgressDTO, error)
	// GetDetachedProgress 列出孤立残留进度（progress.group_id 在 mq_consumer_group_generations 中已不存在）。
	GetDetachedProgress(ctx context.Context) ([]DetachedProgressDTO, error)
	// GetAllConsumers 获取所有消费者信息
	GetAllConsumers(ctx context.Context) ([]ConsumerMetrics, error)
}

// consumerQueryMySQL 消费组查询 MySQL 实现
type consumerQueryMySQL struct {
	db interfaces.DB

	lags cached[map[string]int64] // 各消费组的总积压，键为小写的消费组名，见 groupLags
}

// detachedProgressSQL 列出孤立残留进度行（progress.group_id 在 mq_consumer_group_generations 中已不存在）。
const detachedProgressSQL = `
SELECT
  cgp.group_id,
  cgp.topic,
  cgp.` + "`partition`" + `,
  cgp.last_consumed_seq,
  cgp.generation_id AS progress_generation_id,
  cgp.updated_at    AS progress_updated_at,
  TIMESTAMPDIFF(DAY, cgp.updated_at, NOW()) AS detached_days
FROM mq_consumer_group_progress cgp
LEFT JOIN mq_consumer_group_generations g ON g.group_id = cgp.group_id
WHERE g.group_id IS NULL
ORDER BY detached_days DESC
`

const consumerHeartbeatTimeout = 30 * time.Second

// PossiblyOnlineTimeout 删除进度等不可恢复的操作以此判断消费者是否在线。
// 比展示用的 consumerHeartbeatTimeout 更长，因为心跳间隔可以配置为 30 秒以上；正常停止的消费者会标记下线，不受影响
const PossiblyOnlineTimeout = 2 * time.Minute

// NewConsumerQuery 创建消费组查询实例
func NewConsumerQuery(db interfaces.DB) ConsumerQuery {
	return &consumerQueryMySQL{db: db}
}

func (q *consumerQueryMySQL) GroupExists(ctx context.Context, groupID string) (exists bool, err error) {
	tables := []string{"mq_consumer_group_generations", "mq_consumer_heartbeats", "mq_consumer_group_progress", "mq_manual_partition_assignments"}
	checks := lo.Map(tables, func(table string, _ int) string {
		return "EXISTS (SELECT 1 FROM " + table + " WHERE group_id = @group)"
	})
	err = q.db.WithContext(ctx).Raw("SELECT "+strings.Join(checks, " OR "), sql.Named("group", groupID)).Scan(&exists).Error
	return exists, err
}

// GetSubscribedTopics 获取消费组订阅的 Topic 列表
func (q *consumerQueryMySQL) GetSubscribedTopics(ctx context.Context, groupID string) ([]string, error) {
	var records []consumerprogressrepo.ProgressPO
	if err := q.db.WithContext(ctx).Model(&consumerprogressrepo.ProgressPO{}).
		Where("group_id = ?", groupID).
		Find(&records).Error; err != nil {
		return nil, err
	}

	// 去重获取 Topic 列表
	topicMap := make(map[string]struct{})
	for _, r := range records {
		topicMap[r.Topic] = struct{}{}
	}
	topics := make([]string, 0, len(topicMap))
	for t := range topicMap {
		topics = append(topics, t)
	}
	return topics, nil
}

func (q *consumerQueryMySQL) GetTopicSubscribers(ctx context.Context, topic string) ([]string, error) {
	var members []heartbeatrepo.HeartbeatPO
	if err := heartbeatsWithin(q.db.WithContext(ctx), PossiblyOnlineTimeout).Select("group_id", "subscribed_topics").Find(&members).Error; err != nil {
		return nil, err
	}
	var groups []string
	online := map[string]bool{} // 以小写为键：数据库比较消费组时不区分大小写
	for _, m := range members {
		online[utils.FoldCase(m.GroupID)] = true
		if lo.SomeBy(m.SubscribedTopics, func(name string) bool { return strings.EqualFold(name, topic) }) {
			groups = append(groups, m.GroupID)
		}
	}
	// 没有在线成员的消费组，无法得知恢复后是否仍订阅，有进度即视为订阅
	var saved []string
	if err := q.db.WithContext(ctx).Model(&consumerprogressrepo.ProgressPO{}).Distinct("group_id").
		Where("topic = ? AND group_id IN (SELECT group_id FROM mq_consumer_group_generations)", topic).
		Pluck("group_id", &saved).Error; err != nil {
		return nil, err
	}
	for _, g := range saved {
		if !online[utils.FoldCase(g)] {
			groups = append(groups, g)
		}
	}
	return lo.Uniq(groups), nil
}

// GetProgressRecords 获取消费组的消费进度记录
func (q *consumerQueryMySQL) GetProgressRecords(ctx context.Context, groupID string) ([]consumerprogressrepo.ProgressPO, error) {
	var records []consumerprogressrepo.ProgressPO
	err := q.db.WithContext(ctx).Model(&consumerprogressrepo.ProgressPO{}).
		Where("group_id = ?", groupID).
		Find(&records).Error
	return records, err
}

// GetProgressRecord 获取消费组指定分区的消费进度
func (q *consumerQueryMySQL) GetProgressRecord(ctx context.Context, groupID string, topic string, partition uint) (*consumerprogressrepo.ProgressPO, error) {
	var record consumerprogressrepo.ProgressPO
	err := q.db.WithContext(ctx).
		Where("group_id = ? AND topic = ? AND `partition` = ?", groupID, topic, partition).
		First(&record).Error
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// GetPartitionLagStats 获取分区延迟统计
func (q *consumerQueryMySQL) GetPartitionLagStats(ctx context.Context, topic string, partition uint, currentOffset int64, watermark int64) (*PartitionLag, error) {
	progress := []consumerprogressrepo.ProgressPO{{
		Topic: topic, Partition: partition, LastConsumedSeq: currentOffset, SubscriptionStartWatermark: watermark,
	}}
	var metrics PartitionLagMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		stats, err := loadBatchStats(tx, "topic = ? AND `partition` = ?", topic, partition)
		if err != nil {
			return err
		}
		counts, err := loadLagCounts(tx, progress, stats)
		if err != nil {
			return err
		}
		metrics = buildPartitionLagMetrics(topic, int(partition), &progress[0], stats.get(topic, partition), counts[0])
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &PartitionLag{
		Topic:              topic,
		Partition:          partition,
		CurrentOffset:      currentOffset,
		TotalMessageCount:  metrics.TotalMessageCount,
		ConsumedMessages:   metrics.ConsumedMessages,
		Lag:                metrics.Lag,
		RemainingMessages:  metrics.RemainingMessages,
		ConsumedPercentage: metrics.ConsumedPercentage,
	}, nil
}

// GetConsumerGroupExtended 获取消费组扩展信息
func (q *consumerQueryMySQL) GetConsumerGroupExtended(ctx context.Context, groupID string) (*ConsumerGroupExtended, error) {
	result := &ConsumerGroupExtended{}

	// 获取代际信息
	var generationInfo struct {
		GenerationID int       `gorm:"column:generation_id"`
		LeaderID     string    `gorm:"column:leader_id"`
		UpdatedAt    time.Time `gorm:"column:updated_at"`
	}
	err := q.db.WithContext(ctx).Table("mq_consumer_group_generations").
		Select("generation_id, leader_id, updated_at").
		Where("group_id = ?", groupID).
		First(&generationInfo).Error
	if err != nil && err != gorm.ErrRecordNotFound {
		return nil, err
	}
	result.GenerationID = generationInfo.GenerationID
	result.LeaderID = generationInfo.LeaderID
	result.UpdatedAt = generationInfo.UpdatedAt

	// 获取成员信息
	var members []ConsumerMemberExtended
	err = q.db.WithContext(ctx).Table("mq_consumer_heartbeats").
		Select("consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat, offline_at").
		Where("group_id = ?", groupID).
		Where("offline = FALSE AND last_heartbeat > NOW(3) - INTERVAL 1 HOUR").
		Find(&members).Error
	if err != nil {
		return nil, err
	}
	slices.SortFunc(members, func(a, b ConsumerMemberExtended) int { // 不用 ORDER BY，见 GetAllConsumers
		return cmp.Or(b.LastHeartbeat.Compare(a.LastHeartbeat), cmp.Compare(a.ConsumerID, b.ConsumerID))
	})
	offset, err := heartbeatrepo.ClockOffset(ctx, q.db)
	if err != nil {
		return nil, err
	}
	for i := range members {
		members[i].LastHeartbeat = members[i].LastHeartbeat.Add(offset)
	}
	result.Members = members

	// 获取消费进度
	var progress []struct {
		Topic                      string        `gorm:"column:topic"`
		Partition                  int           `gorm:"column:partition"`
		CommittedOffset            int64         `gorm:"column:committed_offset"`
		GenerationID               int           `gorm:"column:generation_id"`
		Metadata                   string        `gorm:"column:metadata"`
		UpdatedAt                  time.Time     `gorm:"column:updated_at"`
		SubscriptionStartWatermark sql.NullInt64 `gorm:"column:subscription_start_watermark"`
	}
	err = q.db.WithContext(ctx).Table("mq_consumer_group_progress").
		Select("topic, `partition`, last_consumed_seq as committed_offset, generation_id, metadata, updated_at, subscription_start_watermark").
		Where("group_id = ?", groupID).
		Find(&progress).Error
	if err != nil {
		return nil, err
	}

	result.SubscribedProgress = make([]SubscribedProgress, len(progress))
	for i, p := range progress {
		sp := SubscribedProgress{
			Topic:           p.Topic,
			Partition:       p.Partition,
			CommittedOffset: p.CommittedOffset,
			GenerationID:    p.GenerationID,
			Metadata:        p.Metadata,
			UpdatedAt:       p.UpdatedAt,
		}
		if p.SubscriptionStartWatermark.Valid {
			w := p.SubscriptionStartWatermark.Int64
			sp.SubscriptionStartWatermark = &w
		}
		result.SubscribedProgress[i] = sp
	}

	return result, nil
}

// GetProgressRecordsDTO 获取消费进度记录 (返回 DTO)
func (q *consumerQueryMySQL) GetProgressRecordsDTO(ctx context.Context, groupID string) ([]ProgressRecord, error) {
	records, err := q.GetProgressRecords(ctx, groupID)
	if err != nil {
		return nil, err
	}

	result := make([]ProgressRecord, len(records))
	for i, r := range records {
		result[i] = ProgressRecord{
			Topic:                      r.Topic,
			Partition:                  r.Partition,
			CommittedOffset:            r.LastConsumedSeq,
			GenerationID:               int(r.GenerationID),
			Metadata:                   r.Metadata,
			SubscriptionStartWatermark: r.SubscriptionStartWatermark,
			UpdatedAt:                  r.UpdatedAt,
		}
	}
	return result, nil
}

func (q *consumerQueryMySQL) GetAllConsumers(ctx context.Context) ([]ConsumerMetrics, error) {
	var heartbeats []heartbeatrepo.HeartbeatPO
	if err := q.db.WithContext(ctx).Find(&heartbeats).Error; err != nil {
		return nil, err
	}
	// 不能用 ORDER BY：每行含有分配到的全部分区，分区达数千个时一行就超过 sort_buffer_size，数据库会报错 1038
	slices.SortFunc(heartbeats, func(a, b heartbeatrepo.HeartbeatPO) int {
		if a.Offline != b.Offline {
			return lo.Ternary(a.Offline, 1, -1)
		}
		return cmp.Or(cmp.Compare(a.GroupID, b.GroupID), cmp.Compare(a.ConsumerID, b.ConsumerID))
	})

	offset, err := heartbeatrepo.ClockOffset(ctx, q.db)
	if err != nil {
		return nil, err
	}
	timeoutCutoff := time.Now().Add(-consumerHeartbeatTimeout)
	result := make([]ConsumerMetrics, 0, len(heartbeats))
	for _, hb := range heartbeats {
		hb.LastHeartbeat = hb.LastHeartbeat.Add(offset)
		if hb.OfflineAt != nil {
			hb.OfflineAt = lo.ToPtr(hb.OfflineAt.Add(offset))
		}
		assignment := make([]PartitionInfo, 0, len(hb.AssignedPartitions))
		for _, part := range hb.AssignedPartitions {
			assignment = append(assignment, PartitionInfo{
				Topic:     part.Topic,
				Partition: part.Partition,
			})
		}

		status := "online"
		switch {
		case hb.Offline:
			status = "offline"
		case hb.LastHeartbeat.Before(timeoutCutoff):
			status = "timeout"
		}

		result = append(result, ConsumerMetrics{
			GroupID:          hb.GroupID,
			ConsumerID:       hb.ConsumerID,
			ClientID:         hb.ConsumerID,
			Host:             "localhost",
			GenerationID:     int(hb.GenerationID),
			Offline:          hb.Offline,
			Status:           status,
			LastHeartbeat:    hb.LastHeartbeat,
			OfflineAt:        hb.OfflineAt,
			SubscribedTopics: append([]string{}, hb.SubscribedTopics...),
			Assignment:       assignment,
		})
	}

	return result, nil
}

// GetDetachedProgress 列出孤立残留进度行。
func (q *consumerQueryMySQL) GetDetachedProgress(ctx context.Context) ([]DetachedProgressDTO, error) {
	type detachedRow struct {
		GroupID              string    `gorm:"column:group_id"`
		Topic                string    `gorm:"column:topic"`
		Partition            uint      `gorm:"column:partition"`
		LastConsumedSeq      int64     `gorm:"column:last_consumed_seq"`
		ProgressGenerationID uint      `gorm:"column:progress_generation_id"`
		ProgressUpdatedAt    time.Time `gorm:"column:progress_updated_at"`
		DetachedDays         int       `gorm:"column:detached_days"`
	}

	var rows []detachedRow
	if err := q.db.WithContext(ctx).Raw(detachedProgressSQL).Scan(&rows).Error; err != nil {
		return nil, err
	}

	result := make([]DetachedProgressDTO, len(rows))
	for i, r := range rows {
		result[i] = DetachedProgressDTO{
			GroupID:              r.GroupID,
			Topic:                r.Topic,
			Partition:            r.Partition,
			LastConsumedSeq:      r.LastConsumedSeq,
			ProgressGenerationID: r.ProgressGenerationID,
			ProgressUpdatedAt:    r.ProgressUpdatedAt,
			DetachedDays:         r.DetachedDays,
		}
	}
	return result, nil
}
