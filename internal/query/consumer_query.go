package query

import (
	"context"
	"database/sql"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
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
	// GetConsumerGroupMetrics 获取消费组完整监控指标
	GetConsumerGroupMetrics(ctx context.Context, groupID string) (*ConsumerGroupMetrics, error)
	// GetAllConsumerGroupsMetrics 获取所有消费组监控指标
	GetAllConsumerGroupsMetrics(ctx context.Context) ([]ConsumerGroupMetrics, error)
	// GetAllConsumerGroupsSummary 获取所有消费组摘要信息
	GetAllConsumerGroupsSummary(ctx context.Context) ([]ConsumerGroupMetrics, error)
	// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组信息
	GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error)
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
}

// staleProgressSQL 列出消费严重滞后的进度行。
// 判定：progress.last_consumed_seq >= 0 且 partition 最新消息时间与已消费消息时间差 >= staleDays 天。
// consumed 为包含 last_consumed_seq 的批次，取其 created_at。
// 必须 FORCE INDEX：MySQL 8.0 会为 LIMIT 1 误选 idx_last_seq，对每行进度扫描大量批次。
// 若已消费消息已被 GC，JOIN miss → 不会返回（设计上正确：watermark 已前进 = progress 不再是瓶颈）。
const staleProgressSQL = `
SELECT /*+ MAX_EXECUTION_TIME(30000) */
  cgp.group_id,
  cgp.topic,
  cgp.` + "`partition`" + `,
  cgp.last_consumed_seq,
  consumed.created_at AS consumed_msg_at,
  latest.max_seq       AS latest_msg_id,
  latest.max_at        AS latest_msg_at,
  TIMESTAMPDIFF(DAY, consumed.created_at, latest.max_at) AS stale_days,
  (latest.max_seq - cgp.last_consumed_seq) AS lag_count,
  cgp.updated_at AS progress_updated_at
FROM mq_consumer_group_progress cgp
JOIN mq_message_batches consumed
  ON consumed.id = (
    SELECT b.id FROM mq_message_batches b FORCE INDEX (` + "`" + `idx_consume` + "`" + `)
    WHERE b.topic = cgp.topic AND b.` + "`partition`" + ` = cgp.` + "`partition`" + ` AND b.last_seq >= cgp.last_consumed_seq
    ORDER BY b.last_seq LIMIT 1
  )
  AND consumed.last_seq - (consumed.last_id - consumed.first_id) <= cgp.last_consumed_seq
JOIN (
  SELECT topic, ` + "`partition`" + `, MAX(last_seq) AS max_seq, MAX(created_at) AS max_at
  FROM mq_message_batches
  GROUP BY topic, ` + "`partition`" + `
) latest
  ON latest.topic = cgp.topic AND latest.` + "`partition`" + ` = cgp.` + "`partition`" + `
WHERE cgp.last_consumed_seq >= 0
  AND TIMESTAMPDIFF(DAY, consumed.created_at, latest.max_at) >= ?
ORDER BY stale_days DESC, lag_count DESC
`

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

// NewConsumerQuery 创建消费组查询实例
func NewConsumerQuery(db interfaces.DB) ConsumerQuery {
	return &consumerQueryMySQL{db: db}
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
		GenerationID int    `gorm:"column:generation_id"`
		LeaderID     string `gorm:"column:leader_id"`
		UpdatedAt    string `gorm:"column:updated_at"`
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

	// 获取成员信息
	var members []ConsumerMemberExtended
	err = q.db.WithContext(ctx).Table("mq_consumer_heartbeats").
		Select("consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat, offline_at").
		Where("group_id = ?", groupID).
		Where("offline = ? AND last_heartbeat > DATE_SUB(NOW(), INTERVAL 1 HOUR)", false).
		Order("offline ASC, last_heartbeat DESC, consumer_id ASC").
		Find(&members).Error
	if err != nil {
		return nil, err
	}
	result.Members = members

	// 获取消费进度
	var progress []struct {
		Topic                      string        `gorm:"column:topic"`
		Partition                  int           `gorm:"column:partition"`
		CommittedOffset            int64         `gorm:"column:committed_offset"`
		GenerationID               int           `gorm:"column:generation_id"`
		Metadata                   string        `gorm:"column:metadata"`
		UpdatedAt                  string        `gorm:"column:updated_at"`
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
	if err := q.db.WithContext(ctx).
		Model(&heartbeatrepo.HeartbeatPO{}).
		Order("offline ASC, group_id ASC, consumer_id ASC").
		Find(&heartbeats).Error; err != nil {
		return nil, err
	}

	timeoutCutoff := time.Now().Add(-consumerHeartbeatTimeout)
	result := make([]ConsumerMetrics, 0, len(heartbeats))
	for _, hb := range heartbeats {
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

// GetStaleProgress 列出消费严重滞后的进度行。
func (q *consumerQueryMySQL) GetStaleProgress(ctx context.Context, staleDays uint) ([]StaleProgressDTO, error) {
	type staleRow struct {
		GroupID           string    `gorm:"column:group_id"`
		Topic             string    `gorm:"column:topic"`
		Partition         uint      `gorm:"column:partition"`
		LastConsumedSeq   int64     `gorm:"column:last_consumed_seq"`
		ConsumedMsgAt     time.Time `gorm:"column:consumed_msg_at"`
		LatestMsgID       int64     `gorm:"column:latest_msg_id"`
		LatestMsgAt       time.Time `gorm:"column:latest_msg_at"`
		StaleDays         int       `gorm:"column:stale_days"`
		LagCount          int64     `gorm:"column:lag_count"`
		ProgressUpdatedAt time.Time `gorm:"column:progress_updated_at"`
	}

	var rows []staleRow
	if err := q.db.WithContext(ctx).Raw(staleProgressSQL, staleDays).Scan(&rows).Error; err != nil {
		return nil, err
	}

	result := make([]StaleProgressDTO, len(rows))
	for i, r := range rows {
		result[i] = StaleProgressDTO{
			GroupID:           r.GroupID,
			Topic:             r.Topic,
			Partition:         r.Partition,
			LastConsumedSeq:   r.LastConsumedSeq,
			ConsumedMsgAt:     r.ConsumedMsgAt,
			LatestMsgID:       r.LatestMsgID,
			LatestMsgAt:       r.LatestMsgAt,
			StaleDays:         r.StaleDays,
			LagCount:          r.LagCount,
			ProgressUpdatedAt: r.ProgressUpdatedAt,
		}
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
