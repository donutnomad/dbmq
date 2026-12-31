package query

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/samber/lo"
)

// ConsumerQuery 消费组查询接口
type ConsumerQuery interface {
	// GroupExists 消费组是否存在：有代际、成员、消费进度或手动分配规则
	GroupExists(ctx context.Context, groupID string) (exists bool, err error)
	// GetConsumerGroupMetrics 获取单个消费组的成员与各分区的积压。成员含最近一小时内心跳超时的
	GetConsumerGroupMetrics(ctx context.Context, groupID string) (*ConsumerGroupMetrics, error)
	// GetAllConsumerGroupsSummary 获取所有消费组的在线成员与总积压，不含分区明细
	GetAllConsumerGroupsSummary(ctx context.Context) ([]ConsumerGroupMetrics, error)
	// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组，只含该 Topic 的积压与分配
	GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error)
	// GetTopicSubscribers 返回订阅了 Topic 的消费组：有在线成员订阅的，以及没有在线成员但有消费进度的
	GetTopicSubscribers(ctx context.Context, topic string) ([]string, error)
	// GetStaleProgress 列出消费严重滞后的进度。
	// staleDays 表示进度上次消费的消息时间与该 partition 最新消息时间相差至少多少天才视为 stale。
	GetStaleProgress(ctx context.Context, staleDays uint) ([]StaleProgressDTO, error)
	// GetDetachedProgress 列出孤立残留进度（progress.group_id 在 mq_consumer_group_generations 中已不存在）。
	GetDetachedProgress(ctx context.Context) ([]DetachedProgressDTO, error)
	// GetAllConsumers 获取所有消费者信息
	GetAllConsumers(ctx context.Context) ([]ConsumerMember, error)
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

func (q *consumerQueryMySQL) GetAllConsumers(ctx context.Context) ([]ConsumerMember, error) {
	var heartbeats []heartbeatrepo.HeartbeatPO
	if err := q.db.WithContext(ctx).Find(&heartbeats).Error; err != nil {
		return nil, err
	}
	return newMembers(ctx, q.db, heartbeats)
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
