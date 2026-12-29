package query

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"gorm.io/gorm"
)

// ClusterQuery 集群级别查询接口
type ClusterQuery interface {
	// GetClusterMetrics 获取集群完整监控指标
	GetClusterMetrics(ctx context.Context) (*ClusterMetrics, error)
	// GetTopicSummaryStats 获取 Topic 和分区汇总统计
	GetTopicSummaryStats(ctx context.Context) (*TopicSummaryStats, error)
	// GetConsumerGroupCount 获取消费组数量
	GetConsumerGroupCount(ctx context.Context) (int, error)
	// GetMessageTableStats 获取消息表元数据统计
	GetMessageTableStats(ctx context.Context) (*TableStats, error)
}

// clusterQueryMySQL 集群查询 MySQL 实现
type clusterQueryMySQL struct {
	db       interfaces.DB
	messages cached[int64] // 消息总数
	pending  cached[int64] // 待转发的消息数
}

const topicSummaryStatsSelectSQL = "COUNT(*) AS topic_count, COALESCE(SUM(partition_count), 0) AS partition_count"
const consumerGroupCountTable = "mq_consumer_group_generations"

// NewClusterQuery 创建集群查询实例
func NewClusterQuery(db interfaces.DB) ClusterQuery {
	return &clusterQueryMySQL{db: db}
}

func (q *clusterQueryMySQL) GetMessageTableStats(ctx context.Context) (*TableStats, error) {
	var stats TableStats
	err := q.db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		conn = conn.Session(&gorm.Session{}) // 否则查询失败后，conn 带着该错误，不会执行恢复会话的语句
		// MySQL 默认把这些统计缓存 24 小时
		if err := conn.Exec("SET @dbmq_stats_expiry = @@SESSION.information_schema_stats_expiry, SESSION information_schema_stats_expiry = 0").Error; err != nil {
			return err
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			conn.WithContext(ctx).Exec("SET SESSION information_schema_stats_expiry = @dbmq_stats_expiry")
		}()
		return conn.Raw(`
			SELECT
				COALESCE(TABLE_ROWS, 0) AS estimated_rows,
				COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) AS total_bytes
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = ?
		`, messagerepo.MessagePO{}.TableName()).Scan(&stats).Error
	})
	if err != nil {
		return nil, err
	}
	return &stats, nil
}

func (q *clusterQueryMySQL) GetTopicSummaryStats(ctx context.Context) (*TopicSummaryStats, error) {
	var stats TopicSummaryStats
	err := q.db.WithContext(ctx).Model(&topicrepo.TopicPO{}).
		Select(topicSummaryStatsSelectSQL).
		Scan(&stats).Error
	if err != nil {
		return nil, err
	}
	return &stats, nil
}

func (q *clusterQueryMySQL) GetConsumerGroupCount(ctx context.Context) (int, error) {
	var count int64
	err := q.db.WithContext(ctx).
		Table(consumerGroupCountTable).
		Count(&count).Error
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

// GetClusterMetrics 获取集群完整监控指标
func (q *clusterQueryMySQL) GetClusterMetrics(ctx context.Context) (*ClusterMetrics, error) {
	topics, err := q.GetTopicSummaryStats(ctx)
	if err != nil {
		return nil, err
	}
	// 需要扫描整个批次表，而页面会自动刷新，因此缓存结果
	messages, err := q.messages.get(ctx, 50, time.Minute, func() (n int64, err error) {
		err = q.db.WithContext(ctx).Model(&messagerepo.BatchPO{}).
			Select("COALESCE(SUM(last_id - first_id + 1), 0)").Scan(&n).Error
		return n, err
	})
	if err != nil {
		return nil, err
	}

	pending, err := q.pending.get(ctx, 50, time.Minute, func() (n int64, err error) {
		err = q.db.WithContext(ctx).Model(&inboxrepo.InboxPO{}).Where("`pending` = 1").Count(&n).Error
		return n, err
	})
	if err != nil {
		return nil, err
	}

	groups, err := q.GetConsumerGroupCount(ctx)
	if err != nil {
		return nil, err
	}
	table, err := q.GetMessageTableStats(ctx)
	if err != nil {
		return nil, err
	}

	return &ClusterMetrics{
		TopicCount:     topics.TopicCount,
		PartitionCount: topics.PartitionCount,
		MessageCount:   messages,
		SizeBytes:      table.TotalBytes,
		ConsumerGroups: groups,
		Pending:        pending,
	}, nil
}
