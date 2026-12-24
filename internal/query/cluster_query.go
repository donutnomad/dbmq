package query

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"gorm.io/gorm"
)

// ClusterQuery 集群级别查询接口
type ClusterQuery interface {
	// GetClusterStats 获取集群统计信息
	GetClusterStats(ctx context.Context) (*ClusterStats, error)
	// GetBrokerStats 获取 Broker 统计信息
	GetBrokerStats(ctx context.Context) (*BrokerStats, error)
	// GetActiveConsumerCount 获取活跃消费者数量
	GetActiveConsumerCount(ctx context.Context, heartbeatTimeout time.Duration) (int, error)
	// GetActiveGroupCount 获取活跃消费组数量
	GetActiveGroupCount(ctx context.Context, heartbeatTimeout time.Duration) (int, error)
	// GetClusterMetrics 获取集群完整监控指标
	GetClusterMetrics(ctx context.Context) (*ClusterMetrics, error)
	// GetBrokerMetrics 获取 Broker 完整监控指标
	GetBrokerMetrics(ctx context.Context, startTime func() int64) (*BrokerMetrics, error)
	// GetTopicSummaryStats 获取 Topic 和分区汇总统计
	GetTopicSummaryStats(ctx context.Context) (*TopicSummaryStats, error)
	// GetConsumerGroupCount 获取消费组数量
	GetConsumerGroupCount(ctx context.Context) (int, error)
	// GetMessageTableStats 获取消息表元数据统计
	GetMessageTableStats(ctx context.Context) (*TableStats, error)
}

// clusterQueryMySQL 集群查询 MySQL 实现
type clusterQueryMySQL struct {
	db interfaces.DB
}

const topicSummaryStatsSelectSQL = "COUNT(*) AS topic_count, COALESCE(SUM(partition_count), 0) AS partition_count"
const consumerGroupCountTable = "mq_consumer_group_generations"

// NewClusterQuery 创建集群查询实例
func NewClusterQuery(db interfaces.DB) ClusterQuery {
	return &clusterQueryMySQL{db: db}
}

// getBasicStats 获取基础统计信息 (抽取的共享方法)
func (q *clusterQueryMySQL) getBasicStats(ctx context.Context) (topicCount int, partitionCount int, messageCount int64, err error) {
	var topics []topicrepo.TopicPO
	if err = q.db.WithContext(ctx).Find(&topics).Error; err != nil {
		return
	}

	topicCount = len(topics)
	for _, topic := range topics {
		partitionCount += int(topic.PartitionCount)
	}

	// 从批次表累加，远少于逐条统计消息表
	err = q.db.WithContext(ctx).Model(&messagerepo.BatchPO{}).
		Select("COALESCE(SUM(last_id - first_id + 1), 0)").Scan(&messageCount).Error
	return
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

// GetClusterStats 获取集群统计信息
func (q *clusterQueryMySQL) GetClusterStats(ctx context.Context) (*ClusterStats, error) {
	topicCount, partitionCount, messageCount, err := q.getBasicStats(ctx)
	if err != nil {
		return nil, err
	}

	return &ClusterStats{
		TopicCount:     topicCount,
		PartitionCount: partitionCount,
		MessageCount:   messageCount,
		Timestamp:      time.Now(),
	}, nil
}

// GetBrokerStats 获取 Broker 统计信息
func (q *clusterQueryMySQL) GetBrokerStats(ctx context.Context) (*BrokerStats, error) {
	topicCount, partitionCount, messageCount, err := q.getBasicStats(ctx)
	if err != nil {
		return nil, err
	}

	return &BrokerStats{
		TopicCount:     topicCount,
		PartitionCount: partitionCount,
		MessageCount:   messageCount,
	}, nil
}

// GetActiveConsumerCount 获取活跃消费者数量
func (q *clusterQueryMySQL) GetActiveConsumerCount(ctx context.Context, heartbeatTimeout time.Duration) (int, error) {
	var count int64
	err := q.db.WithContext(ctx).Model(&heartbeatrepo.HeartbeatPO{}).
		Where("offline = FALSE AND last_heartbeat > NOW(3) - INTERVAL ? MICROSECOND", heartbeatTimeout.Microseconds()).
		Count(&count).Error
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

// GetActiveGroupCount 获取活跃消费组数量
func (q *clusterQueryMySQL) GetActiveGroupCount(ctx context.Context, heartbeatTimeout time.Duration) (int, error) {
	var count int64
	err := q.db.WithContext(ctx).Model(&heartbeatrepo.HeartbeatPO{}).
		Where("offline = FALSE AND last_heartbeat > NOW(3) - INTERVAL ? MICROSECOND", heartbeatTimeout.Microseconds()).
		Distinct("group_id").
		Count(&count).Error
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

// GetClusterMetrics 获取集群完整监控指标
func (q *clusterQueryMySQL) GetClusterMetrics(ctx context.Context) (*ClusterMetrics, error) {
	// 获取集群统计信息
	clusterStats, err := q.GetClusterStats(ctx)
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

	// 获取活跃消费者数量
	activeConsumers, err := q.GetActiveConsumerCount(ctx, 30*time.Second)
	if err != nil {
		return nil, err
	}

	return &ClusterMetrics{
		ClusterID:       "dbmq-cluster",
		BrokerCount:     1, // DBMQ 是单实例
		TopicCount:      clusterStats.TopicCount,
		PartitionCount:  clusterStats.PartitionCount,
		MessageCount:    clusterStats.MessageCount,
		SizeBytes:       table.TotalBytes,
		ConsumerGroups:  groups,
		ActiveConsumers: activeConsumers,
		Timestamp:       clusterStats.Timestamp,
	}, nil
}

// GetBrokerMetrics 获取 Broker 完整监控指标
func (q *clusterQueryMySQL) GetBrokerMetrics(ctx context.Context, startTime func() int64) (*BrokerMetrics, error) {
	brokerStats, err := q.GetBrokerStats(ctx)
	if err != nil {
		return nil, err
	}

	var uptime int64
	if startTime != nil {
		uptime = time.Now().Unix() - startTime()
	} else {
		// 默认 24 小时
		uptime = int64(24 * time.Hour.Seconds())
	}

	return &BrokerMetrics{
		BrokerID:       0,
		Host:           "localhost",
		Port:           9092,
		IsController:   true,
		TopicCount:     brokerStats.TopicCount,
		PartitionCount: brokerStats.PartitionCount,
		MessageCount:   brokerStats.MessageCount,
		Version:        "",
		LastUpdated:    time.Now(),
		Uptime:         uptime,
	}, nil
}
