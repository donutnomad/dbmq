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
}

// clusterQueryMySQL 集群查询 MySQL 实现
type clusterQueryMySQL struct {
	db       interfaces.DB
	messages cached[int64] // 消息总数
	pending  cached[int64] // 待转发的消息数
}

// NewClusterQuery 创建集群查询实例
func NewClusterQuery(db interfaces.DB) ClusterQuery {
	return &clusterQueryMySQL{db: db}
}

// messageTableBytes 返回消息表的数据与索引大小
func (q *clusterQueryMySQL) messageTableBytes(ctx context.Context) (bytes int64, err error) {
	err = q.db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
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
			SELECT COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0)
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		`, messagerepo.MessagePO{}.TableName()).Scan(&bytes).Error
	})
	return bytes, err
}

// GetClusterMetrics 获取集群完整监控指标
func (q *clusterQueryMySQL) GetClusterMetrics(ctx context.Context) (*ClusterMetrics, error) {
	var topics struct{ TopicCount, PartitionCount int }
	if err := q.db.WithContext(ctx).Model(&topicrepo.TopicPO{}).
		Select("COUNT(*) AS topic_count, COALESCE(SUM(partition_count), 0) AS partition_count").Scan(&topics).Error; err != nil {
		return nil, err
	}
	var groups int64
	if err := q.db.WithContext(ctx).Table("mq_consumer_group_generations").Count(&groups).Error; err != nil {
		return nil, err
	}
	// 需要扫描整个批次表，而页面会自动刷新，因此缓存结果
	messages, err := q.messages.get(ctx, 50, func(ctx context.Context) (n int64, err error) {
		err = q.db.WithContext(ctx).Model(&messagerepo.BatchPO{}).
			Select("COALESCE(SUM(last_id - first_id + 1), 0)").Scan(&n).Error
		return n, err
	})
	if err != nil {
		return nil, err
	}
	pending, err := q.pending.get(ctx, 50, func(ctx context.Context) (n int64, err error) {
		err = q.db.WithContext(ctx).Model(&inboxrepo.InboxPO{}).Where("`pending` = 1").Count(&n).Error
		return n, err
	})
	if err != nil {
		return nil, err
	}
	bytes, err := q.messageTableBytes(ctx)
	if err != nil {
		return nil, err
	}

	return &ClusterMetrics{
		TopicCount:     topics.TopicCount,
		PartitionCount: topics.PartitionCount,
		MessageCount:   messages,
		SizeBytes:      bytes,
		ConsumerGroups: int(groups),
		Pending:        pending,
	}, nil
}
