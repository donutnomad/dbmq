package query

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

// TopicQuery Topic 查询接口
type TopicQuery interface {
	// GetPartitionStats 获取指定分区的统计信息
	GetPartitionStats(ctx context.Context, topicName string, partition uint) (*PartitionStats, error)
	// GetTopicMetrics 获取 Topic 的统计，含每个分区的明细
	GetTopicMetrics(ctx context.Context, topicName string) (*TopicMetrics, error)
	// GetAllTopicsMetrics 获取所有 Topic 的统计。withPartitions 为 false 时不含分区明细，开销较小
	GetAllTopicsMetrics(ctx context.Context, withPartitions bool) ([]TopicMetrics, error)
}

// topicQueryMySQL Topic 查询 MySQL 实现
type topicQueryMySQL struct {
	db interfaces.DB

	totals cached[map[string]topicTotal] // 见 topicTotals
}

type topicTotal struct{ messages, size int64 }

// NewTopicQuery 创建 Topic 查询实例
func NewTopicQuery(db interfaces.DB) TopicQuery {
	return &topicQueryMySQL{db: db}
}

// GetPartitionStats 获取指定分区的统计信息
func (q *topicQueryMySQL) GetPartitionStats(ctx context.Context, topicName string, partition uint) (*PartitionStats, error) {
	key := lagLookupKey{topicName, partition}
	batches, err := loadBatchStats(q.db.WithContext(ctx), "topic = ? AND `partition` = ?", topicName, partition)
	if err != nil {
		return nil, err
	}
	times, err := loadPartitionTimes(q.db.WithContext(ctx), []lagLookupKey{key})
	if err != nil {
		return nil, err
	}
	stats := batches.get(topicName, partition).partitionStats(times[key])
	return &stats, nil
}

// GetTopicMetrics 获取 Topic 的统计，含每个分区的明细
func (q *topicQueryMySQL) GetTopicMetrics(ctx context.Context, topicName string) (*TopicMetrics, error) {
	var topic topicrepo.TopicPO
	if err := q.db.WithContext(ctx).Where("topic_name = ?", topicName).First(&topic).Error; err != nil {
		return nil, fmt.Errorf("failed to get topic %s: %w", topicName, err)
	}
	metrics, err := loadTopicMetrics(q.db.WithContext(ctx), []topicrepo.TopicPO{topic}, "topic = ?", topicName)
	if err != nil {
		return nil, err
	}
	return &metrics[0], nil
}

// GetAllTopicsMetrics 获取所有 Topic 的统计
func (q *topicQueryMySQL) GetAllTopicsMetrics(ctx context.Context, withPartitions bool) ([]TopicMetrics, error) {
	var topics []topicrepo.TopicPO
	if err := q.db.WithContext(ctx).Find(&topics).Error; err != nil {
		return nil, fmt.Errorf("failed to get all topics: %w", err)
	}
	if len(topics) == 0 {
		return nil, nil
	}
	if withPartitions {
		return loadTopicMetrics(q.db.WithContext(ctx), topics, "")
	}

	totals, err := q.topicTotals(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}
	return lo.Map(topics, func(t topicrepo.TopicPO, _ int) TopicMetrics {
		m := newTopicMetrics(t)
		total := totals[utils.FoldCase(t.TopicName)]
		m.MessageCount, m.SizeBytes = total.messages, total.size
		return m
	}), nil
}

func newTopicMetrics(t topicrepo.TopicPO) TopicMetrics {
	return TopicMetrics{TopicName: t.TopicName, PartitionCount: int(t.PartitionCount), CreatedAt: t.CreatedAt}
}

// loadTopicMetrics 统计 topics 的每个分区，返回值与 topics 一一对应。where 限定读取批次表的范围，见 loadBatchStats
func loadTopicMetrics(tx *gorm.DB, topics []topicrepo.TopicPO, where string, args ...any) ([]TopicMetrics, error) {
	batches, err := loadBatchStats(tx, where, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}
	times, err := loadPartitionTimes(tx, slices.Collect(maps.Keys(batches.exact)))
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}
	return lo.Map(topics, func(t topicrepo.TopicPO, _ int) TopicMetrics {
		m := newTopicMetrics(t)
		m.Partitions = make([]PartitionStats, t.PartitionCount)
		for i := range m.Partitions {
			batch := batches.get(t.TopicName, uint(i))
			m.Partitions[i] = batch.partitionStats(times[lagLookupKey{batch.Topic, batch.Partition}])
			m.MessageCount += batch.MessageCount
			m.SizeBytes += batch.SizeBytes
		}
		return m
	}), nil
}

// topicTotals 返回各 Topic 的消息总数与大小，键为 utils.FoldCase 处理后的 Topic 名。
// 需要扫描整个批次表，而仪表板每隔几秒刷新一次，因此缓存结果
func (q *topicQueryMySQL) topicTotals(ctx context.Context) (map[string]topicTotal, error) {
	return q.totals.get(ctx, 50, time.Minute, func() (map[string]topicTotal, error) {
		batches, err := loadBatchStats(q.db.WithContext(ctx), "")
		if err != nil {
			return nil, err
		}
		totals := make(map[string]topicTotal)
		for _, row := range batches.exact {
			name := utils.FoldCase(row.Topic)
			t := totals[name]
			t.messages += row.MessageCount
			t.size += row.SizeBytes
			totals[name] = t
		}
		return totals, nil
	})
}
