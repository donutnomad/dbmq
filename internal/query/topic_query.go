package query

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
)

// TopicQuery Topic 查询接口
type TopicQuery interface {
	// GetPartitionStats 获取指定分区的统计信息
	GetPartitionStats(ctx context.Context, topicName string, partition uint) (*PartitionStats, error)
	// GetTopicStats 获取 Topic 的统计信息 (包含所有分区)
	GetTopicStats(ctx context.Context, topicName string, partitionCount uint) (*TopicStats, error)
	// GetPartitionMessageCount 获取分区消息数量
	GetPartitionMessageCount(ctx context.Context, topicName string, partition uint) (int64, error)
	// GetPartitionSizeBytes 获取分区存储大小
	GetPartitionSizeBytes(ctx context.Context, topicName string, partition uint) (int64, error)
	// GetTopicMetrics 获取 Topic 完整监控指标
	GetTopicMetrics(ctx context.Context, topicName string) (*TopicMetrics, error)
	// GetAllTopicsMetrics 获取所有 Topic 监控指标
	GetAllTopicsMetrics(ctx context.Context) ([]TopicMetrics, error)
	// GetAllTopicPartitionStats 获取所有 Topic 的分区统计
	GetAllTopicPartitionStats(ctx context.Context) (map[string][]PartitionStats, error)
}

// topicQueryMySQL Topic 查询 MySQL 实现
type topicQueryMySQL struct {
	db interfaces.DB

	// 各 Topic 统计的缓存，键为小写的 Topic 名，见 topicTotals
	totalsMu     sync.Mutex
	totals       map[string]TopicStats
	totalsExpire time.Time
}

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

// GetTopicStats 获取 Topic 的统计信息 (包含所有分区)
func (q *topicQueryMySQL) GetTopicStats(ctx context.Context, topicName string, partitionCount uint) (*TopicStats, error) {
	batches, err := loadBatchStats(q.db.WithContext(ctx), "topic = ?", topicName)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}
	keys := make([]lagLookupKey, partitionCount)
	for i := range keys {
		keys[i] = lagLookupKey{topicName, uint(i)}
	}
	times, err := loadPartitionTimes(q.db.WithContext(ctx), keys)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}

	stats := &TopicStats{Partitions: make([]PartitionStats, partitionCount)}
	for i := range partitionCount {
		partition := batches.get(topicName, i).partitionStats(times[keys[i]])
		stats.Partitions[i] = partition
		stats.TotalMessages += partition.MessageCount
		stats.TotalSize += partition.SizeBytes
		stats.LatestOffset = max(stats.LatestOffset, partition.LastMessageID)
	}
	return stats, nil
}

// GetPartitionMessageCount 获取分区消息数量
func (q *topicQueryMySQL) GetPartitionMessageCount(ctx context.Context, topicName string, partition uint) (int64, error) {
	stats, err := q.GetPartitionStats(ctx, topicName, partition)
	if err != nil {
		return 0, err
	}
	return stats.MessageCount, nil
}

// GetPartitionSizeBytes 获取分区存储大小
func (q *topicQueryMySQL) GetPartitionSizeBytes(ctx context.Context, topicName string, partition uint) (int64, error) {
	stats, err := q.GetPartitionStats(ctx, topicName, partition)
	if err != nil {
		return 0, err
	}
	return stats.SizeBytes, nil
}

// GetTopicMetrics 获取 Topic 完整监控指标
func (q *topicQueryMySQL) GetTopicMetrics(ctx context.Context, topicName string) (*TopicMetrics, error) {
	// 获取 Topic 基本信息
	var topicPO topicrepo.TopicPO
	if err := q.db.WithContext(ctx).Where("topic_name = ?", topicName).First(&topicPO).Error; err != nil {
		return nil, fmt.Errorf("failed to get topic %s: %w", topicName, err)
	}

	metrics := &TopicMetrics{
		TopicName:      topicPO.TopicName,
		PartitionCount: int(topicPO.PartitionCount),
		CreatedAt:      topicPO.CreatedAt,
		Config:         make(map[string]string),
	}

	// 解析 Topic 配置
	configMap := topicPO.Configs
	if len(configMap) > 0 {
		var config map[string]any
		if err := json.Unmarshal(configMap, &config); err == nil {
			for k, v := range config {
				metrics.Config[k] = fmt.Sprintf("%v", v)
			}
		}
	}

	// 获取 Topic 统计信息
	topicStats, err := q.GetTopicStats(ctx, topicName, topicPO.PartitionCount)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}

	// 转换分区信息
	partitions := make([]PartitionMetricsDTO, len(topicStats.Partitions))
	for i, p := range topicStats.Partitions {
		partitions[i] = PartitionMetricsDTO{
			Partition:      int(p.Partition),
			FirstMessageID: p.FirstMessageID,
			LatestOffset:   p.LastMessageID,
			MessageCount:   p.MessageCount,
			SizeBytes:      p.SizeBytes,
		}
	}

	metrics.Partitions = partitions
	metrics.MessageCount = topicStats.TotalMessages
	metrics.SizeBytes = topicStats.TotalSize
	metrics.LatestOffset = topicStats.LatestOffset

	return metrics, nil
}

// GetAllTopicsMetrics 获取所有 Topic 监控指标
func (q *topicQueryMySQL) GetAllTopicsMetrics(ctx context.Context) ([]TopicMetrics, error) {
	var topics []topicrepo.TopicPO
	if err := q.db.WithContext(ctx).Find(&topics).Error; err != nil {
		return nil, fmt.Errorf("failed to get all topics: %w", err)
	}
	if len(topics) == 0 {
		return nil, nil
	}

	totals, err := q.topicTotals(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get topic stats: %w", err)
	}

	metricsSlice := make([]TopicMetrics, 0, len(topics))
	for _, t := range topics {
		metrics := TopicMetrics{
			TopicName:      t.TopicName,
			PartitionCount: int(t.PartitionCount),
			MessageCount:   totals[strings.ToLower(t.TopicName)].TotalMessages,
			SizeBytes:      totals[strings.ToLower(t.TopicName)].TotalSize,
			LatestOffset:   totals[strings.ToLower(t.TopicName)].LatestOffset,
			CreatedAt:      t.CreatedAt,
			Config:         make(map[string]string),
		}

		// 解析 Topic 配置
		if len(t.Configs) > 0 {
			var config map[string]any
			if err := json.Unmarshal(t.Configs, &config); err == nil {
				for k, v := range config {
					metrics.Config[k] = fmt.Sprintf("%v", v)
				}
			}
		}

		partitions := make([]PartitionMetricsDTO, t.PartitionCount)
		for i := range t.PartitionCount {
			partitions[i] = PartitionMetricsDTO{Partition: int(i), FirstMessageID: -1, LatestOffset: -1}
		}
		metrics.Partitions = partitions
		metricsSlice = append(metricsSlice, metrics)
	}

	return metricsSlice, nil
}

// topicTotals 返回各 Topic 的消息总数与大小（不含分区明细），键为小写的 Topic 名。
// 需要扫描整个批次表，而仪表板每隔几秒刷新一次，因此缓存结果，使其最多占用约 2% 的时间
func (q *topicQueryMySQL) topicTotals(ctx context.Context) (map[string]TopicStats, error) {
	q.totalsMu.Lock()
	defer q.totalsMu.Unlock()
	if time.Now().Before(q.totalsExpire) {
		return q.totals, nil
	}
	start := time.Now()
	batches, err := loadBatchStats(q.db.WithContext(ctx), "")
	if err != nil {
		return nil, err
	}
	totals := make(map[string]TopicStats)
	for _, row := range batches.exact {
		name := strings.ToLower(row.Topic)
		t := totals[name]
		t.TotalMessages += row.MessageCount
		t.TotalSize += row.SizeBytes
		t.LatestOffset = max(t.LatestOffset, row.LastSeq)
		totals[name] = t
	}
	q.totals, q.totalsExpire = totals, time.Now().Add(50*time.Since(start))
	return totals, nil
}

func (q *topicQueryMySQL) GetAllTopicPartitionStats(ctx context.Context) (map[string][]PartitionStats, error) {
	batches, err := loadBatchStats(q.db.WithContext(ctx), "")
	if err != nil {
		return nil, fmt.Errorf("failed to get partition stats: %w", err)
	}
	times, err := loadPartitionTimes(q.db.WithContext(ctx), slices.Collect(maps.Keys(batches.exact)))
	if err != nil {
		return nil, fmt.Errorf("failed to get partition stats: %w", err)
	}
	statsByTopic := make(map[string][]PartitionStats)
	for key, row := range batches.exact {
		statsByTopic[row.Topic] = append(statsByTopic[row.Topic], row.partitionStats(times[key]))
	}
	for _, partitions := range statsByTopic {
		slices.SortFunc(partitions, func(a, b PartitionStats) int { return cmp.Compare(a.Partition, b.Partition) })
	}
	return statsByTopic, nil
}
