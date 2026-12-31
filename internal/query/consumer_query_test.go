package query

import (
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/stretchr/testify/require"
)

func TestNewPartitionLag(t *testing.T) {
	now := time.Unix(1710000000, 0)
	progress := consumerprogressrepo.ProgressPO{
		Topic: "orders", Partition: 3, LastConsumedSeq: 42, SubscriptionStartWatermark: 10, GenerationID: 7, Metadata: "m", UpdatedAt: now,
	}
	stats := batchStats{FirstSeq: 8, LastSeq: 77, MessageCount: 123, SizeBytes: 456}

	lag := newPartitionLag(progress, stats, partitionLagCounts{ConsumedCount: 12, LagCount: 5})
	require.InDelta(t, 70.588235, lag.ConsumedPercentage, 0.0001)
	lag.ConsumedPercentage = 0
	require.Equal(t, PartitionLagMetrics{
		Topic: "orders", Partition: 3, CurrentOffset: 42, LatestOffset: 77, Lag: 5, SubscriptionStartWatermark: 10,
		TotalMessageCount: 123, FirstMessageID: 8, LastMessageID: 77, SizeBytes: 456, ConsumedMessages: 12,
		Metadata: "m", GenerationID: 7, UpdatedAt: now,
	}, lag)

	// 已全部消费并清理
	lag = newPartitionLag(progress, batchStats{FirstSeq: -1, LastSeq: -1}, partitionLagCounts{})
	require.EqualValues(t, 42, lag.LatestOffset)
	require.EqualValues(t, 100, lag.ConsumedPercentage)
}

func TestNewPartitionLag_WithoutProgress(t *testing.T) {
	lag := newPartitionLag(consumerprogressrepo.ProgressPO{Topic: "orders", Partition: 1, LastConsumedSeq: -1},
		batchStats{FirstSeq: 1, LastSeq: 99, MessageCount: 120}, partitionLagCounts{LagCount: 120})
	require.Equal(t, PartitionLagMetrics{
		Topic: "orders", Partition: 1, CurrentOffset: -1, LatestOffset: 99, Lag: 120, TotalMessageCount: 120, FirstMessageID: 1, LastMessageID: 99,
	}, lag)
}

func TestDetachedProgressSQLContainsCoreClauses(t *testing.T) {
	// 必须 LEFT JOIN generations 表
	require.Contains(t, detachedProgressSQL, "LEFT JOIN mq_consumer_group_generations")
	// 通过 group_id IS NULL 识别 detached
	require.Contains(t, detachedProgressSQL, "g.group_id IS NULL")
}
