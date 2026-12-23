package query

import (
	"fmt"
	"math"
	"slices"

	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"gorm.io/gorm"
)

type partitionLagCounts struct {
	ConsumedCount int64
	LagCount      int64
}

// seqPosition 分区中的一个消费位置
type seqPosition struct {
	partition lagLookupKey
	seq       int64
}

// loadLagCounts 统计每条进度的已消费与积压数量，返回值与 progress 一一对应。
// 已消费区间为 [subscription_start_watermark, last_consumed_seq]，两端均包含。
// 尚未编号的消息必然未被消费，计入积压；编号器停摆时积压会随之上升。
//
// stats 须与本次查询处于同一快照；为 nil 时不计算已消费数量，从而无需扫描已消费的部分。
func loadLagCounts(tx *gorm.DB, progress []consumerprogressrepo.ProgressPO, stats *batchStatsMap) ([]partitionLagCounts, error) {
	positions := make([]seqPosition, 0, len(progress)*2)
	for _, p := range progress {
		key := lagLookupKey{p.Topic, p.Partition}
		positions = append(positions, seqPosition{key, p.LastConsumedSeq})
		if stats != nil {
			positions = append(positions, seqPosition{key, p.SubscriptionStartWatermark - 1})
		}
	}
	after, err := countAfter(tx, positions, stats)
	if err != nil {
		return nil, err
	}
	unnumbered, err := countUnnumbered(tx)
	if err != nil {
		return nil, err
	}

	counts := make([]partitionLagCounts, len(progress))
	for i, p := range progress {
		key := lagLookupKey{p.Topic, p.Partition}
		remaining := after[seqPosition{key, p.LastConsumedSeq}]
		pending, _ := unnumbered.lookup(p.Topic, p.Partition)
		counts[i].LagCount = remaining + pending
		if stats != nil {
			counts[i].ConsumedCount = max(0, after[seqPosition{key, p.SubscriptionStartWatermark - 1}]-remaining)
		}
	}
	return counts, nil
}

// countAfter 统计各位置之后（不含该位置）已编号的消息数。
// 同一分区以相邻位置分段，每段只扫描一次再逐段累加，因此扫描的批次数取决于最大积压，与消费组数量无关。
// stats 可为 nil；提供时，位于分区首尾之外的位置直接得出结果，不再扫描。
func countAfter(tx *gorm.DB, positions []seqPosition, stats *batchStatsMap) (map[seqPosition]int64, error) {
	result := make(map[seqPosition]int64, len(positions))
	seqs := make(map[lagLookupKey][]int64)
	for _, pos := range positions {
		if stats != nil {
			s := stats.get(pos.partition.Topic, pos.partition.Partition)
			if pos.seq >= s.LastSeq {
				result[pos] = 0
				continue
			}
			if pos.seq < s.FirstSeq {
				result[pos] = s.NumberedCount
				continue
			}
		}
		seqs[pos.partition] = append(seqs[pos.partition], pos.seq)
	}

	type segment struct {
		seqPosition
		end int64 // 含
	}
	type segmentCount struct {
		Idx    int    `gorm:"column:idx"`
		Count  int64  `gorm:"column:message_count"`
		Before *int64 `gorm:"column:before_first"` // 段内首个批次的首条消息的 seq 减一
	}
	var segments []segment // 同一分区的各段相邻，位置降序
	for partition, list := range seqs {
		slices.Sort(list)
		list = slices.Compact(list)
		end := int64(math.MaxInt64)
		for _, seq := range slices.Backward(list) {
			segments = append(segments, segment{seqPosition{partition, seq}, end})
			end = seq
		}
	}
	counts := make(map[segment]segmentCount, len(segments))
	// FORCE INDEX 且以常量作为边界，才能只扫描积压部分
	err := unionAll(tx, segments, func(i int, s segment) (string, []any) {
		return fmt.Sprintf("SELECT %d AS idx, COALESCE(SUM(`last_id` - `first_id` + 1), 0) AS message_count, MIN(`last_seq` - (`last_id` - `first_id`)) - 1 AS before_first"+
			" FROM "+messagerepo.BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
			" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > (%d) AND `last_seq` <= %d", i, s.seq, s.end), []any{s.partition.Topic, s.partition.Partition}
	}, func(s segment, c segmentCount) { counts[s] = c }, func(c segmentCount) int { return c.Idx })
	if err != nil {
		return nil, err
	}

	var total, before int64
	for i, s := range segments {
		if i == 0 || s.partition != segments[i-1].partition {
			total, before = 0, math.MaxInt64
		}
		total += counts[s].Count
		if b := counts[s].Before; b != nil {
			before = *b
		}
		// 位置可能落在其后首个批次的中间，减去该批次中不晚于此位置的部分
		result[s.seqPosition] = total - max(0, s.seq-before)
	}
	return result, nil
}

// countUnnumbered 统计各分区尚未编号的消息数，正常情况下只有极少数
func countUnnumbered(tx *gorm.DB) (partitionMap[int64], error) {
	counts := newPartitionMap[int64]()
	var rows []struct {
		Topic     string `gorm:"column:topic"`
		Partition uint   `gorm:"column:partition"`
		Count     int64  `gorm:"column:message_count"`
	}
	err := tx.Raw("SELECT `topic`, `partition`, SUM(`last_id` - `first_id` + 1) AS message_count FROM " + messagerepo.BatchPO{}.TableName() +
		" FORCE INDEX (`idx_last_seq`) WHERE `last_seq` IS NULL GROUP BY `topic`, `partition`").Scan(&rows).Error
	for _, row := range rows {
		counts.set(row.Topic, row.Partition, row.Count)
	}
	return counts, err
}

// buildPartitionLagMetrics progress 的 UpdatedAt 为零值表示消费组在该分区没有进度，见 withMissing
func buildPartitionLagMetrics(topicName string, partition int, progress *consumerprogressrepo.ProgressPO, stats batchStats, counts partitionLagCounts) PartitionLagMetrics {
	metrics := PartitionLagMetrics{
		Topic:             topicName,
		Partition:         partition,
		CurrentOffset:     -1,
		LatestOffset:      stats.LastSeq,
		Lag:               counts.LagCount,
		TotalMessageCount: stats.MessageCount,
		FirstMessageID:    stats.FirstSeq,
		LastMessageId:     stats.LastSeq,
		SizeBytes:         stats.SizeBytes,
		ConsumedMessages:  counts.ConsumedCount,
		RemainingMessages: counts.LagCount,
	}
	if !progress.UpdatedAt.IsZero() {
		metrics.CurrentOffset = progress.LastConsumedSeq
		metrics.LatestOffset = max(stats.LastSeq, progress.LastConsumedSeq) // 消息可能已全部清理
		metrics.SubscriptionStartWatermark = progress.SubscriptionStartWatermark
		metrics.UpdatedAt = progress.UpdatedAt.UnixMilli()
	}
	if total := counts.ConsumedCount + counts.LagCount; total > 0 {
		metrics.ConsumedPercentage = float64(counts.ConsumedCount) / float64(total) * 100
	} else if !progress.UpdatedAt.IsZero() { // 已全部消费并清理
		metrics.ConsumedPercentage = 100
	}
	return metrics
}
