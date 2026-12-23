package query

import (
	"fmt"
	"slices"
	"strings"

	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"gorm.io/gorm"
)

const (
	lagScansPerQuery    = 50  // 单条 SQL 中 UNION ALL 的分支数
	lagPositionsPerScan = 200 // 单次扫描同时计算的位置数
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
// 同一分区的所有位置合并为一次扫描，起点为其中最小的位置，因此开销取决于最大积压，与消费组数量无关。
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

	type scan struct {
		partition lagLookupKey
		seqs      []int64 // 升序
	}
	var scans []scan
	for partition, list := range seqs {
		slices.Sort(list)
		for chunk := range slices.Chunk(slices.Compact(list), lagPositionsPerScan) {
			scans = append(scans, scan{partition, chunk})
		}
	}

	query := func(scans []scan) error {
		width := 0
		for _, s := range scans {
			width = max(width, len(s.seqs))
		}
		var sb strings.Builder
		var args []any
		for i, s := range scans {
			if i > 0 {
				sb.WriteString(" UNION ALL ")
			}
			fmt.Fprintf(&sb, "(SELECT %d", i)
			for col := range width {
				// UNION 各分支列数必须相同，不足的列重复最后一个位置
				seq := s.seqs[min(col, len(s.seqs)-1)]
				fmt.Fprintf(&sb, ", COALESCE(SUM(LEAST(`last_id` - `first_id` + 1, GREATEST(0, `last_seq` - (%d)))), 0)", seq)
			}
			// FORCE INDEX 且以常量作为下界，才能只扫描积压部分
			fmt.Fprintf(&sb, " FROM "+messagerepo.BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
				" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > (%d))", s.seqs[0])
			args = append(args, s.partition.Topic, s.partition.Partition)
		}

		rows, err := tx.Raw(sb.String(), args...).Rows()
		if err != nil {
			return err
		}
		defer rows.Close()
		values := make([]int64, width+1)
		dest := make([]any, len(values))
		for i := range values {
			dest[i] = &values[i]
		}
		for rows.Next() {
			if err := rows.Scan(dest...); err != nil {
				return err
			}
			s := scans[values[0]]
			for i, seq := range s.seqs {
				result[seqPosition{s.partition, seq}] = values[i+1]
			}
		}
		return rows.Err()
	}
	for chunk := range slices.Chunk(scans, lagScansPerQuery) {
		if err := query(chunk); err != nil {
			return nil, err
		}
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

// buildPartitionLagMetrics progress 为 nil 表示消费组在该分区没有进度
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
	if progress != nil {
		metrics.CurrentOffset = progress.LastConsumedSeq
		metrics.SubscriptionStartWatermark = progress.SubscriptionStartWatermark
		metrics.UpdatedAt = progress.UpdatedAt.UnixMilli()
	}
	if total := counts.ConsumedCount + counts.LagCount; total > 0 {
		metrics.ConsumedPercentage = float64(counts.ConsumedCount) / float64(total) * 100
	}
	return metrics
}
