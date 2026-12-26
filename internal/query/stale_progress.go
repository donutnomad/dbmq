package query

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

// GetStaleProgress 列出消费严重滞后的进度行，最严重的在前。
//
// 判定：last_consumed_seq >= 0，且分区最新消息的时间与已消费到的消息的时间相差至少 staleDays 天。
// 若已消费到的消息已被清理则不列出：清理以最低消费位置为界，说明该进度已不是瓶颈。
//
// 逐个分区、逐个位置以常量查询，每次只读索引中的一条。写成一条带关联子查询的 SQL 时，
// 优化器不会利用索引顺序，每行进度都要扫描并排序整个分区。
func (q *consumerQueryMySQL) GetStaleProgress(ctx context.Context, staleDays uint) ([]StaleProgressDTO, error) {
	var result []StaleProgressDTO
	var stale []consumerprogressrepo.ProgressPO // 与 result 一一对应
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		var progress []consumerprogressrepo.ProgressPO
		if err := tx.Where("last_consumed_seq >= 0").Find(&progress).Error; err != nil {
			return err
		}
		var partitions []lagLookupKey
		var positions []seqPosition
		for _, p := range progress {
			key := lagLookupKey{p.Topic, p.Partition}
			partitions = append(partitions, key)
			positions = append(positions, seqPosition{key, p.LastConsumedSeq})
		}
		latest, err := loadLatest(tx, partitions)
		if err != nil {
			return err
		}
		consumedAt, err := loadConsumedAt(tx, positions)
		if err != nil {
			return err
		}
		for i, p := range progress {
			last, consumed := latest[partitions[i]], consumedAt[positions[i]]
			if last.MaxSeq == nil || last.MaxAt == nil || consumed.IsZero() {
				continue
			}
			days := int(last.MaxAt.Sub(consumed) / (24 * time.Hour))
			if days < 0 || uint(days) < staleDays {
				continue
			}
			result = append(result, StaleProgressDTO{
				GroupID:           p.GroupID,
				Topic:             p.Topic,
				Partition:         p.Partition,
				LastConsumedSeq:   p.LastConsumedSeq,
				ConsumedMsgAt:     consumed,
				LatestMsgID:       *last.MaxSeq,
				LatestMsgAt:       *last.MaxAt,
				StaleDays:         days,
				ProgressUpdatedAt: p.UpdatedAt,
			})
			stale = append(stale, p)
		}
		counts, err := loadLagCounts(tx, stale, nil)
		if err != nil {
			return err
		}
		for i := range result {
			result[i].LagCount = counts[i].LagCount
		}
		return nil
	})
	slices.SortStableFunc(result, func(a, b StaleProgressDTO) int {
		return cmp.Or(cmp.Compare(b.StaleDays, a.StaleDays), cmp.Compare(b.LagCount, a.LagCount))
	})
	return result, err
}

type latestMessage struct {
	Idx    int        `gorm:"column:idx"`
	MaxSeq *int64     `gorm:"column:max_seq"`
	MaxAt  *time.Time `gorm:"column:max_at"`
}

// loadLatest 查询各分区最新的 seq 与消息时间
func loadLatest(tx *gorm.DB, partitions []lagLookupKey) (map[lagLookupKey]latestMessage, error) {
	const branch = "SELECT %d AS idx," +
		" (SELECT MAX(`last_seq`) FROM mq_message_batches FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `partition` = ?) AS max_seq," +
		" (SELECT MAX(`created_at`) FROM mq_messages FORCE INDEX (`idx_topic_partition_created`) WHERE `topic` = ? AND `partition` = ?) AS max_at"
	result := make(map[lagLookupKey]latestMessage)
	err := unionAll(tx, lo.Uniq(partitions), func(i int, p lagLookupKey) (string, []any) {
		return fmt.Sprintf(branch, i), []any{p.Topic, p.Partition, p.Topic, p.Partition}
	}, func(p lagLookupKey, r latestMessage) { result[p] = r }, func(r latestMessage) int { return r.Idx })
	return result, err
}

// loadConsumedAt 查询各位置上消息的创建时间，消息已被清理的位置不在结果中。
// 位置上没有消息时取它之前最近的一条：迁移工具回滚时，会把位置换算为最早的未消费消息之前，那里可能是其他分区的消息
func loadConsumedAt(tx *gorm.DB, positions []seqPosition) (map[seqPosition]time.Time, error) {
	type row struct {
		Idx       int        `gorm:"column:idx"`
		CreatedAt *time.Time `gorm:"column:created_at"`
	}
	const from = " FROM mq_message_batches FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `partition` = ? AND `last_seq` "
	const branch = "SELECT %[1]d AS idx, COALESCE(" +
		"(SELECT IF(`last_seq` - (`last_id` - `first_id`) <= %[2]d, `created_at`, NULL)" + from + ">= %[2]d ORDER BY `last_seq` LIMIT 1)," +
		" (SELECT `created_at`" + from + "< %[2]d ORDER BY `last_seq` DESC LIMIT 1)) AS created_at"
	result := make(map[seqPosition]time.Time)
	err := unionAll(tx, lo.Uniq(positions), func(i int, pos seqPosition) (string, []any) {
		p := pos.partition
		return fmt.Sprintf(branch, i, pos.seq), []any{p.Topic, p.Partition, p.Topic, p.Partition}
	}, func(pos seqPosition, r row) {
		if r.CreatedAt != nil {
			result[pos] = *r.CreatedAt
		}
	}, func(r row) int { return r.Idx })
	return result, err
}

// partitionTimes 分区中最早与最新消息的时间
type partitionTimes struct {
	Idx       int    `gorm:"column:idx"`
	CreatedAt string `gorm:"column:created_at"`
	UpdatedAt string `gorm:"column:updated_at"`
}

// loadPartitionTimes 从消息表的索引首尾读取，无需扫描。
// 不在 loadBatchStats 中聚合：对 TIMESTAMP 逐行求最值需要换算时区，会使统计耗时翻倍
func loadPartitionTimes(tx *gorm.DB, partitions []lagLookupKey) (map[lagLookupKey]partitionTimes, error) {
	result := make(map[lagLookupKey]partitionTimes)
	err := unionAll(tx, partitions, func(i int, p lagLookupKey) (string, []any) {
		return fmt.Sprintf("SELECT %d AS idx, MIN(`created_at`) AS created_at, MAX(`created_at`) AS updated_at FROM "+messagerepo.MessagePO{}.TableName()+
			" FORCE INDEX (`idx_topic_partition_created`) WHERE `topic` = ? AND `partition` = ?", i), []any{p.Topic, p.Partition}
	}, func(p lagLookupKey, r partitionTimes) { result[p] = r }, func(r partitionTimes) int { return r.Idx })
	return result, err
}

// unionAll 把每个 key 的查询合并为若干条 UNION ALL 执行，减少往返次数。
// branch 生成的查询须在结果中带上 key 的序号 i，由 index 取出。
func unionAll[K, R any](tx *gorm.DB, keys []K, branch func(i int, key K) (string, []any), collect func(key K, row R), index func(R) int) error {
	const branchesPerQuery = 100
	for chunk := range slices.Chunk(keys, branchesPerQuery) {
		var sb strings.Builder
		var args []any
		for i, key := range chunk {
			if i > 0 {
				sb.WriteString(" UNION ALL ")
			}
			sql, a := branch(i, key)
			sb.WriteString("(" + sql + ")")
			args = append(args, a...)
		}
		var rows []R
		if err := tx.Raw(sb.String(), args...).Scan(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			collect(chunk[index(r)], r)
		}
	}
	return nil
}
