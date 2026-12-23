package query

import (
	"context"
	"database/sql"
	"strings"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"gorm.io/gorm"
)

type lagLookupKey struct {
	Topic     string
	Partition uint
}

// partitionMap 以分区为键。优先精确匹配 Topic，其次忽略大小写：
// 默认排序规则不区分大小写，各表中同一 Topic 的大小写可能不同
type partitionMap[V any] struct {
	exact  map[lagLookupKey]V
	folded map[lagLookupKey]V
}

func newPartitionMap[V any]() partitionMap[V] {
	return partitionMap[V]{exact: make(map[lagLookupKey]V), folded: make(map[lagLookupKey]V)}
}

func (m partitionMap[V]) set(topic string, partition uint, v V) {
	m.exact[lagLookupKey{topic, partition}] = v
	m.folded[lagLookupKey{strings.ToLower(topic), partition}] = v
}

func (m partitionMap[V]) lookup(topic string, partition uint) (V, bool) {
	v, ok := m.exact[lagLookupKey{topic, partition}]
	if !ok {
		v, ok = m.folded[lagLookupKey{strings.ToLower(topic), partition}]
	}
	return v, ok
}

// batchStats 分区的批次统计。FirstSeq/LastSeq 与消费进度同一坐标系，没有已编号消息时为 -1
type batchStats struct {
	Topic         string `gorm:"column:topic"`
	Partition     uint   `gorm:"column:partition"`
	FirstSeq      int64  `gorm:"column:first_seq"`
	LastSeq       int64  `gorm:"column:last_seq"`
	MessageCount  int64  `gorm:"column:message_count"`
	NumberedCount int64  `gorm:"column:numbered_count"` // 已编号的消息数
	SizeBytes     int64  `gorm:"column:size_bytes"`
	CreatedAt     string `gorm:"column:created_at"`
	UpdatedAt     string `gorm:"column:updated_at"`
}

func (s batchStats) partitionStats() PartitionStats {
	return PartitionStats{
		Partition:      s.Partition,
		FirstMessageID: s.FirstSeq,
		LastMessageID:  s.LastSeq,
		MessageCount:   s.MessageCount,
		SizeBytes:      s.SizeBytes,
		CreatedAt:      s.CreatedAt,
		UpdatedAt:      s.UpdatedAt,
	}
}

type batchStatsMap struct{ partitionMap[batchStats] }

func newBatchStatsMap() *batchStatsMap {
	return &batchStatsMap{newPartitionMap[batchStats]()}
}

func (m *batchStatsMap) get(topic string, partition uint) batchStats {
	if s, ok := m.lookup(topic, partition); ok {
		return s
	}
	return batchStats{Topic: topic, Partition: partition, FirstSeq: -1, LastSeq: -1}
}

const batchStatsSelectSQL = "topic, `partition`," +
	" COALESCE(MIN(last_seq - (last_id - first_id)), -1) AS first_seq," +
	" COALESCE(MAX(last_seq), -1) AS last_seq," +
	" SUM(last_id - first_id + 1) AS message_count," +
	" SUM(IF(last_seq IS NULL, 0, last_id - first_id + 1)) AS numbered_count," +
	" SUM(size_bytes) AS size_bytes," +
	" MIN(created_at) AS created_at," +
	" MAX(created_at) AS updated_at"

// loadBatchStats 按分区聚合批次表。不读取消息表：消息体很大，聚合它会拖慢整个数据库。
// where 为空表示所有分区
func loadBatchStats(tx *gorm.DB, where string, args ...any) (*batchStatsMap, error) {
	tx = tx.Model(&messagerepo.BatchPO{}).Select(batchStatsSelectSQL).Group("topic, `partition`")
	if where != "" {
		tx = tx.Where(where, args...)
	}
	var rows []batchStats
	if err := tx.Find(&rows).Error; err != nil {
		return nil, err
	}
	m := newBatchStatsMap()
	for _, row := range rows {
		m.set(row.Topic, row.Partition, row)
	}
	return m, nil
}

// readSnapshot 在只读快照中执行多条查询，保证各查询结果互相一致
func readSnapshot(ctx context.Context, db interfaces.DB, fn func(tx *gorm.DB) error) error {
	return db.WithContext(ctx).Transaction(fn, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}
