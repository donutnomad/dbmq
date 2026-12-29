package inboxrepo

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// 升级前后，同一个 Key 须进入同一分区，否则它的消息会乱序。
func TestHashPartition_Stable(t *testing.T) {
	for key, want := range map[string]uint{"a": 6, "order-1": 5, "客户": 9} {
		assert.Equal(t, want, hashPartition(key, 10), key)
	}
}

// 没有 Key 的消息在各分区之间轮询；同一分区内须保持写入的顺序。
func TestRoute(t *testing.T) {
	r := &mysqlRepo{roundRobin: map[string]uint{}}
	page := func(first int64) (ids map[uint][]int64) {
		rows := make([]pendingRow, 6)
		for i := range rows {
			rows[i] = pendingRow{ID: first + int64(i), Topic: "t", PartitionCount: 4}
		}
		r.route(rows)
		ids = make(map[uint][]int64)
		for i, row := range rows {
			assert.True(t, i == 0 || rows[i-1].partition <= row.partition, "同一分区的须相邻")
			ids[row.partition] = append(ids[row.partition], row.ID)
		}
		return ids
	}
	assert.Equal(t, map[uint][]int64{0: {0, 4}, 1: {1, 5}, 2: {2}, 3: {3}}, page(0))
	assert.Equal(t, map[uint][]int64{2: {6, 10}, 3: {7, 11}, 0: {8}, 1: {9}}, page(6), "接着上一页轮询")

	// 以更少的分区重建后，不得选择不存在的分区
	rows := []pendingRow{{Topic: "t", PartitionCount: 1}, {Topic: "t", PartitionCount: 1}}
	r.route(rows)
	assert.Zero(t, rows[0].partition+rows[1].partition)
}

// 一次转发的消息体总量有上限，否则大消息积压时会一直超时；单条超过上限的也须能转发。
func TestTakeWithin(t *testing.T) {
	rows := []pendingRow{{SizeBytes: 5}, {SizeBytes: 5}, {SizeBytes: 1}}
	assert.Len(t, takeWithin(rows, 11), 3)
	assert.Len(t, takeWithin(rows, 10), 2)
	assert.Len(t, takeWithin(rows, 1), 1)
	assert.Empty(t, takeWithin(nil, 1))
}
