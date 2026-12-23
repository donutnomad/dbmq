package utils

import (
	"sort"
	"strings"
	"unicode"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/types"
)

// FoldCase 返回忽略大小写的键：两个字符串的键相同，当且仅当 strings.EqualFold 认为它们相同。
// strings.ToLower 不满足这一点，如希腊语词尾的 ς 与 Σ
func FoldCase(s string) string {
	return strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' {
			return r - 'a' + 'A'
		}
		if r <= unicode.MaxASCII {
			return r
		}
		folded := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			folded = min(folded, next)
		}
		return folded
	}, s)
}

type Ordered interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr |
		~float32 | ~float64 |
		~string
}

// SortConsumersByID 按消费者ID升序排序消费者列表
// 确保分配的确定性和一致性
func SortConsumersByID(consumers []heartbeatrepo.HeartbeatPO) {
	sort.Slice(consumers, func(i, j int) bool {
		return consumers[i].ConsumerID < consumers[j].ConsumerID
	})
}

// SortHeartbeatsByID 按消费者ID升序排序心跳列表（domain 实体版本）
// 确保分配的确定性和一致性
func SortHeartbeatsByID(consumers []*heartbeat.Heartbeat) {
	sort.Slice(consumers, func(i, j int) bool {
		return consumers[i].ConsumerID < consumers[j].ConsumerID
	})
}

// SortPartitionsByTopicAndPartition 按主题名称和分区号排序分区列表
// 先按主题排序，再按分区号排序，确保分配的逻辑顺序
func SortPartitionsByTopicAndPartition(partitions []types.PartitionInfo) {
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic != partitions[j].Topic {
			return partitions[i].Topic < partitions[j].Topic
		}
		return partitions[i].Partition < partitions[j].Partition
	})
}

// SameElements 判断两个切片是否包含相同的元素集合（顺序无关，重复元素按计数比较）
func SameElements[T comparable](a, b []T) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[T]int, len(a))
	for _, v := range a {
		counts[v]++
	}
	for _, v := range b {
		counts[v]--
		if counts[v] < 0 {
			return false
		}
	}
	return true
}

// Subtract 计算集合差集 A - B（返回在 a 中但不在 b 中的元素）
func Subtract[T comparable](a, b []T) []T {
	aMap := make(map[T]struct{}, len(a))
	for _, p := range a {
		aMap[p] = struct{}{}
	}

	bMap := make(map[T]struct{}, len(b))
	for _, p := range b {
		bMap[p] = struct{}{}
	}

	var diff []T
	for p := range aMap {
		if _, ok := bMap[p]; !ok {
			diff = append(diff, p)
		}
	}
	return diff
}
