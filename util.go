package dbmq

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
)

func getHeartbeatConsumerIDs(hs []*heartbeat.Heartbeat) []string {
	return lo.Map(hs, func(item *heartbeat.Heartbeat, index int) string {
		return item.ConsumerID
	})
}

func hashSubscribedTopics(topics []string) string {
	if len(topics) == 0 {
		return ""
	}
	sorted := slices.Clone(topics)
	sort.Strings(sorted)
	return strings.Join(sorted, "|")
}

// hashManualAssignments 计算手动分配规则的哈希值，用于检测规则变化
func hashManualAssignments(assignments map[string][]types.PartitionInfo) string {
	if len(assignments) == 0 {
		return ""
	}

	// 收集所有条目并排序，确保结果可重现
	type entry struct {
		consumerID string
		partitions []types.PartitionInfo
	}

	entries := make([]entry, 0, len(assignments))
	for consumerID, partitions := range assignments {
		// 克隆并排序分区列表
		sortedParts := slices.Clone(partitions)
		utils.SortPartitionsByTopicAndPartition(sortedParts)
		entries = append(entries, entry{
			consumerID: consumerID,
			partitions: sortedParts,
		})
	}

	// 按 consumerID 排序
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].consumerID < entries[j].consumerID
	})

	// 构建哈希字符串
	var parts []string
	for _, e := range entries {
		for _, p := range e.partitions {
			parts = append(parts, fmt.Sprintf("%s:%s:%d", e.consumerID, p.Topic, p.Partition))
		}
	}

	return strings.Join(parts, "|")
}
