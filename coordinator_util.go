package dbmq

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/samber/lo"
)

// getAllPartitionsForConsumers 收集活跃消费者订阅的所有唯一主题，
// 并返回这些主题的所有分区列表及一个Topic/Partition哈希。
// 该哈希用于检测Topic扩容或缩容等元数据变化。
func getAllPartitionsForConsumers(ctx context.Context, topicRepo topic.Repo, consumers []*heartbeat.Heartbeat) ([]types.PartitionInfo, string, error) {
	// 收集Topic
	var topicNames []string
	for _, consumer := range consumers {
		for _, topicName := range consumer.SubscribedTopics {
			topicNames = append(topicNames, topicName)
		}
	}
	topicNames = lo.Uniq(topicNames)

	// 从数据库查询主题的元数据信息
	dbTopics, err := topicRepo.FindByNames(ctx, topicNames)
	if err != nil {
		return nil, "", fmt.Errorf("failed to find topics by name: %w", err)
	}

	// 为每个主题生成所有分区的完整列表
	var allPartitions []types.PartitionInfo
	sort.Slice(dbTopics, func(i, j int) bool {
		return dbTopics[i].Name < dbTopics[j].Name
	})
	var partitionHashBuilder strings.Builder
	for _, t := range dbTopics {
		if partitionHashBuilder.Len() > 0 {
			partitionHashBuilder.WriteString("|")
		}
		_, _ = fmt.Fprintf(&partitionHashBuilder, "%s:%d", t.Name, t.PartitionCount)
		// 根据主题的分区数量，生成从0到PartitionCount-1的所有分区
		for i := uint(0); i < t.PartitionCount; i++ {
			allPartitions = append(allPartitions, types.PartitionInfo{Topic: t.Name, Partition: i})
		}
	}
	return allPartitions, partitionHashBuilder.String(), nil
}

// canRebalance 检查是否需要对指定消费组进行重新均衡。
// 除了成员集合外，还会比较每个成员的订阅主题、Topic/Partition元数据哈希，
// 以及 generation_id（检测外部触发的重新均衡，如 TriggerRebalance API）。
func canRebalance(ctx context.Context, snapshot *groupSnapshot, manualAssignmentRepo manualassignment.Repo, groupID string, consumers []*heartbeat.Heartbeat, partitionHash string, currentGenerationID uint) bool {
	log := logger.GetLogger().With("component", "coordinator")

	if snapshot == nil {
		return len(consumers) > 0 || partitionHash != ""
	}

	// 检查 generation_id 是否被外部修改（如 TriggerRebalance API 递增了 generations 表）
	if currentGenerationID != snapshot.generationID {
		log.Info("[LEADER] 检测到 generation_id 被外部修改，强制触发 rebalance",
			"group_id", groupID, "snapshot_generation", snapshot.generationID, "current_generation", currentGenerationID,
		)
		return true
	}

	// 检测活跃消费者心跳行 generation 与组 generation 不一致。
	// 心跳行被删除后会被消费者 Upsert 以 generation_id=0 重建，此时成员集合
	// 和组 generation 均无变化，若不检查此项，协调器与消费者会互相认为
	// "无变化"而永久死锁（消费者空 assignment，需重启才恢复）。
	for _, consumer := range consumers {
		if consumer.GenerationID != currentGenerationID {
			log.Warn("[LEADER] 消费者心跳行 generation 与组 generation 不一致，强制触发 rebalance",
				"group_id", groupID, "consumer_id", consumer.ConsumerID,
				"consumer_generation", consumer.GenerationID, "current_generation", currentGenerationID)
			return true
		}
	}

	if !hasSameMemberTopics(snapshot.memberTopics, consumers) {
		return true
	}

	if snapshot.partitionHash != partitionHash {
		return true
	}

	manualAssignments, err := manualAssignmentRepo.GetMatching(ctx, groupID, getHeartbeatConsumerIDs(consumers))
	if err != nil {
		// 查询失败时保守触发 rebalance
		log.Warn("[LEADER] Failed to check manual assignments, triggering rebalance", "error", err)
		return true
	}

	currentManualHash := hashManualAssignments(manualAssignments)
	if snapshot.manualAssignmentHash != currentManualHash {
		log.Info("[LEADER] 🎯 检测到手动分配规则变化，触发 rebalance",
			"group_id", groupID, "old_hash", snapshot.manualAssignmentHash, "new_hash", currentManualHash,
		)
		return true
	}

	return false
}

func hasSameMemberTopics(memberTopics map[string]string, consumers []*heartbeat.Heartbeat) bool {
	if len(consumers) != len(memberTopics) {
		return false
	}

	return lo.EveryBy(consumers, func(consumer *heartbeat.Heartbeat) bool {
		topicHash, ok := memberTopics[consumer.ConsumerID]
		return ok && topicHash == hashSubscribedTopics(consumer.SubscribedTopics)
	})
}

// calculateAssignments 在消费者之间均衡分配分区，支持手动分配覆盖。每个分区最多分配给一个消费者：
//  1. 手动规则命中的分区，分给命中的消费者之一；
//  2. 其余分区分给没有手动分区的消费者。持有手动分区的消费者只消费指定的分区，因此其余分区可能无人消费。
//
// 分区只会分配给订阅了对应 Topic 的消费者，并优先分给当前分区数最少者；订阅一致且无手动规则时等价于轮询。
// 通过对消费者和分区进行排序，确保分配结果是确定性的。
func calculateAssignments(
	consumers []*heartbeat.Heartbeat,
	partitions []types.PartitionInfo,
	manualAssignments map[string][]types.PartitionInfo,
) map[string][]types.PartitionInfo {
	assignments := make(map[string][]types.PartitionInfo, len(consumers))

	utils.SortHeartbeatsByID(consumers)
	utils.SortPartitionsByTopicAndPartition(partitions)

	for _, consumer := range consumers {
		assignments[consumer.ConsumerID] = []types.PartitionInfo{}
	}

	// 先按 Topic、按手动规则归类，避免对每个分区重复比较：Topic 与成员各有上百个时，计算会超过 RebalanceTimeout，永远分配不了。
	// Topic 按数据库排序规则查找，不区分大小写，此处保持一致，否则大小写不同的订阅会分不到分区
	subscribers := make(map[string][]string) // 小写的 Topic 名 -> 消费者
	manual := make(map[types.PartitionInfo]map[string]bool)
	for _, consumer := range consumers {
		id := consumer.ConsumerID
		for _, name := range lo.Uniq(lo.Map(consumer.SubscribedTopics, func(name string, _ int) string { return strings.ToLower(name) })) {
			subscribers[name] = append(subscribers[name], id)
		}
		for _, m := range manualAssignments[id] {
			m.Topic = strings.ToLower(m.Topic)
			if manual[m] == nil {
				manual[m] = make(map[string]bool)
			}
			manual[m][id] = true
		}
	}

	// assign 将分区分给候选者中订阅了该 Topic 且分区数最少的一个，没有合适的候选者时返回 false
	assign := func(partition types.PartitionInfo, eligible func(consumerID string) bool) bool {
		target := ""
		for _, id := range subscribers[strings.ToLower(partition.Topic)] {
			if eligible(id) && (target == "" || len(assignments[id]) < len(assignments[target])) {
				target = id
			}
		}
		if target == "" {
			return false
		}
		assignments[target] = append(assignments[target], partition)
		return true
	}

	pinned := make(map[string]bool) // 持有手动分区的消费者
	remaining := lo.Filter(partitions, func(partition types.PartitionInfo, _ int) bool {
		matched := manual[types.PartitionInfo{Topic: strings.ToLower(partition.Topic), Partition: partition.Partition}]
		return len(matched) == 0 || !assign(partition, func(id string) bool { return matched[id] })
	})
	for id, assigned := range assignments {
		pinned[id] = len(assigned) > 0
	}

	for _, partition := range remaining {
		if !assign(partition, func(id string) bool { return !pinned[id] }) {
			logger.GetLogger().Warn("[LEADER] 分区没有可用的消费者，消息将积压；请检查手动分配规则或增加消费者",
				"component", "coordinator", "topic", partition.Topic, "partition", partition.Partition)
		}
	}
	return assignments
}
