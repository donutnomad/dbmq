package dbmq

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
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

// missingTopics 返回订阅了却没有分区可分配的 Topic。与 calculateAssignments 一样，只忽略大小写的差异
func missingTopics(consumers []*heartbeat.Heartbeat, partitions []types.PartitionInfo) []string {
	exists := lo.SliceToMap(partitions, func(p types.PartitionInfo) (string, bool) { return utils.FoldCase(p.Topic), true })
	names := lo.FlatMap(consumers, func(c *heartbeat.Heartbeat, _ int) []string { return c.SubscribedTopics })
	return lo.Reject(lo.Uniq(names), func(name string, _ int) bool { return exists[utils.FoldCase(name)] })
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
			level := slog.LevelWarn
			if consumer.GenerationID == 0 { // 新成员
				level = slog.LevelInfo
			}
			log.Log(ctx, level, "[LEADER] 消费者心跳行 generation 与组 generation 不一致，强制触发 rebalance",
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
		if ctx.Err() == nil {
			log.Warn("[LEADER] Failed to check manual assignments, triggering rebalance", "error", err)
		}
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
// 分区只会分配给订阅了对应 Topic 的消费者。在均衡的前提下尽量留在当前的持有者（见 balance）；首次分配、订阅一致且无手动规则时等价于轮询。
// 相同的输入总是得到相同的结果。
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
	key := func(p types.PartitionInfo) types.PartitionInfo {
		return types.PartitionInfo{Topic: utils.FoldCase(p.Topic), Partition: p.Partition}
	}
	subscribers := make(map[string][]string) // 忽略大小写的 Topic 名 -> 消费者
	manual := make(map[types.PartitionInfo]map[string]bool)
	owners := make(map[types.PartitionInfo]string) // 当前的持有者
	for _, consumer := range consumers {
		id := consumer.ConsumerID
		for _, name := range lo.Uniq(lo.Map(consumer.SubscribedTopics, func(name string, _ int) string { return utils.FoldCase(name) })) {
			subscribers[name] = append(subscribers[name], id)
		}
		for _, m := range manualAssignments[id] {
			if manual[key(m)] == nil {
				manual[key(m)] = make(map[string]bool)
			}
			manual[key(m)][id] = true
		}
		for _, p := range consumer.AssignedPartitions {
			owners[key(p)] = id
		}
	}
	apply := func(shares []partitionShare) {
		balance(shares, func(p types.PartitionInfo) string { return owners[key(p)] })
		for _, share := range shares {
			for i, id := range share.candidates {
				assignments[id] = append(assignments[id], share.held[i]...)
			}
		}
	}

	var pinned []partitionShare // 手动规则命中的分区，各自的候选者可能不同
	var rest []types.PartitionInfo
	for _, partition := range partitions {
		matched := manual[key(partition)]
		candidates := lo.Filter(subscribers[utils.FoldCase(partition.Topic)], func(id string, _ int) bool { return matched[id] })
		if len(candidates) > 0 {
			pinned = append(pinned, partitionShare{partitions: []types.PartitionInfo{partition}, candidates: candidates})
		} else {
			rest = append(rest, partition)
		}
	}
	apply(pinned)

	var shares []partitionShare
	for len(rest) > 0 {
		topicName := rest[0].Topic // 已按 Topic 排序
		end := slices.IndexFunc(rest, func(p types.PartitionInfo) bool { return p.Topic != topicName })
		if end < 0 {
			end = len(rest)
		}
		candidates := lo.Filter(subscribers[utils.FoldCase(topicName)], func(id string, _ int) bool { return len(assignments[id]) == 0 })
		if len(candidates) > 0 {
			shares = append(shares, partitionShare{partitions: rest[:end], candidates: candidates})
		} else {
			logger.GetLogger().Warn("[LEADER] 分区没有可用的消费者，消息将积压；请检查手动分配规则或增加消费者",
				"component", "coordinator", "topic", topicName, "partitions", lo.Map(rest[:end], func(p types.PartitionInfo, _ int) uint { return p.Partition }))
		}
		rest = rest[end:]
	}
	apply(shares)

	for _, assigned := range assignments {
		utils.SortPartitionsByTopicAndPartition(assigned)
	}
	return assignments
}

// partitionShare 是候选者相同的一组分区
type partitionShare struct {
	partitions []types.PartitionInfo
	candidates []string
	held       [][]types.PartitionInfo // 分给各候选者的分区，由 balance 填写
}

// balance 把各组分区分给其候选者，使移动任何一个分区都不能更均衡。
//
// 分区尽量留在当前的持有者：每移动一个分区，原持有者正在处理的消息都会重复投递。若每次都重新分配，
// 一个成员加入或退出会使大部分分区易主，某个成员反复重启时，整个消费组都在重复消费。
// 其次使同组的分区尽量分散：集中在少数消费者上时，扩容不能加快该 Topic 的消费
func balance(shares []partitionShare, ownerOf func(types.PartitionInfo) string) {
	load := make(map[string]int)
	unowned := make([][]types.PartitionInfo, len(shares))
	for s := range shares {
		share := &shares[s]
		share.held = make([][]types.PartitionInfo, len(share.candidates))
		for _, p := range share.partitions {
			if i := slices.Index(share.candidates, ownerOf(p)); i >= 0 {
				share.held[i] = append(share.held[i], p)
				load[share.candidates[i]]++
			} else {
				unowned[s] = append(unowned[s], p)
			}
		}
	}

	// lightest、heaviest 返回分区数最少的候选者，以及持有该组分区的候选者中分区数最多的；相同时比较持有该组分区的数量
	compare := func(share *partitionShare, a, b int) int {
		return cmp.Or(cmp.Compare(load[share.candidates[a]], load[share.candidates[b]]), cmp.Compare(len(share.held[a]), len(share.held[b])))
	}
	lightest := func(share *partitionShare) int {
		found := 0
		for i := range share.candidates {
			if compare(share, i, found) < 0 {
				found = i
			}
		}
		return found
	}
	heaviest := func(share *partitionShare) int {
		found := -1
		for i := range share.candidates {
			if len(share.held[i]) > 0 && (found < 0 || compare(share, i, found) > 0) {
				found = i
			}
		}
		return found
	}

	for s := range shares {
		share := &shares[s]
		for _, p := range unowned[s] {
			to := lightest(share)
			share.held[to] = append(share.held[to], p)
			load[share.candidates[to]]++
		}
	}

	give := func(share *partitionShare, from, to int) {
		last := len(share.held[from]) - 1
		share.held[to] = append(share.held[to], share.held[from][last])
		share.held[from] = share.held[from][:last]
		load[share.candidates[from]]--
		load[share.candidates[to]]++
	}

	// 每组每轮最多移动一个，使移出的分区分散在各组；spread 为 true 时只做能使该组更分散的移动。
	// 没有移动的组不再检查，直到其余各组也不能移动，否则一个 Topic 的分区特别多时，每移动一个都要检查全部 Topic
	move := func(spread bool) (moved bool) {
		for active := lo.Range(len(shares)); len(active) > 0; {
			active = slices.DeleteFunc(active, func(s int) bool {
				share := &shares[s]
				from, to := heaviest(share), lightest(share)
				if from < 0 || load[share.candidates[from]]-load[share.candidates[to]] < 2 || spread && len(share.held[from]) <= len(share.held[to]) {
					return true
				}
				give(share, from, to)
				moved = true
				return false
			})
		}
		return moved
	}

	// 总数均衡后，某组的分区仍可能集中在少数候选者上，例如增加 Topic 的同时扩容，新 Topic 会全部分给新成员，
	// 原有 Topic 的积压并不能更快消费完。此时与另一组成对交换：各候选者的总数不变，两组都不会更集中
	index := make([]map[string]int, len(shares))
	for s := range shares {
		index[s] = make(map[string]int, len(shares[s].candidates))
		for i, id := range shares[s].candidates {
			index[s][id] = i
		}
	}
	swapOne := func(s int) bool {
		share := &shares[s]
		most, least := 0, 0
		for i := range share.candidates {
			if len(share.held[i]) > len(share.held[most]) {
				most = i
			}
			if len(share.held[i]) < len(share.held[least]) {
				least = i
			}
		}
		if len(share.held[most])-len(share.held[least]) < 2 {
			return false
		}
		for t := range shares {
			from, ok := index[t][share.candidates[least]]
			to, both := index[t][share.candidates[most]]
			if t != s && ok && both && len(shares[t].held[from]) > len(shares[t].held[to]) {
				give(share, most, least)
				give(&shares[t], from, to)
				return true
			}
		}
		return false
	}
	swap := func() (swapped bool) {
		for s := range shares {
			for swapOne(s) {
				swapped = true
			}
		}
		return swapped
	}

	// 必定结束：移动使各候选者总数的平方和变小；交换不改变总数，使各组内持有数的平方和变小
	for move(true) || move(false) || swap() {
	}
}
