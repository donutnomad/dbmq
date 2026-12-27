package query

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

type groupGeneration struct {
	GroupID      string `gorm:"column:group_id"`
	GenerationID int64  `gorm:"column:generation_id"`
}

// GetConsumerGroupMetrics 获取消费组完整监控指标
func (q *consumerQueryMySQL) GetConsumerGroupMetrics(ctx context.Context, groupID string) (*ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		groups, err := loadGenerations(tx.Where("group_id = ?", groupID))
		if err != nil {
			return err
		}
		if len(groups) == 0 {
			groups = []groupGeneration{{GroupID: groupID}}
		}
		metrics, err = loadGroupMetrics(tx, groups)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &metrics[0], nil
}

// GetAllConsumerGroupsMetrics 获取所有消费组监控指标
func (q *consumerQueryMySQL) GetAllConsumerGroupsMetrics(ctx context.Context) ([]ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		groups, err := loadGenerations(tx)
		if err != nil || len(groups) == 0 {
			return err
		}
		metrics, err = loadGroupMetrics(tx, groups)
		return err
	})
	return metrics, err
}

// GetAllConsumerGroupsSummary 获取所有消费组摘要信息，不含分区明细
func (q *consumerQueryMySQL) GetAllConsumerGroupsSummary(ctx context.Context) ([]ConsumerGroupMetrics, error) {
	lags, err := q.groupLags(ctx) // 可能需要等待其他请求的统计结果，因此不能在下面的事务中执行
	if err != nil {
		return nil, err
	}
	var metrics []ConsumerGroupMetrics
	err = readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		groups, err := loadGenerations(tx)
		if err != nil || len(groups) == 0 {
			return err
		}
		heartbeats, err := loadHeartbeats(tx, lo.Map(groups, func(g groupGeneration, _ int) string { return g.GroupID }))
		if err != nil {
			return err
		}
		for _, g := range groups {
			m := newGroupMetrics(g.GroupID, heartbeats[utils.FoldCase(g.GroupID)], "")
			m.GenerationID = g.GenerationID
			m.Lag = lags[utils.FoldCase(g.GroupID)]
			metrics = append(metrics, m)
		}
		return nil
	})
	return metrics, err
}

// groupLags 返回各消费组的总积压，键为小写的消费组名。
// 只扫描积压部分，不统计整个批次表；每个打开的仪表板都会定时刷新，因此缓存结果
func (q *consumerQueryMySQL) groupLags(ctx context.Context) (map[string]int64, error) {
	return q.lags.get(ctx, 10, 5*time.Second, func() (map[string]int64, error) {
		lags := make(map[string]int64)
		err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
			var progress []consumerprogressrepo.ProgressPO
			if err := tx.Find(&progress).Error; err != nil {
				return err
			}
			progress, err := withCurrent(tx, progress)
			if err != nil {
				return err
			}
			counts, err := loadLagCounts(tx, progress, nil)
			if err != nil {
				return err
			}
			for i, p := range progress {
				lags[utils.FoldCase(p.GroupID)] += counts[i].LagCount
			}
			return nil
		})
		return lags, err
	})
}

// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组信息
func (q *consumerQueryMySQL) GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		var progress []consumerprogressrepo.ProgressPO
		if err := tx.Where("topic = ?", topic).Order("group_id ASC, `partition` ASC").Find(&progress).Error; err != nil || len(progress) == 0 {
			return err
		}
		progress, err := withCurrent(tx, progress)
		if err != nil {
			return err
		}
		// 使同一消费组的分区相邻，消费组的顺序不变
		order := make(map[string]int)
		for i, p := range progress {
			if group := utils.FoldCase(p.GroupID); order[group] == 0 {
				order[group] = i + 1
			}
		}
		slices.SortStableFunc(progress, func(a, b consumerprogressrepo.ProgressPO) int {
			return cmp.Or(cmp.Compare(order[utils.FoldCase(a.GroupID)], order[utils.FoldCase(b.GroupID)]), cmp.Compare(a.Partition, b.Partition))
		})
		heartbeats, err := loadHeartbeats(tx, lo.Uniq(lo.Map(progress, func(p consumerprogressrepo.ProgressPO, _ int) string { return p.GroupID })))
		if err != nil {
			return err
		}
		stats, err := loadBatchStats(tx, "topic = ?", topic)
		if err != nil {
			return err
		}
		counts, err := loadLagCounts(tx, progress, stats)
		if err != nil {
			return err
		}
		for i := range progress {
			p := &progress[i]
			if i == 0 || !strings.EqualFold(p.GroupID, progress[i-1].GroupID) {
				m := newGroupMetrics(p.GroupID, heartbeats[utils.FoldCase(p.GroupID)], topic)
				m.AssignedTopics = []string{topic}
				metrics = append(metrics, m)
			}
			m := &metrics[len(metrics)-1]
			lag := buildPartitionLagMetrics(p.Topic, int(p.Partition), p, stats.get(p.Topic, p.Partition), counts[i])
			m.PartitionLags = append(m.PartitionLags, lag)
			m.Lag += lag.Lag
		}
		return nil
	})
	return metrics, err
}

// loadGroupMetrics 组装各消费组的完整指标，返回值与 groups 一一对应。
// 每个分区只统计一次，所有消费组共用结果。
func loadGroupMetrics(tx *gorm.DB, groups []groupGeneration) ([]ConsumerGroupMetrics, error) {
	groupIDs := lo.Map(groups, func(g groupGeneration, _ int) string { return g.GroupID })
	heartbeats, err := loadHeartbeats(tx, groupIDs)
	if err != nil {
		return nil, err
	}

	var progress []consumerprogressrepo.ProgressPO
	if err := tx.Where("group_id IN ?", groupIDs).Find(&progress).Error; err != nil {
		return nil, err
	}
	if progress, err = withCurrent(tx, progress); err != nil {
		return nil, err
	}
	var topics []topicrepo.TopicPO
	stats := newBatchStatsMap()
	if len(progress) > 0 {
		names := lo.Uniq(lo.Map(progress, func(p consumerprogressrepo.ProgressPO, _ int) string { return p.Topic }))
		if err := tx.Where("topic_name IN ?", names).Find(&topics).Error; err != nil {
			return nil, err
		}
		if stats, err = loadBatchStats(tx, "topic IN ?", names); err != nil {
			return nil, err
		}
	}
	counts, err := loadLagCounts(tx, progress, stats)
	if err != nil {
		return nil, err
	}

	partitionCounts := newPartitionMap[uint]()
	for _, t := range topics {
		partitionCounts.set(t.TopicName, 0, t.PartitionCount)
	}
	progressByGroup := make(map[string]map[lagLookupKey]int) // 值为 progress 的下标
	assignedTopics := make(map[string][]string)
	for i, p := range progress {
		group := utils.FoldCase(p.GroupID)
		if progressByGroup[group] == nil {
			progressByGroup[group] = make(map[lagLookupKey]int)
		}
		progressByGroup[group][lagLookupKey{utils.FoldCase(p.Topic), p.Partition}] = i
		if !slices.ContainsFunc(assignedTopics[group], func(t string) bool { return strings.EqualFold(t, p.Topic) }) {
			assignedTopics[group] = append(assignedTopics[group], p.Topic)
		}
	}

	metrics := make([]ConsumerGroupMetrics, 0, len(groups))
	for _, g := range groups {
		group := utils.FoldCase(g.GroupID)
		m := newGroupMetrics(g.GroupID, heartbeats[group], "")
		m.GenerationID = g.GenerationID
		m.AssignedTopics = append(m.AssignedTopics, assignedTopics[group]...)
		for _, topic := range assignedTopics[group] {
			partitionCount, _ := partitionCounts.lookup(topic, 0)
			for partition := range partitionCount {
				i := progressByGroup[group][lagLookupKey{utils.FoldCase(topic), partition}] // 见 withCurrent，必定存在
				lag := buildPartitionLagMetrics(topic, int(partition), &progress[i], stats.get(topic, partition), counts[i])
				m.PartitionLags = append(m.PartitionLags, lag)
				m.Lag += lag.Lag
			}
		}
		metrics = append(metrics, m)
	}
	return metrics, nil
}

// withCurrent 使各消费组已有进度的 Topic 恰好包含现有的全部分区。
//   - 补上没有进度的分区，按未消费计（与清理的低水位线一致），其 UpdatedAt 为零值：手动规则只覆盖部分分区时，其余分区不会被消费，须能看到其积压
//   - 去掉已不存在的分区：消费组在线时，Topic 以更少的分区重建后，原来的进度仍会保留
func withCurrent(tx *gorm.DB, progress []consumerprogressrepo.ProgressPO) ([]consumerprogressrepo.ProgressPO, error) {
	if len(progress) == 0 {
		return progress, nil
	}
	var topics []topicrepo.TopicPO
	if err := tx.Select("topic_name, partition_count").Find(&topics).Error; err != nil {
		return nil, err
	}
	partitionCounts := make(map[string]uint, len(topics))
	for _, t := range topics {
		partitionCounts[utils.FoldCase(t.TopicName)] = t.PartitionCount
	}
	type subscription struct{ group, topic string }
	existing := make(map[subscription]map[uint]bool)
	key := func(p consumerprogressrepo.ProgressPO) subscription {
		return subscription{utils.FoldCase(p.GroupID), utils.FoldCase(p.Topic)}
	}
	for _, p := range progress {
		if existing[key(p)] == nil {
			existing[key(p)] = make(map[uint]bool)
		}
		existing[key(p)][p.Partition] = true
	}
	result := lo.Filter(progress, func(p consumerprogressrepo.ProgressPO, _ int) bool {
		count, exists := partitionCounts[utils.FoldCase(p.Topic)]
		return !exists || p.Partition < count
	})
	for _, p := range progress {
		partitions := existing[key(p)]
		delete(existing, key(p)) // 每个消费组的每个 Topic 只补一次
		if partitions == nil {
			continue
		}
		for i := range partitionCounts[utils.FoldCase(p.Topic)] {
			if !partitions[i] {
				result = append(result, consumerprogressrepo.ProgressPO{GroupID: p.GroupID, Topic: p.Topic, Partition: i, LastConsumedSeq: -1})
			}
		}
	}
	return result, nil
}

func loadGenerations(tx *gorm.DB) ([]groupGeneration, error) {
	var groups []groupGeneration
	if err := tx.Table("mq_consumer_group_generations").Select("group_id, generation_id").Find(&groups).Error; err != nil {
		return nil, fmt.Errorf("failed to get consumer group generations: %w", err)
	}
	return groups, nil
}

// loadHeartbeats 返回各消费组的在线成员，以小写的消费组 ID 为键：数据库比较消费组时不区分大小写
func loadHeartbeats(tx *gorm.DB, groupIDs []string) (map[string][]heartbeatrepo.HeartbeatPO, error) {
	var heartbeats []heartbeatrepo.HeartbeatPO
	if err := onlineHeartbeats(tx).Where("group_id IN ?", groupIDs).Find(&heartbeats).Error; err != nil {
		return nil, err
	}
	slices.SortFunc(heartbeats, func(a, b heartbeatrepo.HeartbeatPO) int { // 不用 ORDER BY，见 GetAllConsumers
		return cmp.Compare(a.ConsumerID, b.ConsumerID)
	})
	offset, err := heartbeatrepo.ClockOffset(tx.Statement.Context, tx)
	if err != nil {
		return nil, err
	}
	for i := range heartbeats {
		heartbeats[i].LastHeartbeat = heartbeats[i].LastHeartbeat.Add(offset)
	}
	return lo.GroupBy(heartbeats, func(h heartbeatrepo.HeartbeatPO) string { return utils.FoldCase(h.GroupID) }), nil
}

// onlineHeartbeats 筛选未下线且心跳未超时的消费者。心跳由数据库写入时间，因此也以数据库时间判断
func onlineHeartbeats(tx *gorm.DB) *gorm.DB {
	return heartbeatsWithin(tx, consumerHeartbeatTimeout)
}

func heartbeatsWithin(tx *gorm.DB, timeout time.Duration) *gorm.DB {
	return tx.Model(&heartbeatrepo.HeartbeatPO{}).
		Where("offline = FALSE AND last_heartbeat > NOW(3) - INTERVAL ? SECOND", int(timeout.Seconds()))
}

// newGroupMetrics 根据在线成员的心跳生成消费组的成员与状态。topic 非空时，成员只列出该 Topic 的分区
func newGroupMetrics(groupID string, heartbeats []heartbeatrepo.HeartbeatPO, topic string) ConsumerGroupMetrics {
	metrics := ConsumerGroupMetrics{
		GroupID:        groupID,
		ProtocolType:   "consumer",
		State:          "Dead",
		AssignedTopics: []string{},
		Members:        make([]ConsumerMemberMetrics, 0, len(heartbeats)),
		PartitionLags:  []PartitionLagMetrics{},
	}
	for _, item := range heartbeats {
		var assignment []PartitionInfo
		for _, p := range item.AssignedPartitions {
			if topic == "" || strings.EqualFold(p.Topic, topic) {
				assignment = append(assignment, PartitionInfo{Topic: p.Topic, Partition: p.Partition})
			}
		}
		metrics.Members = append(metrics.Members, ConsumerMemberMetrics{
			ConsumerID:       item.ConsumerID,
			ClientID:         item.ConsumerID,
			Host:             "localhost",
			GenerationID:     int(item.GenerationID),
			Status:           "online",
			LastHeartbeat:    item.LastHeartbeat,
			SubscribedTopics: item.SubscribedTopics,
			Assignment:       assignment,
		})
		metrics.State = "Active"
		metrics.LastHeartbeat = item.LastHeartbeat
	}
	return metrics
}
