package query

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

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

// GetAllConsumerGroupsSummary 获取所有消费组摘要信息，不含分区明细。
// Dashboard 会定时刷新它，因此只扫描积压部分，不统计整个批次表
func (q *consumerQueryMySQL) GetAllConsumerGroupsSummary(ctx context.Context) ([]ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		groups, err := loadGenerations(tx)
		if err != nil || len(groups) == 0 {
			return err
		}
		groupIDs := lo.Map(groups, func(g groupGeneration, _ int) string { return g.GroupID })
		heartbeats, err := loadHeartbeats(tx, groupIDs)
		if err != nil {
			return err
		}
		// 有积压时需要扫描积压的批次，而每个打开的仪表板都会定时刷新，因此缓存结果
		lags, err := q.lags.get(10, 5*time.Second, func() (map[string]int64, error) {
			var progress []consumerprogressrepo.ProgressPO
			if err := tx.Find(&progress).Error; err != nil {
				return nil, err
			}
			counts, err := loadLagCounts(tx, progress, nil)
			if err != nil {
				return nil, err
			}
			lags := make(map[string]int64)
			for i, p := range progress {
				lags[strings.ToLower(p.GroupID)] += counts[i].LagCount
			}
			return lags, nil
		})
		if err != nil {
			return err
		}
		for _, g := range groups {
			m := newGroupMetrics(g.GroupID, heartbeats[strings.ToLower(g.GroupID)], "")
			m.GenerationID = g.GenerationID
			m.Lag = lags[strings.ToLower(g.GroupID)]
			metrics = append(metrics, m)
		}
		return nil
	})
	return metrics, err
}

// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组信息
func (q *consumerQueryMySQL) GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		var progress []consumerprogressrepo.ProgressPO
		if err := tx.Where("topic = ?", topic).Order("group_id ASC, `partition` ASC").Find(&progress).Error; err != nil || len(progress) == 0 {
			return err
		}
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
				m := newGroupMetrics(p.GroupID, heartbeats[strings.ToLower(p.GroupID)], topic)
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
		group := strings.ToLower(p.GroupID)
		if progressByGroup[group] == nil {
			progressByGroup[group] = make(map[lagLookupKey]int)
		}
		progressByGroup[group][lagLookupKey{p.Topic, p.Partition}] = i
		if !slices.Contains(assignedTopics[group], p.Topic) {
			assignedTopics[group] = append(assignedTopics[group], p.Topic)
		}
	}

	metrics := make([]ConsumerGroupMetrics, 0, len(groups))
	for _, g := range groups {
		group := strings.ToLower(g.GroupID)
		m := newGroupMetrics(g.GroupID, heartbeats[group], "")
		m.GenerationID = g.GenerationID
		m.AssignedTopics = append(m.AssignedTopics, assignedTopics[group]...)
		for _, topic := range assignedTopics[group] {
			partitionCount, _ := partitionCounts.lookup(topic, 0)
			for partition := range partitionCount {
				var record *consumerprogressrepo.ProgressPO
				var count partitionLagCounts
				if i, ok := progressByGroup[group][lagLookupKey{topic, partition}]; ok {
					record, count = &progress[i], counts[i]
				}
				lag := buildPartitionLagMetrics(topic, int(partition), record, stats.get(topic, partition), count)
				m.PartitionLags = append(m.PartitionLags, lag)
				m.Lag += lag.Lag
			}
		}
		metrics = append(metrics, m)
	}
	return metrics, nil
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
	if err := onlineHeartbeats(tx).
		Where("group_id IN ?", groupIDs).
		Order("group_id ASC, consumer_id ASC").
		Find(&heartbeats).Error; err != nil {
		return nil, err
	}
	offset, err := heartbeatrepo.ClockOffset(tx.Statement.Context, tx)
	if err != nil {
		return nil, err
	}
	for i := range heartbeats {
		heartbeats[i].LastHeartbeat = heartbeats[i].LastHeartbeat.Add(offset)
	}
	return lo.GroupBy(heartbeats, func(h heartbeatrepo.HeartbeatPO) string { return strings.ToLower(h.GroupID) }), nil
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
			ConsumerID:    item.ConsumerID,
			ClientID:      item.ConsumerID,
			Host:          "localhost",
			LastHeartbeat: item.LastHeartbeat,
			Assignment:    assignment,
		})
		metrics.State = "Active"
		metrics.LastHeartbeat = item.LastHeartbeat
	}
	return metrics
}
