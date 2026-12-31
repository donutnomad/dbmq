package query

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

type groupGeneration struct {
	GroupID      string    `gorm:"column:group_id"`
	GenerationID int64     `gorm:"column:generation_id"`
	UpdatedAt    time.Time `gorm:"column:updated_at"`
}

// recentMemberWindow 查看单个消费组时，也列出心跳已超时、但在此时间内有过心跳的成员
const recentMemberWindow = time.Hour

// GetConsumerGroupMetrics 获取单个消费组的成员与各分区的积压
func (q *consumerQueryMySQL) GetConsumerGroupMetrics(ctx context.Context, groupID string) (*ConsumerGroupMetrics, error) {
	var metrics ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		groups, err := loadGenerations(tx.Where("group_id = ?", groupID))
		if err != nil {
			return err
		}
		group := groupGeneration{GroupID: groupID}
		if len(groups) > 0 {
			group = groups[0]
		}
		members, err := loadMembers(tx, []string{groupID}, recentMemberWindow)
		if err != nil {
			return err
		}
		metrics = newGroupMetrics(group, members[utils.FoldCase(groupID)])

		var progress []consumerprogressrepo.ProgressPO
		if err := tx.Where("group_id = ?", groupID).Find(&progress).Error; err != nil {
			return err
		}
		if progress, err = withCurrent(tx, progress); err != nil || len(progress) == 0 {
			return err
		}
		topics := lo.Uniq(lo.Map(progress, func(p consumerprogressrepo.ProgressPO, _ int) string { return p.Topic }))
		lags, err := loadPartitionLags(tx, progress, "topic IN ?", topics)
		if err != nil {
			return err
		}
		metrics.addLags(lags)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &metrics, nil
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
		members, err := loadMembers(tx, lo.Map(groups, func(g groupGeneration, _ int) string { return g.GroupID }), consumerHeartbeatTimeout)
		if err != nil {
			return err
		}
		for _, g := range groups {
			m := newGroupMetrics(g, members[utils.FoldCase(g.GroupID)])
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
	return q.lags.get(ctx, 10, func(ctx context.Context) (map[string]int64, error) {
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

// GetConsumerGroupsByTopic 获取消费指定 Topic 的消费组，成员只列出该 Topic 的分区
func (q *consumerQueryMySQL) GetConsumerGroupsByTopic(ctx context.Context, topic string) ([]ConsumerGroupMetrics, error) {
	var metrics []ConsumerGroupMetrics
	err := readSnapshot(ctx, q.db, func(tx *gorm.DB) error {
		var progress []consumerprogressrepo.ProgressPO
		if err := tx.Where("topic = ?", topic).Find(&progress).Error; err != nil {
			return err
		}
		progress, err := withCurrent(tx, progress)
		if err != nil || len(progress) == 0 {
			return err
		}
		lags, err := loadPartitionLags(tx, progress, "topic = ?", topic)
		if err != nil {
			return err
		}
		lagsByGroup := make(map[string][]PartitionLagMetrics)
		for i, p := range progress {
			group := utils.FoldCase(p.GroupID)
			lagsByGroup[group] = append(lagsByGroup[group], lags[i])
		}
		groups := lo.UniqBy(lo.Map(progress, func(p consumerprogressrepo.ProgressPO, _ int) string { return p.GroupID }), utils.FoldCase)
		members, err := loadMembers(tx, groups, consumerHeartbeatTimeout)
		if err != nil {
			return err
		}
		slices.Sort(groups)
		for _, group := range groups {
			m := newGroupMetrics(groupGeneration{GroupID: group}, members[utils.FoldCase(group)])
			for i := range m.Members {
				m.Members[i].Assignment = lo.PickBy(m.Members[i].Assignment, func(name string, _ []int) bool { return strings.EqualFold(name, topic) })
			}
			m.addLags(lagsByGroup[utils.FoldCase(group)])
			metrics = append(metrics, m)
		}
		return nil
	})
	return metrics, err
}

// loadPartitionLags 统计每条进度的积压，返回值与 progress 一一对应。where 限定读取批次表的范围，须包含 progress 的所有 Topic
func loadPartitionLags(tx *gorm.DB, progress []consumerprogressrepo.ProgressPO, where string, args ...any) ([]PartitionLagMetrics, error) {
	stats, err := loadBatchStats(tx, where, args...)
	if err != nil {
		return nil, err
	}
	counts, err := loadLagCounts(tx, progress, stats)
	if err != nil {
		return nil, err
	}
	return lo.Map(progress, func(p consumerprogressrepo.ProgressPO, i int) PartitionLagMetrics {
		return newPartitionLag(p, stats.get(p.Topic, p.Partition), counts[i])
	}), nil
}

// withCurrent 使各消费组已有进度的 Topic 恰好包含现有的全部分区。
//   - 补上没有进度的分区，按未消费计（与清理的低水位线一致），其 UpdatedAt 为零值：手动规则只覆盖部分分区时，其余分区不会被消费，须能看到其积压
//   - 去掉已不存在的 Topic 与分区：消费组在线时，Topic 以更少的分区重建后，原来的进度仍会保留
func withCurrent(tx *gorm.DB, progress []consumerprogressrepo.ProgressPO) ([]consumerprogressrepo.ProgressPO, error) {
	if len(progress) == 0 {
		return progress, nil
	}
	var topics []topicrepo.TopicPO
	if err := tx.Select("topic_name, partition_count").Find(&topics).Error; err != nil {
		return nil, err
	}
	partitionCounts := newPartitionMap[uint]()
	for _, t := range topics {
		partitionCounts.set(t.TopicName, 0, t.PartitionCount)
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
		count, _ := partitionCounts.lookup(p.Topic, 0)
		return p.Partition < count
	})
	for _, p := range progress {
		partitions := existing[key(p)]
		delete(existing, key(p)) // 每个消费组的每个 Topic 只补一次
		if partitions == nil {
			continue
		}
		count, _ := partitionCounts.lookup(p.Topic, 0)
		for i := range count {
			if !partitions[i] {
				result = append(result, consumerprogressrepo.ProgressPO{GroupID: p.GroupID, Topic: p.Topic, Partition: i, LastConsumedSeq: -1})
			}
		}
	}
	return result, nil
}

func loadGenerations(tx *gorm.DB) ([]groupGeneration, error) {
	var groups []groupGeneration
	if err := tx.Table("mq_consumer_group_generations").Select("group_id, generation_id, updated_at").Find(&groups).Error; err != nil {
		return nil, fmt.Errorf("failed to get consumer group generations: %w", err)
	}
	return groups, nil
}

// loadMembers 返回各消费组中没有下线、且在 window 内有过心跳的成员，以小写的消费组 ID 为键：数据库比较消费组时不区分大小写
func loadMembers(tx *gorm.DB, groupIDs []string, window time.Duration) (map[string][]ConsumerMember, error) {
	var heartbeats []heartbeatrepo.HeartbeatPO
	if err := heartbeatsWithin(tx, window).Where("group_id IN ?", groupIDs).Find(&heartbeats).Error; err != nil {
		return nil, err
	}
	members, err := newMembers(tx.Statement.Context, tx, heartbeats)
	return lo.GroupBy(members, func(m ConsumerMember) string { return utils.FoldCase(m.GroupID) }), err
}

// newMembers 转换心跳记录，已下线的排在最后，其余按消费组与消费者 ID 排序。
// 不能用 ORDER BY：每行含有分配到的全部分区，分区达数千个时一行就超过 sort_buffer_size，数据库会报错 1038
func newMembers(ctx context.Context, db interfaces.DB, heartbeats []heartbeatrepo.HeartbeatPO) ([]ConsumerMember, error) {
	offset, err := heartbeatrepo.ClockOffset(ctx, db)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(heartbeats, func(a, b heartbeatrepo.HeartbeatPO) int {
		if a.Offline != b.Offline {
			return lo.Ternary(a.Offline, 1, -1)
		}
		return cmp.Or(cmp.Compare(a.GroupID, b.GroupID), cmp.Compare(a.ConsumerID, b.ConsumerID))
	})
	return lo.Map(heartbeats, func(hb heartbeatrepo.HeartbeatPO, _ int) ConsumerMember {
		m := ConsumerMember{
			GroupID:          hb.GroupID,
			ConsumerID:       hb.ConsumerID,
			GenerationID:     int(hb.GenerationID),
			Status:           StatusOnline,
			LastHeartbeat:    hb.LastHeartbeat.Add(offset),
			SubscribedTopics: hb.SubscribedTopics,
			Assignment:       make(map[string][]int),
		}
		if hb.Offline {
			m.Status = StatusOffline
		} else if time.Since(m.LastHeartbeat) > consumerHeartbeatTimeout {
			m.Status = StatusTimeout
		}
		if hb.OfflineAt != nil {
			m.OfflineAt = lo.ToPtr(hb.OfflineAt.Add(offset))
		}
		for _, p := range hb.AssignedPartitions {
			m.Assignment[p.Topic] = append(m.Assignment[p.Topic], int(p.Partition))
		}
		return m
	}), nil
}

// heartbeatsWithin 筛选没有下线、且在 window 内有过心跳的消费者。心跳由数据库写入时间，因此也以数据库时间判断
func heartbeatsWithin(tx *gorm.DB, timeout time.Duration) *gorm.DB {
	return tx.Model(&heartbeatrepo.HeartbeatPO{}).
		Where("offline = FALSE AND last_heartbeat > NOW(3) - INTERVAL ? SECOND", int(timeout.Seconds()))
}

func newGroupMetrics(group groupGeneration, members []ConsumerMember) ConsumerGroupMetrics {
	online := lo.CountBy(members, func(m ConsumerMember) bool { return m.Status == StatusOnline })
	return ConsumerGroupMetrics{
		GroupID:      group.GroupID,
		State:        lo.Ternary(online > 0, "Active", "Dead"),
		OnlineCount:  online,
		Members:      members,
		GenerationID: group.GenerationID,
		UpdatedAt:    group.UpdatedAt,
	}
}

// addLags 填入各分区的积压，按 Topic 与分区排序
func (m *ConsumerGroupMetrics) addLags(lags []PartitionLagMetrics) {
	slices.SortStableFunc(lags, func(a, b PartitionLagMetrics) int {
		return cmp.Or(cmp.Compare(utils.FoldCase(a.Topic), utils.FoldCase(b.Topic)), cmp.Compare(a.Partition, b.Partition))
	})
	m.PartitionLags = lags
	m.Lag = lo.SumBy(lags, func(l PartitionLagMetrics) int64 { return l.Lag })
}
