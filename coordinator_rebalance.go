package dbmq

import (
	"context"
	"fmt"
	"log/slog"
	"maps"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
	"github.com/samber/lo"
)

type coordinatorTask struct {
	cfg *CoordinatorConfig
	repos
	last map[string]groupInput // 各消费组上次重新均衡时的情况，键为忽略大小写的消费组名：同组消费者的大小写可能不同
}

func newCoordinatorTask(cfg *CoordinatorConfig, repos repos) *coordinatorTask {
	return &coordinatorTask{cfg: cfg, repos: repos, last: make(map[string]groupInput)}
}

func (t *coordinatorTask) Name() string { return "coordinator" }

func (t *coordinatorTask) logger() *slog.Logger {
	return logger.GetLogger().With("component", "coordinator")
}

func (t *coordinatorTask) Start(ctx context.Context) error {
	log := t.logger()
	log.Debug("[LEADER] Coordinator leader loop started.")

	return gt.TickRun(ctx, gt.CRON, t.cfg.RebalanceInterval, 0, 0, func(ctx context.Context) *gt.TickOptions {
		log.Debug("[LEADER] Starting global rebalance scan...")
		t.tryRebalanceGroups(ctx)
		return nil
	})
}

// tryRebalanceGroups 扫描并触发所有消费组的重新均衡。
// 时限只针对单个消费组：若限制整轮的时间，消费组很多且网络延迟高时，排在后面的消费组永远得不到分配
func (t *coordinatorTask) tryRebalanceGroups(ctx context.Context) {
	log := t.logger()

	// 找到活跃的消费组IDs
	findCtx, cancel := context.WithTimeout(ctx, t.cfg.RebalanceTimeout)
	activeGroupIds, err := t.groupRepo.FindAllActiveGroups(findCtx, t.cfg.HeartbeatTimeout)
	cancel()
	if err != nil {
		if ctx.Err() == nil { // 停止时中断的不算失败
			log.Error("[LEADER] Failed to scan for active groups", "error", err)
		}
		return
	}
	if len(activeGroupIds) == 0 {
		return
	}
	log.Debug(fmt.Sprintf("[LEADER] [scanAndRebalanceAllGroups] Found active consumer groups: %v", activeGroupIds))

	for _, groupID := range activeGroupIds {
		if ctx.Err() != nil {
			return
		}
		if err := t.tryRebalance(ctx, groupID); err != nil && ctx.Err() == nil {
			log.Error("[LEADER] Rebalance failed for group", "group", groupID, "error", err)
		}
	}
}

// groupInput 决定分配结果的全部输入，没有变化时不必重新均衡
type groupInput struct {
	members map[string][]string              // 消费者 -> 订阅的 Topic
	topics  map[string]int                   // Topic -> 分区数
	manual  map[string][]types.PartitionInfo // 消费者 -> 手动分配的分区
	// 重新加入选举后仍保留上次的情况，其间可能由另一个实例重新分配过，之后成员又恢复原样，只有代际能反映出来
	generation uint
	// 数据库实例变化后须重新均衡：异步复制的故障切换可能丢失了更新的代际，而消费者已用它在新主库上写入进度，此后的提交都会被当作旧代际忽略。
	// 现有的代际恰与上次相同时无从察觉：丢失的那次重新均衡由另一个实例执行，之后本实例又成为 Leader
	serverID string
}

func (a groupInput) equal(b groupInput) bool {
	return a.generation == b.generation && a.serverID == b.serverID && maps.Equal(a.topics, b.topics) &&
		maps.EqualFunc(a.members, b.members, utils.SameElements) && maps.EqualFunc(a.manual, b.manual, utils.SameElements)
}

// tryRebalance 在成员、订阅、分区数、手动规则或代际变化时重新分配分区。代际也可能由外部递增，如 TriggerRebalance API
func (t *coordinatorTask) tryRebalance(parentCtx context.Context, groupID string) error {
	log := t.logger()
	ctx, cancel := context.WithTimeout(parentCtx, t.cfg.RebalanceTimeout)
	defer cancel()

	consumers, err := t.heartbeatRepo.FindActive(ctx, groupID, t.cfg.HeartbeatTimeout)
	if err != nil {
		return fmt.Errorf("find active consumers: %w", err)
	}
	partitions, err := partitionsFor(ctx, t.topicRepo, consumers)
	if err != nil {
		return err
	}
	manual, err := t.manualAssignmentRepo.GetMatching(ctx, groupID, lo.Map(consumers, func(c *heartbeat.Heartbeat, _ int) string { return c.ConsumerID }))
	if err != nil {
		return fmt.Errorf("get manual assignments: %w", err)
	}
	current := groupInput{
		members: lo.SliceToMap(consumers, func(c *heartbeat.Heartbeat) (string, []string) { return c.ConsumerID, c.SubscribedTopics }),
		topics:  lo.CountValuesBy(partitions, func(p types.PartitionInfo) string { return p.Topic }),
		manual:  manual,
	}
	generation, err := t.groupRepo.GetGeneration(ctx, groupID)
	if err != nil {
		return fmt.Errorf("get generation: %w", err)
	}
	if generation != nil {
		current.generation, current.serverID = generation.GenerationID, generation.ServerID
	} else if current.serverID, err = t.heartbeatRepo.ServerID(ctx); err != nil {
		return fmt.Errorf("get server id: %w", err)
	}

	key := utils.FoldCase(groupID)
	last, known := t.last[key]
	if !known && len(consumers) == 0 {
		return nil
	}
	// 心跳行被删除后，消费者会以代际 0 重建它，此时其他输入都没有变化，但它已没有分区
	outdated := lo.SomeBy(consumers, func(c *heartbeat.Heartbeat) bool { return c.GenerationID != current.generation })
	if known && !outdated && current.equal(last) {
		return nil
	}

	log.Info("[LEADER] Rebalancing", "group", groupID, "old members", lo.Keys(last.members), "new members", lo.Keys(current.members))
	current.generation, err = t.groupRepo.IncrementAndUpdateAssignments(ctx, groupID, calculateAssignments(consumers, partitions, manual))
	if err != nil {
		return fmt.Errorf("update assignments: %w", err)
	}
	if len(consumers) == 0 {
		delete(t.last, key)
	} else {
		t.last[key] = current
	}
	log.Info("[LEADER] Rebalanced", "group", groupID, "generation", current.generation, "members", len(consumers))
	return nil
}
