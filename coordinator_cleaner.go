package dbmq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
	"github.com/samber/lo"
)

// 清理过期消息
type cleanerTask struct {
	cfg *CoordinatorConfig
	repos
	// 每隔多久重新读取保留策略和消费低水位线：清理可能持续很久，期间可能有新的消费组上线，其他分区也会有消息过期
	reloadInterval time.Duration
	serverID       string // 只能在该数据库实例上清理，见 awaitHeartbeats
}

func newCleanerTask(cfg *CoordinatorConfig, repos repos) *cleanerTask {
	return &cleanerTask{cfg: cfg, repos: repos, reloadInterval: time.Minute}
}

func (c *cleanerTask) logger() *slog.Logger {
	return logger.GetLogger().With("component", "coordinator:cleaner")
}

func (c *cleanerTask) Name() string { return "coordinator cleaner" }

func (c *cleanerTask) Start(ctx context.Context) error {
	c.awaitHeartbeats(ctx)
	return gt.TickRun(ctx, gt.CRON_NOW, c.cfg.RetentionCheckInterval, 0, 0, func(ctx context.Context) *gt.TickOptions {
		c.logger().Debug("[LEADER] Starting message cleanup...")
		_ = c.clean(ctx) // 已记录日志
		return nil
	})
}

// awaitHeartbeats 等到同一个数据库实例连续可用 HeartbeatTimeout，使在线的消费者都在其上更新过心跳，此后只在该实例上清理。
//
// 否则以下情形中，在线的消费组会被当作不存在，尚未消费的消息随之被清理：
//   - 数据库停机时间超过 HeartbeatRetentionAge，恢复后它们的心跳被当作过期而删除；
//   - 异步复制的故障切换丢失了最近的心跳，其中有刚上线的消费组。
//
// 不能只等待固定的时间：等待期间数据库可能又中断或切换，消费者来不及更新心跳
func (c *cleanerTask) awaitHeartbeats(ctx context.Context) {
	step := min(time.Second, c.cfg.HeartbeatTimeout)
	c.serverID = ""
	for available := time.Duration(0); available < c.cfg.HeartbeatTimeout && ctx.Err() == nil; {
		gt.SleepCtx(ctx, step)
		probeCtx, cancel := context.WithTimeout(ctx, cleanStepTimeout)
		id, err := c.heartbeatRepo.ServerID(probeCtx)
		cancel()
		if available += step; err != nil || c.serverID != "" && id != c.serverID {
			available = 0
		}
		c.serverID = id
	}
}

func (c *cleanerTask) clean(ctx context.Context) error {
	log := c.logger()
	startTime := time.Now()
	heartbeatErr := c.cleanHeartbeats(ctx, log)
	total, err := c.cleanMessages(ctx, log)
	if err != nil && ctx.Err() == nil {
		log.Error("Failed to clean expired messages", "error", err)
	}
	log.Debug(fmt.Sprintf("Finished retention cleanup cycle in %v. Total messages deleted: %d", time.Since(startTime), total))
	return cmp.Or(err, heartbeatErr)
}

// cleanStepTimeout 清理中单次数据库操作的时限。整个清理没有时限：积压很多时可能持续数小时
const cleanStepTimeout = time.Minute

// cleanMessages 清理过期消息，直到全部清理完。
// 各分区轮流删除一批，避免积压多的分区使其他分区迟迟得不到清理。某个分区失败时继续清理其他分区，最后返回首个错误。
func (c *cleanerTask) cleanMessages(ctx context.Context, log *slog.Logger) (deleted int64, err error) {
	const batchSize = 1000
	limits, err := c.loadLimits(ctx, log)
	queue := limits.all
	checked := make(map[types.PartitionInfo]time.Time) // 各分区上次检查的时间
	after := make(map[types.PartitionInfo]int64)       // 各分区上一批的末尾，见 DeleteExpired
	var failed error
	for err == nil && len(queue) > 0 {
		if time.Since(limits.at) > c.reloadInterval {
			_ = c.cleanHeartbeats(ctx, log)
			if limits, err = c.loadLimits(ctx, log); err != nil {
				break
			}
			// 重新加入新增的分区，以及距上次检查已超过检查间隔的分区
			queued := lo.Keyify(queue)
			for _, p := range limits.all {
				if _, ok := queued[p]; !ok && time.Since(checked[p]) >= c.cfg.RetentionCheckInterval {
					queue = append(queue, p)
				}
			}
		}
		p := queue[0]
		queue = queue[1:]
		checked[p] = time.Now()
		limit, ok := limits.of[p]
		if !ok { // Topic 已删除，或保留时间无法识别
			continue
		}
		start := time.Now()
		stepCtx, cancel := context.WithTimeout(ctx, cleanStepTimeout)
		n, next, stepErr := c.messageRepo.DeleteExpired(stepCtx, limits.serverID, p.Topic, p.Partition, after[p], limit.maxSeq, limits.at.Add(-limit.retention), batchSize)
		cancel()
		if ctx.Err() != nil {
			return deleted, ctx.Err()
		}
		if errors.Is(stepErr, message.ErrServerChanged) {
			c.awaitServer(ctx, log)
			limits.at = time.Time{} // 立即重新读取
			queue = append(queue, p)
			continue
		}
		if stepErr != nil {
			log.Error("Failed to clean partition", "partition", p, "error", stepErr)
			failed = cmp.Or(failed, fmt.Errorf("clean partition %s-%d: %w", p.Topic, p.Partition, stepErr))
			continue
		}
		deleted += n
		if after[p] = next; next > 0 {
			queue = append(queue, p)
		}
		gt.SleepCtx(ctx, min(2*time.Since(start), 100*time.Millisecond)) // 按耗时休息，给正常读写留出余量
	}
	return deleted, cmp.Or(err, failed)
}

type cleanLimit struct {
	maxSeq    int64 // 只清理 seq 不大于它的消息
	retention time.Duration
}

// cleanLimits 各分区的清理范围
type cleanLimits struct {
	// 开始读取的时刻，早于它减去保留时间的才算过期。不能用当前时间：其后上线的消费组不在低水位线中，它尚未消费而刚到期的消息会被清理
	at  time.Time
	of  map[types.PartitionInfo]cleanLimit
	all []types.PartitionInfo
	// 读取低水位线时所在的数据库实例，只能清理它的消息：异步复制的故障切换会丢失最近的处理结果与进度，
	// 新主库上的低水位线更低，其后的消息须重新投递
	serverID string
}

// loadLimits 读取各分区当前的清理范围。数据库实例变化后，须先等待再读取，见 awaitHeartbeats
func (c *cleanerTask) loadLimits(ctx context.Context, log *slog.Logger) (cleanLimits, error) {
	for {
		limits, err := c.readLimits(ctx)
		if err != nil {
			return limits, err
		}
		if c.serverID == "" { // 手动清理没有等待过
			c.serverID = limits.serverID
		}
		if c.serverID == limits.serverID {
			return limits, nil
		}
		c.awaitServer(ctx, log)
	}
}

func (c *cleanerTask) awaitServer(ctx context.Context, log *slog.Logger) {
	log.Warn("Database server changed, waiting for heartbeats before resuming cleanup", "wait", c.cfg.HeartbeatTimeout)
	c.awaitHeartbeats(ctx)
}

func (c *cleanerTask) readLimits(ctx context.Context) (limits cleanLimits, err error) {
	ctx, cancel := context.WithTimeout(ctx, cleanStepTimeout)
	defer cancel()
	limits.at = time.Now()
	topics, err := c.topicRepo.GetAll(ctx)
	if err != nil {
		return limits, err
	}
	// 有消费进度的分区只清理低水位线及以下的消息；没有任何消费组的分区仅按时间清理
	watermarks, serverID, err := c.progressRepo.GetLowWatermarks(ctx, topics)
	if err != nil {
		return limits, err
	}
	limits.serverID = serverID
	limits.of = make(map[types.PartitionInfo]cleanLimit)
	for _, t := range topics {
		retention, err := t.Retention(c.cfg.DefaultRetentionAge)
		if err != nil {
			c.logger().Error("Topic 的保留时间无法识别，暂不清理其消息", "topic", t.Name, "error", err)
			continue
		}
		for i := range t.PartitionCount {
			p := types.PartitionInfo{Topic: t.Name, Partition: i}
			maxSeq, ok := watermarks[p]
			if !ok {
				maxSeq = math.MaxInt64
			}
			limits.of[p] = cleanLimit{maxSeq, retention}
			limits.all = append(limits.all, p)
		}
	}
	return limits, nil
}

// cleanHeartbeats 分批清理 mq_consumer_heartbeats 中过期的心跳记录,使用 Limit 防止长时间锁表
func (c *cleanerTask) cleanHeartbeats(ctx context.Context, log *slog.Logger) (err error) {
	const cleanupBatchSize = 500

	startTime := time.Now()

	var totalDeleted int64
	for {
		if ctx.Err() != nil {
			log.Debug("Heartbeat cleanup cancelled during batch processing")
			break
		}

		stepCtx, cancel := context.WithTimeout(ctx, cleanStepTimeout)
		var deletedCount int64
		deletedCount, err = c.heartbeatRepo.DeleteExpired(stepCtx, c.serverID, c.cfg.HeartbeatRetentionAge, cleanupBatchSize)
		cancel()
		if err != nil {
			if ctx.Err() == nil { // 停止时中断的不算失败
				log.Error("Failed to clean expired heartbeats", "error", err)
			}
			break
		}
		totalDeleted += deletedCount

		if deletedCount < int64(cleanupBatchSize) {
			break
		}

		gt.SleepCtx(ctx, 100*time.Millisecond)
	}

	if totalDeleted > 0 {
		log.Debug(fmt.Sprintf("Finished heartbeat retention cleanup in %v. Total heartbeats deleted: %d", time.Since(startTime), totalDeleted))
	}
	return err
}
