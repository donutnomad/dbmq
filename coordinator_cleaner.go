package dbmq

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
)

// 清理过期消息
type cleanerTask struct {
	cfg *CoordinatorConfig
	repos
}

func newCleanerTask(cfg *CoordinatorConfig, repos repos) *cleanerTask {
	return &cleanerTask{cfg: cfg, repos: repos}
}

func (c *cleanerTask) logger() *slog.Logger {
	return logger.GetLogger().With("component", "coordinator:cleaner")
}

func (c *cleanerTask) Name() string { return "coordinator cleaner" }

func (c *cleanerTask) Start(ctx context.Context) error {
	return gt.TickRun(ctx, gt.CRON_NOW, c.cfg.RetentionCheckInterval, 0, 0, func(ctx context.Context) *gt.TickOptions {
		c.logger().Debug("[LEADER] Starting message cleanup...")
		c.clean(ctx)
		return nil
	})
}

// cleanPassDuration 每隔多久重新读取保留策略和消费低水位线：清理可能持续很久，期间可能有新的消费组上线
const cleanPassDuration = time.Minute

func (c *cleanerTask) clean(ctx context.Context) {
	log := c.logger()
	startTime := time.Now()
	c.cleanHeartbeats(ctx, log)

	var total int64
	for ctx.Err() == nil {
		deleted, finished, err := c.cleanMessages(ctx, log)
		total += deleted
		if err != nil {
			log.Error("Failed to clean expired messages", "error", err)
			break
		}
		if finished {
			break
		}
	}
	log.Debug(fmt.Sprintf("Finished retention cleanup cycle in %v. Total messages deleted: %d", time.Since(startTime), total))
}

// cleanMessages 清理过期消息，持续约 cleanPassDuration 仍未清理完时 finished 为 false。
// 各分区轮流删除一批，避免积压多的分区使其他分区迟迟得不到清理。
func (c *cleanerTask) cleanMessages(ctx context.Context, log *slog.Logger) (deleted int64, finished bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*cleanPassDuration)
	defer cancel()
	start := time.Now()
	topics, err := c.topicRepo.GetAll(ctx)
	if err != nil {
		return 0, false, err
	}
	// 有消费进度的分区只清理低水位线以下的消息；没有任何消费组的分区仅按时间清理
	watermarks, err := c.progressRepo.GetLowWatermarks(ctx, topics)
	if err != nil {
		return 0, false, err
	}
	type target struct {
		types.PartitionInfo
		maxSeq    int64
		retention time.Duration
	}
	var targets []target
	for _, t := range topics {
		retention := t.Retention(c.cfg.DefaultRetentionAge)
		for i := range t.PartitionCount {
			p := types.PartitionInfo{Topic: t.Name, Partition: i}
			maxSeq, ok := watermarks[p]
			if !ok {
				maxSeq = math.MaxInt64
			}
			targets = append(targets, target{p, maxSeq, retention})
		}
	}

	const batchSize = 1000
	for len(targets) > 0 && time.Since(start) < cleanPassDuration {
		targets = slices.DeleteFunc(targets, func(t target) bool {
			if ctx.Err() != nil {
				return false
			}
			start := time.Now()
			n, err := c.messageRepo.DeleteExpired(ctx, t.Topic, t.Partition, t.maxSeq, time.Now().Add(-t.retention), batchSize)
			if err != nil {
				log.Error("Failed to clean partition", "partition", t.PartitionInfo, "error", err)
				return true
			}
			deleted += n
			if n > 0 { // 按耗时休息，给正常读写留出余量
				gt.SleepCtx(ctx, min(2*time.Since(start), 100*time.Millisecond))
			}
			return n < batchSize
		})
		if ctx.Err() != nil {
			return deleted, false, ctx.Err()
		}
	}
	return deleted, len(targets) == 0, nil
}

// cleanHeartbeats 分批清理 mq_consumer_heartbeats 中过期的心跳记录,使用 Limit 防止长时间锁表
func (c *cleanerTask) cleanHeartbeats(ctx context.Context, log *slog.Logger) {
	const cleanupBatchSize = 500

	startTime := time.Now()

	var totalDeleted int64
	for {
		if ctx.Err() != nil {
			log.Debug("Heartbeat cleanup cancelled during batch processing")
			break
		}

		deletedCount, err := c.heartbeatRepo.DeleteExpired(ctx, c.cfg.HeartbeatRetentionAge, cleanupBatchSize)
		if err != nil {
			log.Error("Failed to clean expired heartbeats", "error", err)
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
}
