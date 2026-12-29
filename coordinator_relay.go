package dbmq

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/inbox"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
	"github.com/redis/go-redis/v9"
)

const (
	relayBatchSize    = 1000             // 一次转发的最大消息数
	minRelayTimeout   = 5 * time.Second  // 单次转发的超时时间，见 relayer.timeout
	maxRelayTimeout   = 30 * time.Second // 同上
	relayErrorBackoff = time.Second      // 转发失败后的重试间隔
	relaySlowBackoff  = time.Second      // 查询变慢时，两次转发的最大间隔

	// 非 Leader 实例的空闲检查间隔，避免实例越多空查询越多。
	// 也是 Leader 失联到重新选出期间，消息从提交到可消费的最大附加延迟
	standbyRelayInterval = 500 * time.Millisecond

	inboxCleanInterval = 5 * time.Second // 删除已转发的消息的间隔
)

// relayer 持续把收件箱中已提交的消息转发到消息表，转发后才可消费。
// 不重复、不乱序由 inbox.Repo.Relay 的行锁保证，因此多个实例可以同时运行；
// 是否为 Leader 只影响空闲检查的频率，不影响正确性。
type relayer struct {
	repo     inbox.Repo
	interval time.Duration
	isLeader func() bool
	notify   func([]types.PartitionInfo) // 转发后通知消费者，不能阻塞
	// 单次转发的时限，仅由 run 访问。平时较短：主库断电后切换时，连接不会报错，只能等到超时；
	// 数据库很慢时逐次放宽，否则会一直超时
	timeout time.Duration

	cancel context.CancelFunc // 与 done 仅由 Coordinator 在持有 mu 时访问
	done   chan struct{}
}

func newRelayer(repo inbox.Repo, interval time.Duration, isLeader func() bool, notify func([]types.PartitionInfo)) *relayer {
	return &relayer{repo: repo, interval: interval, isLeader: isLeader, notify: notify, timeout: minRelayTimeout}
}

func (r *relayer) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan struct{})
	go func(done chan struct{}) {
		defer close(done)
		r.run(ctx)
	}(r.done)
}

func (r *relayer) stop() {
	if r.cancel == nil {
		return
	}
	r.cancel()
	<-r.done
	r.cancel = nil
}

func (r *relayer) run(ctx context.Context) {
	var last time.Duration // 上一次转发的耗时
	for ctx.Err() == nil {
		start := time.Now()
		n, err := r.relay(ctx)
		took := time.Since(start)
		slow := min(took, last, relaySlowBackoff)
		last = took
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			r.logger().Error("转发消息失败，新消息暂不可消费", "error", err)
			gt.SleepCtx(ctx, relayErrorBackoff)
		case n < relayBatchSize: // 没有积压
			wait := r.interval
			if n == 0 && !r.isLeader() {
				wait = max(wait, standbyRelayInterval)
			}
			// 查询持续变慢时降低频率，避免占满数据库。不能只看这一次：数据库偶尔卡顿时转发被阻塞，恢复后不应再等待同样长的时间
			gt.SleepCtx(ctx, max(wait, slow))
		}
	}
}

func (r *relayer) relay(ctx context.Context) (int, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	n, partitions, err := r.repo.Relay(ctx, relayBatchSize)
	if err == nil {
		r.timeout = min(max(3*time.Since(start), minRelayTimeout), maxRelayTimeout)
	} else if ctx.Err() != nil {
		r.timeout = min(2*r.timeout, maxRelayTimeout)
	}
	if len(partitions) > 0 {
		r.notify(partitions)
	}
	return n, err
}

func (r *relayer) logger() *slog.Logger {
	return logger.GetLogger().With("component", "coordinator:relay")
}

// inboxCleaner 定时删除收件箱中已转发的消息，仅在 Leader 上运行
type inboxCleaner struct{ repo inbox.Repo }

func (c *inboxCleaner) Name() string { return "coordinator inbox cleaner" }

func (c *inboxCleaner) Start(ctx context.Context) error {
	return gt.TickRun(ctx, gt.CRON_NOW, inboxCleanInterval, 0, 0, func(ctx context.Context) *gt.TickOptions {
		stepCtx, cancel := context.WithTimeout(ctx, cleanStepTimeout) // 没有删完的，下一轮继续
		defer cancel()
		if err := c.repo.DeleteRelayed(stepCtx); err != nil && ctx.Err() == nil {
			logger.GetLogger().Error("删除收件箱中已转发的消息失败", "component", "coordinator:inbox", "error", err)
		}
		return nil
	})
}

// publisher 在后台经由 Redis 通知消费者有新消息。Redis 响应慢或挂起时，期间的通知合并，不影响转发
type publisher struct {
	redis redis.UniversalClient

	mu      sync.Mutex
	pending map[types.PartitionInfo]struct{}
	running bool // run 正在运行
}

func (p *publisher) publish(partitions []types.PartitionInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == nil {
		p.pending = make(map[types.PartitionInfo]struct{})
	}
	for _, partition := range partitions {
		p.pending[partition] = struct{}{}
	}
	if !p.running {
		p.running = true
		go p.run()
	}
}

// run 发送通知，直到没有待发送的
func (p *publisher) run() {
	for {
		p.mu.Lock()
		batch := p.pending
		p.pending = nil
		p.running = len(batch) > 0
		p.mu.Unlock()
		if len(batch) == 0 {
			return
		}
		var failed error
		for partition := range batch {
			if err := p.redis.Publish(context.Background(), notifyChannel(partition.Topic, partition.Partition), "new_message").Err(); err != nil {
				failed = err
			}
		}
		if failed != nil {
			logger.GetLogger().Warn("Redis 通知发送失败，空闲的消费者最多晚 5 秒收到新消息", "component", "coordinator:relay", "error", failed)
		}
	}
}
