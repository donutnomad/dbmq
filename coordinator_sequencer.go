package dbmq

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
)

const (
	sequenceBatchSize    = 2000             // 单个编号事务处理的最大批次数
	minSequenceTimeout   = 5 * time.Second  // 单个编号事务的超时时间，见 sequencer.timeout
	maxSequenceTimeout   = 30 * time.Second // 同上
	sequenceErrorBackoff = time.Second      // 编号失败后的重试间隔
	sequenceSlowBackoff  = time.Second      // 查询变慢时，两次编号的最大间隔

	// 非 Leader 实例的空闲检查间隔，避免实例越多空查询越多。
	// 也是 Leader 失联到重新选出期间，消息从提交到可消费的最大附加延迟
	standbySequenceInterval = 500 * time.Millisecond
)

// sequencer 持续为已提交的消息分配消费序号，未编号的消息对消费者不可见。
// 并发安全由 message.Repo.AssignSeqs 的行锁保证，因此多个实例可以同时运行；
// 是否为 Leader 只影响空闲检查的频率，不影响正确性。
type sequencer struct {
	repo     message.Repo
	interval time.Duration
	isLeader func() bool
	// 单次编号的时限，仅由 run 访问。平时较短：主库断电后切换时，连接不会报错，只能等到超时；
	// 数据库很慢时逐次放宽，否则会一直超时
	timeout time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func newSequencer(repo message.Repo, interval time.Duration, isLeader func() bool) *sequencer {
	return &sequencer{repo: repo, interval: interval, isLeader: isLeader, timeout: minSequenceTimeout}
}

func (s *sequencer) start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel, s.done = cancel, make(chan struct{})
	go func(done chan struct{}) {
		defer close(done)
		s.run(ctx)
	}(s.done)
}

func (s *sequencer) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel == nil {
		return
	}
	s.cancel()
	<-s.done
	s.cancel = nil
}

func (s *sequencer) run(ctx context.Context) {
	var last time.Duration // 上一次编号的耗时
	for ctx.Err() == nil {
		start := time.Now()
		n, err := s.assign(ctx)
		took := time.Since(start)
		slow := min(took, last, sequenceSlowBackoff)
		last = took
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			s.logger().Error("分配消息序号失败，新消息暂不可消费", "error", err)
			gt.SleepCtx(ctx, sequenceErrorBackoff)
		case n < sequenceBatchSize: // 没有积压
			// 查询持续变慢时降低频率，避免占满数据库。不能只看这一次：数据库偶尔卡顿时编号被阻塞，恢复后不应再等待同样长的时间
			gt.SleepCtx(ctx, max(s.idleInterval(), slow))
		}
	}
}

func (s *sequencer) idleInterval() time.Duration {
	if s.isLeader() {
		return s.interval
	}
	return max(s.interval, standbySequenceInterval)
}

func (s *sequencer) assign(ctx context.Context) (int, error) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	n, err := s.repo.AssignSeqs(ctx, sequenceBatchSize)
	if err == nil {
		s.timeout = min(max(3*time.Since(start), minSequenceTimeout), maxSequenceTimeout)
	} else if ctx.Err() != nil {
		s.timeout = min(2*s.timeout, maxSequenceTimeout)
	}
	return n, err
}

func (s *sequencer) logger() *slog.Logger {
	return logger.GetLogger().With("component", "coordinator:sequencer")
}
