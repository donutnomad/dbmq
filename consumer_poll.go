package dbmq

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

const (
	fetchRetryBaseDelay = time.Second
	fetchRetryMaxDelay  = 5 * time.Second

	idlePollInterval = 100 * time.Millisecond // timeout 为 0 且没有消息时，两次 Poll 的间隔
)

func defaultFetchRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	exponent := min(attempt-1, 5)
	delay := fetchRetryBaseDelay << exponent
	if delay > fetchRetryMaxDelay {
		delay = fetchRetryMaxDelay
	}

	// 使用 80%-100% 向下 jitter，保证实际延迟不超过上限。
	jitterWindow := delay / 5
	return delay - time.Duration(rand.Int64N(int64(jitterWindow)+1))
}

func (c *Consumer) nextFetchRetryDelay(attempt int) time.Duration {
	if c.fetchRetryDelay != nil {
		return c.fetchRetryDelay(attempt)
	}
	return defaultFetchRetryDelay(attempt)
}

// ErrFailedFetchMessage 表示消息拉取失败。
// 底层错误可能是内部 Fetch context 超时；调用方应先用 errors.As
// 匹配 ErrFailedFetchMessage，再判断调用方 context 的 Canceled/DeadlineExceeded。
type ErrFailedFetchMessage struct {
	err error
}

func (e *ErrFailedFetchMessage) Error() string {
	return e.err.Error()
}

func (e *ErrFailedFetchMessage) Unwrap() error {
	return e.err
}

// PollLoopTimeout 使用动态超时时间进行消息轮询循环
// fn 函数可以根据上次消息数量动态调整下次轮询的超时时间
// 每个 Consumer 实例同时执行一个 Poll；其他 Poll 会等待当前轮询完成或 context 取消。
// onMessage 内应通过取消 context 停止循环，Close 由 PollLoop 返回后的外层执行。
func (c *Consumer) PollLoopTimeout(ctx context.Context, fn func(c *Consumer, lastMessageCount int64) time.Duration, onMessage func(messages []ConsumerMessage)) error {
	var timeA = time.NewTimer(0)
	defer timeA.Stop()

	var lastMessageCount int64 = 0
	var pollImmediately bool
	var consecutiveFetchFailures int
	var unsubscribed int
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.actor.lifecycleDone():
			return context.Canceled
		case <-timeA.C:
		}
		if current := c.actor.getState(ctx); !current.ready() {
			if current.State == StateUninitialized {
				if unsubscribed++; unsubscribed == 2 { // 首次检查时可能即将订阅
					c.logger().Warn("尚未调用 SubscribeTopics，不会收到消息", "group-id", c.config.GroupID, "consumer-id", c.ID())
				}
			}
			c.logger().Debug(fmt.Sprintf("[CONSUMER-%s] PollLoop: not ready", c.config.GroupID))
			timeA.Reset(1 * time.Second)
			continue
		}

		pollTimeout := fn(c, lastMessageCount)
		idleDelay := time.Duration(0)
		if pollTimeout <= 0 { // Poll 不等待，没有消息时须由循环等待，否则会不停地查询数据库
			idleDelay = idlePollInterval
		}
		// 自定义 Waiter 不会因已有积压而提前返回，因此这次不等待。其他情况下 Poll 有新消息就立即返回，不能把 timeout 改为 0：
		// 那会立即重新投递正在另一个 goroutine 中处理的消息
		if pollImmediately && c.actor.customWaiter {
			pollTimeout = 0
		}
		pollImmediately = false

		messages, err := c.Poll(ctx, pollTimeout)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}

			var rebalanceErr *ErrRebalanceInProgress
			if errors.As(err, &rebalanceErr) { // 正在重平衡
				pollImmediately = true
				timeA.Reset(0)
				continue
			}

			var fetchErr *ErrFailedFetchMessage
			if errors.As(err, &fetchErr) {
				consecutiveFetchFailures++
				retryDelay := c.nextFetchRetryDelay(consecutiveFetchFailures)
				c.logger().Error("failed to batch fetch messages; retrying",
					"consumer-id", c.ID(),
					"error", fetchErr,
					"retry-after", retryDelay,
					"consecutive-failures", consecutiveFetchFailures,
				)
				pollImmediately = true
				timeA.Reset(retryDelay)
				continue
			}

			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}

			c.logger().Error("unexpected poll error; retrying", "consumer-id", c.ID(), "error", err)
			pollImmediately = true
			timeA.Reset(1 * time.Second)
			continue
		} else {
			consecutiveFetchFailures = 0
			select {
			case <-c.actor.lifecycleDone():
				return context.Canceled
			default:
			}
			lastMessageCount = int64(len(messages))
			if messages == nil {
				timeA.Reset(500 * time.Millisecond)
				continue
			}
			if len(messages) == 0 {
				timeA.Reset(idleDelay)
				continue
			}
			if !c.actor.deliver(messages, onMessage) {
				return context.Canceled
			}
		}
		timeA.Reset(0)
	}
}

// PollLoop 使用固定超时时间进行消息轮询循环，依次处理收到的每一批消息。
// 数据库故障等错误会自行重试，只在 ctx 结束或 Consumer 关闭后返回
func (c *Consumer) PollLoop(ctx context.Context, timeout time.Duration, onMessage func(messages []ConsumerMessage)) error {
	return c.PollLoopTimeout(ctx, func(c *Consumer, lastMessageCount int64) time.Duration {
		return timeout
	}, onMessage)
}

// Poll 从订阅的Topic和分区中拉取消息
//
// timeout 是没有新消息时的最长等待时间，调用时已有尚未投递过的消息则立即返回
// （启用通知时，与上次返回消息至少间隔 ConsumerConfig.MinPollInterval，有积压时除外）。注意：
//   - 未启用或收不到 Redis 通知时，等待期间到达的消息最多晚 5 秒返回
//   - 每次都从已提交的位置开始拉取，未提交的消息会再次投递，每个分区一次最多 PollFetchLimit 条：
//     处理完一批就应提交（自动提交模式下为 Acknowledge），攒很多批再提交会使大部分拉取都是重复的消息
//   - 分区有已投递未提交的消息时，新到达的消息不会使 Poll 提前返回，要等提交后，或自上次投递起累计等满 timeout。
//     因此不要固定攒 N 次 Poll 再提交：各分区都有消息未提交时，每次都要等满 timeout。需要攒批时，按条数与时间提交，
//     并使 timeout 明显长于提交的间隔，否则提交之前就会重新投递。条数不要超过 PollFetchLimit 乘以分到的分区数，否则凑不满，
//     每批都要等到时间；处理前先按 Topic、Partition、Seq 去重：重新投递的与原来的一起提交时，业务会重复执行，而提交不会报错
//   - 没有消息时返回空，也可能是因为没有分到分区（消费者多于分区，或 Topic 尚未创建）。读到空就退出的程序，应以 IsReady 为 true 时返回的空为准
//   - 心跳与是否调用 Poll 无关：不再调用 Poll 而没有 Close 时，分区不会移交给其他成员，其中的消息一直积压
//
// 会返回的错误:
// - ErrFailedFetchMessage（包括内部数据库查询超时；应优先使用 errors.As 分类），继续调用 Poll 即可，使用方可自行延长重试的间隔
// - ErrRebalanceInProgress：尚未分到分区或正在重新均衡，每次启动后都会出现，继续调用 Poll 即可，不要重建消费者
// - context.DeadlineExceeded（调用方 context 到期，且未匹配 ErrFailedFetchMessage）
// - context.Canceled（调用方取消或 Consumer 关闭，且未匹配 ErrFailedFetchMessage）
func (c *Consumer) Poll(ctx context.Context, timeout time.Duration) ([]ConsumerMessage, error) {
	return c.actor.Poll(ctx, timeout)
}
