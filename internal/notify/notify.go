// Package notify 在后台维持对分区新消息通知的订阅
package notify

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/samber/lo"
)

const (
	retryInterval = 500 * time.Millisecond // 订阅失败或中断后的重试间隔
	closeTimeout  = time.Second            // Close 等待后台 goroutine 退出的时间上限。对端不通时，receive 可能长时间不返回
)

// Receive 订阅 partitions 并接收通知，直到订阅失效或 ctx 取消。订阅生效后调用一次 ready，此后每收到一个通知调用一次 notify
type Receive func(ctx context.Context, partitions []types.PartitionInfo, ready func(), notify func(types.PartitionInfo)) error

// Notifier 是 dbmq.Notifier 的实现，由 Receive 决定通知的来源。
//
// 所有网络操作都在后台 goroutine 中进行：Subscribe 由消费者的主循环调用，对端不通时不能阻塞它，否则会耽误心跳。
// 订阅生效前后到达的通知可能丢失，因此每次生效都会唤醒一次等待者，由其重新检查。
type Notifier struct {
	receive Receive
	healthy atomic.Bool

	mu         sync.Mutex
	partitions map[types.PartitionInfo]struct{} // 要订阅的分区
	changed    chan struct{}                    // partitions 变化时关闭并重建
	exited     chan struct{}                    // 后台 goroutine 退出后关闭；未启动时为 nil

	notifyCh chan types.PartitionInfo
	done     chan struct{}
	closed   atomic.Bool
}

func New(receive Receive) *Notifier {
	return &Notifier{
		receive:    receive,
		partitions: make(map[types.PartitionInfo]struct{}),
		changed:    make(chan struct{}),
		notifyCh:   make(chan types.PartitionInfo, 100),
		done:       make(chan struct{}),
	}
}

// Subscribe 订阅指定分区的通知，在后台生效
func (n *Notifier) Subscribe(partitions []types.PartitionInfo) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed.Load() {
		return errors.New("notifier is closed")
	}
	before := len(n.partitions)
	for _, p := range partitions {
		n.partitions[p] = struct{}{}
	}
	n.partitionsChanged(before)
	if n.exited == nil && len(n.partitions) > 0 {
		n.exited = make(chan struct{})
		go n.run()
	}
	return nil
}

// Unsubscribe 取消订阅指定分区的通知，在后台生效
func (n *Notifier) Unsubscribe(partitions []types.PartitionInfo) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	before := len(n.partitions)
	for _, p := range partitions {
		delete(n.partitions, p)
	}
	n.partitionsChanged(before)
	return nil
}

// partitionsChanged 分区数量与之前不同时唤醒后台 goroutine，调用时须持有 mu
func (n *Notifier) partitionsChanged(before int) {
	if len(n.partitions) != before {
		close(n.changed)
		n.changed = make(chan struct{})
	}
}

// run 按 partitions 维持订阅，直到 Close
func (n *Notifier) run() {
	defer close(n.exited)
	defer close(n.notifyCh)
	logged := false
	for {
		n.mu.Lock()
		partitions, changed := lo.Keys(n.partitions), n.changed
		n.mu.Unlock()

		var retry <-chan time.Time
		if len(partitions) > 0 {
			err := n.receiveUntil(changed, partitions)
			if n.healthy.Swap(false) {
				n.push(types.PartitionInfo{}) // 此后收不到通知，等待者须改为定期检查
				logged = false
			}
			if err != nil && !logged { // 每次失效只记录一次
				logger.GetLogger().Warn("新消息通知的订阅失效，恢复之前新消息可能延迟数秒才被发现", "component", "notifier", "error", err)
				logged = true
			}
			retry = time.After(retryInterval)
		}
		select {
		case <-n.done:
			return
		case <-changed:
		case <-retry:
		}
	}
}

// receiveUntil 接收通知，直到订阅失效、changed 关闭或 Close。仅在订阅失效时返回错误
func (n *Notifier) receiveUntil(changed <-chan struct{}, partitions []types.PartitionInfo) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-n.done:
		case <-changed:
		case <-ctx.Done():
		}
		cancel()
	}()
	err := n.receive(ctx, partitions, func() {
		n.healthy.Store(true)
		n.push(types.PartitionInfo{})
	}, n.push)
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (n *Notifier) push(p types.PartitionInfo) {
	select {
	case n.notifyCh <- p:
	default: // 等待者尚未处理之前的通知，其后会检查所有分区
	}
}

// NotifyCh 返回通知 channel
func (n *Notifier) NotifyCh() <-chan types.PartitionInfo {
	return n.notifyCh
}

// Close 关闭 notifier
func (n *Notifier) Close() error {
	if !n.closed.CompareAndSwap(false, true) {
		return nil // 已经关闭
	}
	close(n.done)

	n.mu.Lock()
	exited := n.exited
	n.mu.Unlock()
	if exited == nil {
		close(n.notifyCh)
		return nil
	}
	select {
	case <-exited:
		return nil
	case <-time.After(closeTimeout):
		return errors.New("the notification source is not responding, the subscription will be closed in the background")
	}
}

// IsHealthy 返回订阅是否正常
func (n *Notifier) IsHealthy() bool {
	return n.healthy.Load() && !n.closed.Load()
}
