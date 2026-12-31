package dbmq

import (
	"slices"
	"sync"
	"time"

	"github.com/donutnomad/dbmq/internal/types"
)

// fakeClock 由测试推进心跳与自动提交的定时器
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*fakeTicker
}

type fakeTicker struct {
	interval time.Duration
	next     time.Time
	tick     chan time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{} }

func withClock(c *fakeClock) ConsumerOption {
	return func(a *ConsumerActor) { a.newTicker = c.newTicker }
}

func (c *fakeClock) newTicker(d time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTicker{interval: d, next: c.now.Add(d), tick: make(chan time.Time, 1)}
	c.tickers = append(c.tickers, t)
	return t.tick, func() {}
}

// Advance 推进时间，其间到期多次的只触发一次，与 time.Ticker 相同
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.tickers {
		for ; !c.now.Before(t.next); t.next = t.next.Add(t.interval) {
			select {
			case t.tick <- t.next:
			default:
			}
		}
	}
}

// fakeNotifier 由测试发出通知，并记录订阅
type fakeNotifier struct {
	mu         sync.Mutex
	notifyCh   chan types.PartitionInfo
	subscribes [][]types.PartitionInfo
	closeOnce  sync.Once
}

func newFakeNotifier() *fakeNotifier {
	return &fakeNotifier{notifyCh: make(chan types.PartitionInfo, 100)}
}

func (n *fakeNotifier) Subscribe(partitions []types.PartitionInfo) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(partitions) > 0 {
		n.subscribes = append(n.subscribes, partitions)
	}
	return nil
}

func (n *fakeNotifier) Unsubscribe([]types.PartitionInfo) error { return nil }

func (n *fakeNotifier) NotifyCh() <-chan types.PartitionInfo { return n.notifyCh }

func (n *fakeNotifier) Close() error {
	n.closeOnce.Do(func() { close(n.notifyCh) })
	return nil
}

// Notify 队列已满时忽略
func (n *fakeNotifier) Notify(partition types.PartitionInfo) {
	select {
	case n.notifyCh <- partition:
	default:
	}
}

func (n *fakeNotifier) GetSubscribeCalls() [][]types.PartitionInfo {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.subscribes)
}
