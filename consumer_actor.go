package dbmq

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/samber/lo"
)

// firstSeq 消费序号从 1 开始
const firstSeq = int64(1)

// ConsumerActor 管理 Consumer 所有状态的 Actor
// 所有状态修改都在单一 goroutine 中执行，无需锁
type ConsumerActor struct {
	// 配置（不可变）
	config ConsumerConfig
	id     string

	// 命令通道
	cmdCh chan Command

	// 状态（只在 actor 内访问，无锁）
	stateMachine    *consumerStateMachine
	generationID    uint
	assignment      []types.PartitionInfo
	consumedSeqs    map[types.PartitionInfo]int64
	offsetsToCommit map[types.PartitionInfo]position
	ackDropped      bool                          // 手动提交模式下，是否有确认因分区移走、投递作废等被忽略，见 handlePrepareCommit
	revokedWarned   map[types.PartitionInfo]uint  // 上次提示忽略该分区的确认时的代际，见 acceptOffset
	committedSeqs   map[types.PartitionInfo]int64 // 已知写入数据库的位置；自动提交模式下，consumedSeqs 在写入之前就已前进
	writtenSeqs     map[types.PartitionInfo]int64 // 进度由本消费者写入到哪里，见 delivery.after
	unconfirmed     map[types.PartitionInfo]unconfirmed
	unconfirmedAt   time.Time                         // 最近一次在使用方的事务中提交的时间
	writers         map[types.PartitionInfo]*delivery // 各分区最近一次写入进度的投递，见 credit
	histories       map[types.PartitionInfo]*history  // 见 history
	startSeqs       map[types.PartitionInfo]int64     // 消费组登记各分区时的位置，登记随故障切换丢失时据此恢复
	serverID        string                            // 读取进度时所在的数据库实例，见 progressLost
	registered      bool                              // 是否已写入过心跳
	unassignedSince time.Time                         // 从何时起协调器一直没有处理本消费者，见 warnUnassigned
	rebalancedBeats int                               // 连续多少次心跳都发现重新均衡，见 warnUnstable
	notPolledSince  time.Time                         // 从何时起没有调用 Poll，见 warnNotPolled
	seenPolls       int64                             // 上次心跳时的 polls
	epoch           int64                             // 从 1 开始，有投递过的消息不能再提交时递增，见 outdated
	validEpoch      map[types.PartitionInfo]int64     // 从哪个 epoch 起投递的消息可以提交
	topics          []string

	// 依赖（接口）
	heartbeatRepo heartbeat.Repo
	progressRepo  consumerprogress.Repo
	messageRepo   message.Repo
	clock         Clock
	notifier      Notifier
	waiter        Waiter // 等待接口，封装通知或超时等待逻辑
	customWaiter  bool   // waiter 由 WithWaiter 注入

	// 各分区的投递情况（含未提交），是否仍有效见 uncommitted，仅由持有 pollPermit 的 goroutine 访问
	delivered map[types.PartitionInfo]deliveredState
	// 上次拉取到新消息以来，等待前用于重试的累计时间，访问约束同上。
	// 没有 Coordinator 在编号时重试总是扑空，累计达到 maxNotifiedFetchRetry 后改为每 unnumberedRecheck 检查一次
	retried time.Duration
	// 本次 Poll 的开始时间，以及此前所有 Poll 的总时长，见 pollClock，访问约束同上
	pollStart time.Time
	polled    time.Duration
	// 上次投递的时间，以及各分区上次拉取时是否还有没读完的消息，见 spaceOut，访问约束同上
	deliveredAt time.Time
	unread      map[types.PartitionInfo]bool
	// 上次提示业务事务一直没有结束的时间，访问约束同上
	openTxWarnedAt time.Time
	// 使用自定义 Waiter 时，因调用方 ctx 到期而提前结束的 Poll 已等待的时间，计入下一次 Poll，访问约束同上
	waited time.Duration
	// 此时间之前不再重置通知合并状态，见 resetMerge，访问约束同上
	resetAfter time.Time
	// 上次重置成功以来，等待重置的累计时间，访问约束同上
	resetWaited time.Duration
	// 此时间之前每 unnumberedRecheck 检查一次新消息，见 expectWatch，访问约束同上
	expectUntil time.Time

	// 生命周期
	stopCh          chan struct{}
	wg              sync.WaitGroup
	closed          chan struct{} // 关闭完成后关闭
	closing         atomic.Bool
	startMu         sync.Mutex
	started         bool
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc
	loopCtx         context.Context // 心跳与自动提交循环的生命周期：关闭时先等进行中的回调结束，期间仍须保持心跳
	loopCancel      context.CancelFunc
	pollPermit      chan struct{}
	polls           atomic.Int64                           // 已结束的 Poll 次数
	commitPermit    chan struct{}                          // 见 commit
	commitCount     atomic.Int64                           // 已开始的写入次数
	commitFailing   time.Duration                          // 上次写入成功以来，失败的写入累计耗时，仅由持有 commitPermit 的 goroutine 访问
	commitTimedOut  int64                                  // 数据库无响应时，最近失败的是第几次写入，访问约束同上
	lockedProgress  map[types.PartitionInfo]lockedProgress // 进度被其他事务锁住的分区，访问约束同上
	rebalanceMu     sync.Mutex
	rebalanceCh     chan struct{}
	progressCh      chan struct{} // 消费位置前进时关闭并重建，由 rebalanceMu 保护

	// 回调准入：deliveryMu 仅保护以下字段，不在 onMessage 执行期间持有，
	// 因此回调内同步调用 Close/Stop 不会自锁（见 waitDeliveriesIdle 的重入处理）。
	deliveryMu     sync.Mutex
	deliveryCount  int
	deliveryIdle   chan struct{} // 计数归零时关闭，供 shutdown 等待
	deliveringGIDs map[int64]int // 正在执行 onMessage 的 goroutine，用于识别重入 Close
}

// lockedProgress 记录进度被其他事务锁住的分区何时重试
type lockedProgress struct {
	since   time.Time
	retryAt time.Time
}

// deliveredState 记录分区最近一次投递的情况
type deliveredState struct {
	maxSeq int64 // 其中最大的 seq
	last   *delivery
	at     time.Time
	clock  time.Duration // 投递时的 pollClock，见 redeliverIn
	again  bool          // 是重新投递，见 spaceOut
	// 更早的一次投递，其中有消息之后没有再投递过，即 maxSeq 更大：一次拉取的总量有限，重新投递的可能比原来的少
	prev *deliveredState
}

// end 返回投递过的最大 seq
func (s deliveredState) end() int64 {
	for s.prev != nil {
		s = *s.prev
	}
	return s.maxSeq
}

// next 返回分区 p 的下一次投递
func (s deliveredState) next(snap PollSnapshotResult, p types.PartitionInfo) *delivery {
	base, last := snap.Offsets[p], s.last
	d := &delivery{id: rand.Int64N(math.MaxInt64) + 1, base: base, epoch: snap.Epoch, abandoned: new(atomic.Bool)}
	if last == nil || last.voidAt.Load() != 0 { // 后者已报过错，使用方已放弃那些消息
		return d
	}
	if max(snap.Written[p], last.base) < min(s.end(), base) {
		d.after = last.abandoned
	} else if base <= last.base { // 从同一位置重新投递，或进度已随故障切换变小：使用方仍可能攒着那些消息
		d.after = last.after
	}
	return d
}

// delivery 一次 Poll 返回的一个分区的消息。同一条消息可能投递多次，在使用方的事务中提交时，
// 数据库据此判断消息是否已由其他投递处理过，见 consumerprogress.Offset
type delivery struct {
	id    int64 // 随机生成，各实例之间也不重复
	base  int64 // 投递的起点，即当时的消费位置
	epoch int64 // 投递时的 ConsumerActor.epoch

	voidAt atomic.Int64 // 从哪个 epoch 起不能再提交，0 表示没有，见 reject。只在主循环中写入
	held   atomic.Bool  // 作废后仍等满 timeout 才重新投递，见 reject。只在主循环中写入
	done   int64        // 起点之后、到此为止的进度是由它写入的。只在主循环中写入，在其他 goroutine 中读取须持有 mu
	doneIn *history     // 得知 done 时的 ConsumerActor.history，访问约束同上

	// 使用方是否已因提交被拒绝而放弃其中的消息。只在主循环中写入，单元测试中手工构造的为 nil
	abandoned *atomic.Bool
	// 此前的一次投递的 abandoned，其中有消息尚未提交就已由其他消费者处理，没有时为 nil。使用方可能正攒着它们，
	// 与这次的一起处理而只提交最后一条，数据库从位置上看不出来，因此在放弃之前，这次的不能在事务中提交。
	// 不能引用整个投递：它又引用更早的，会越积越多
	after *atomic.Bool

	mu       sync.Mutex
	attempts []int64 // 在使用方的事务中提交过的位置，无论成败，见 floor

	// 以下只在主循环中访问
	txs       map[int64]*sql.Tx // 在使用方的事务中提交过的位置，及最近一次所在的事务，见 retry
	submitted int64             // 其中最大的，无论成败，见 mayCover
	outside   int64             // 在事务之外提交到的位置，自动提交模式下为确认到的位置
}

// written 是否已知进度曾由它写入到 seq 或其后。retry 表示此前在另一个事务中提交过 seq，见 retry：恰为 seq 时，写入的是那次提交，不算在内
func (d *delivery) written(seq int64, retry bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return (seq < d.done || seq == d.done && !retry) && !d.doneIn.over.Load()
}

// mayCover 进度是否可能已由它写入到 seq 之后：提交过其后的位置，无论是否得知结果
func (d *delivery) mayCover(seq int64) bool { return seq < max(d.submitted, d.outside) }

// rejectedTx 代替被拒绝的提交所在的事务，使之后同一位置的提交都视为重试，即使仍在那个事务中
var rejectedTx = new(sql.Tx)

// setTx 登记最近一次提交 seq 所在的事务
func (d *delivery) setTx(seq int64, tx *sql.Tx) {
	if d.txs == nil {
		d.txs = make(map[int64]*sql.Tx)
	}
	d.txs[seq] = tx
}

// retry 登记在事务 tx 中提交 seq，并返回此前是否在另一个事务中提交过同一位置。
//
// 使用方因 COMMIT 报错而重试同一批时，那次可能已生效，只是应答丢失，如连接恰好断开。此时进度恰为 seq，且由这次投递写入，
// 再次提交会使业务重复执行，因此须拒绝。只比较同一位置：进度已被同一次投递中较晚的一批推进时，无法得知那次是否生效，
// 拒绝的话，若其实已回滚，消息就永远不会再处理。在事务之外也提交过的同样无法得知
func (d *delivery) retry(seq int64, tx *sql.Tx) bool {
	if d == nil || tx == nil || seq <= d.outside {
		return false
	}
	last := d.txs[seq]
	d.setTx(seq, tx)
	return last != nil && last != tx
}

// attempt 登记在使用方的事务中提交过 seq
func (d *delivery) attempt(seq int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !slices.Contains(d.attempts, seq) { // 同一批可能反复重试
		d.attempts = append(d.attempts, seq)
	}
}

// floor 返回 first 之前最近一次在使用方的事务中提交过的位置，没有时为 0。
//
// 从 first 开始提交时，数据库中的进度须不小于它：否则那次提交失败，或其事务已回滚，写入会越过那些消息，使它们不再投递。
// 事务尚未结束的，提交会等待它的行锁，因此也能得知结果
func (d *delivery) floor(first int64) (floor int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, seq := range d.attempts {
		if seq < first {
			floor = max(floor, seq)
		}
	}
	return floor
}

// position 一个分区确认到的位置
type position struct {
	seq     int64
	from    *delivery   // 确认的是哪次投递的消息，手工构造的为 nil
	others  []*delivery // 一起确认的其他投递，不含手工构造的
	known   int64       // 已知写入数据库的位置，在写入前填入
	floor   int64       // 见 delivery.floor
	retry   bool        // 见 delivery.retry
	written bool        // 准备提交时已知进度曾由 from 写入到 seq 之后，见 delivery.written
	late    error       // 进度没有到 floor 时应返回的错误，见 ConsumerActor.late
}

// max 合并同一分区的两个位置
func (p position) max(other position) position {
	if other.seq > p.seq {
		p, other = other, p
	}
	p.others = slices.Clone(p.others)
	if other.written { // 只要求进度不小于它，已体现在 floor 中
		other.from = nil
	}
	for _, d := range other.deliveries() {
		if d != nil && d != p.from && !slices.Contains(p.others, d) {
			p.others = append(p.others, d)
		}
	}
	p.floor = max(p.floor, other.floor)
	p.late = cmp.Or(p.late, other.late)
	return p
}

// compact 去掉不必单独核对的投递：从未提交过的，只要求进度不超过它的起点，因此保留其中起点最小的即可。
// 否则很久才提交一次时，每次确认的耗时会随此前的投递次数增长
func (p position) compact() position {
	clean := func(d *delivery) bool {
		return d != nil && d.done == 0 && d.floor(math.MaxInt64) == 0 && !d.overtaken()
	}
	var lowest *delivery
	for _, d := range p.deliveries() {
		if clean(d) && (lowest == nil || d.base < lowest.base) {
			lowest = d
		}
	}
	p.others = slices.DeleteFunc(slices.Clone(p.others), func(d *delivery) bool { return d != lowest && clean(d) })
	return p
}

// overtaken 见 after
func (d *delivery) overtaken() bool { return d != nil && d.after != nil && !d.after.Load() }

func (p position) deliveries() []*delivery { return append([]*delivery{p.from}, p.others...) }

func (p position) offset() consumerprogress.Offset {
	ref := func(d *delivery) consumerprogress.Delivery {
		if d == nil {
			return consumerprogress.Delivery{Base: math.MaxInt64}
		}
		return consumerprogress.Delivery{ID: d.id, Base: d.base}
	}
	o := consumerprogress.Offset{
		Seq: p.seq, Known: p.known, Floor: p.floor, Retry: p.retry, Delivery: ref(p.from),
		Others: lo.Map(p.others, func(d *delivery, _ int) consumerprogress.Delivery { return ref(d) }),
	}
	if p.from != nil {
		o.Written = func() bool { return p.from.written(p.seq, p.retry) }
	}
	return o
}

func offsetsOf(positions map[types.PartitionInfo]position) map[types.PartitionInfo]consumerprogress.Offset {
	return lo.MapValues(positions, func(pos position, _ types.PartitionInfo) consumerprogress.Offset { return pos.offset() })
}

// unconfirmed 在使用方的事务中提交、尚不知该事务是否回滚的位置，见 commitInTx
type unconfirmed struct {
	seq  int64
	from []*delivery          // 提交过的投递，其标识会写入进度。一起提交的只记录最后一个。只保留最近的 maxUnconfirmed 次
	txs  []*interfaces.UserTx // 所在的事务，同样只保留最近的
}

// open 其中是否有事务尚未结束。此时进度行被它锁住，其他事务无法提交，因此不必重新投递；
// 在这个事务中重新投递并提交，则会因消息已处理过而被拒绝，使它总是回滚。
// known 为本次已查过的事务：在一个事务中逐条提交时，各分区都有它，而检查可能需要等待
func (u unconfirmed) open(known map[*sql.Tx]bool) bool {
	return slices.ContainsFunc(u.txs, func(t *interfaces.UserTx) bool {
		if _, ok := known[t.Tx]; !ok {
			known[t.Tx] = t.Open()
		}
		return known[t.Tx]
	})
}

// openTxWarnAfter 业务事务这么久没有结束时记录警告
const openTxWarnAfter = time.Minute

// appendRecent 追加后只保留最近的 maxUnconfirmed 个，不修改 s
func appendRecent[T any](s []T, v T) []T {
	return append(slices.Clone(s[max(0, len(s)-maxUnconfirmed+1):]), v)
}

const maxUnconfirmed = 16

// ConsumerActorOption 定义 ConsumerActor 的可选配置函数
type ConsumerActorOption func(*ConsumerActor)

// WithHeartbeatRepo 设置自定义的心跳仓储实现
func WithHeartbeatRepo(repo heartbeat.Repo) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.heartbeatRepo = repo
	}
}

// WithProgressRepo 设置自定义的消费进度仓储实现
func WithProgressRepo(repo consumerprogress.Repo) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.progressRepo = repo
	}
}

// WithMessageRepo 设置自定义的消息仓储实现
func WithMessageRepo(repo message.Repo) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.messageRepo = repo
	}
}

// WithClock 设置自定义的时钟实现
// 主要用于单元测试时注入 FakeClock 以控制时间
func WithClock(clock Clock) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.clock = clock
	}
}

// WithNotifier 设置自定义的通知器实现
// 主要用于单元测试时注入 FakeNotifier
func WithNotifier(notifier Notifier) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.notifier = notifier
	}
}

// WithWaiter 设置自定义的等待器实现
// 何时结束等待完全由它决定：Poll 不会因已有积压而跳过等待，除非同时启用了通知
func WithWaiter(waiter Waiter) ConsumerActorOption {
	return func(a *ConsumerActor) {
		a.waiter = waiter
	}
}

// NewConsumerActor 创建一个新的 ConsumerActor
// 可选参数 opts 用于自定义配置，如注入自定义的 Repo、Clock、Notifier 实现
func NewConsumerActor(config ConsumerConfig, opts ...ConsumerActorOption) *ConsumerActor {
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	loopCtx, loopCancel := context.WithCancel(context.Background())
	pollPermit := make(chan struct{}, 1)
	pollPermit <- struct{}{}
	commitPermit := make(chan struct{}, 1)
	commitPermit <- struct{}{}

	// 如果启用了自动提交但没有设置间隔，使用默认值5秒
	config.AutoCommitInterval = config.GetAutoCommitInterval()

	actor := &ConsumerActor{
		config:          config,
		id:              utils.GenerateConsumerID(config.ClientID),
		cmdCh:           make(chan Command, 100), // 带缓冲的命令通道
		stateMachine:    newConsumerStateMachine(),
		assignment:      nil,
		consumedSeqs:    make(map[types.PartitionInfo]int64),
		offsetsToCommit: make(map[types.PartitionInfo]position),
		epoch:           1,
		validEpoch:      make(map[types.PartitionInfo]int64),
		unread:          make(map[types.PartitionInfo]bool),
		revokedWarned:   make(map[types.PartitionInfo]uint),
		delivered:       make(map[types.PartitionInfo]deliveredState),
		committedSeqs:   make(map[types.PartitionInfo]int64),
		writtenSeqs:     make(map[types.PartitionInfo]int64),
		lockedProgress:  make(map[types.PartitionInfo]lockedProgress),
		unconfirmed:     make(map[types.PartitionInfo]unconfirmed),
		writers:         make(map[types.PartitionInfo]*delivery),
		histories:       make(map[types.PartitionInfo]*history),
		topics:          config.Topics,
		clock:           NewRealClock(),
		stopCh:          make(chan struct{}),
		closed:          make(chan struct{}),
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
		loopCtx:         loopCtx,
		loopCancel:      loopCancel,
		pollPermit:      pollPermit,
		commitPermit:    commitPermit,
		rebalanceCh:     make(chan struct{}),
		progressCh:      make(chan struct{}),
	}

	// 如果配置了数据库，创建默认 repo
	if config.DB != nil {
		config.DB = interfaces.Plain(config.DB)
		actor.heartbeatRepo = heartbeatrepo.New(config.DB)
		actor.progressRepo = consumerprogressrepo.New(config.DB)
		actor.messageRepo = messagerepo.New(config.DB)
	}

	// 如果配置了 Redis 且启用了通知，创建默认 notifier
	if config.NotificationEnabled && config.Redis != nil {
		actor.notifier = NewRedisNotifier(config.Redis)
	}

	// 应用可选配置
	for _, opt := range opts {
		opt(actor)
	}

	// 设置默认 waiter：如果有 notifier 则用 notifier，否则用 NoopWaiter
	actor.customWaiter = actor.waiter != nil
	if actor.waiter == nil {
		if actor.notifier != nil {
			actor.waiter = actor.notifier
		} else {
			actor.waiter = NoopWaiter{}
		}
	}

	// 验证消费策略
	switch config.ConsumeStrategy {
	case ConsumeFromEarliest, ConsumeFromLatest:
		// 有效的策略
	default:
		panic(fmt.Errorf("未知的消费策略: %v", config.ConsumeStrategy))
	}

	// 设置状态转换日志回调
	actor.stateMachine.SetOnTransition(func(from, to ConsumerState) {
		actor.logger().Debug("状态转换",
			"group-id", config.GroupID,
			"consumer-id", actor.id,
			"from", from.String(),
			"to", to.String(),
		)
	})

	return actor
}

// Start 启动 actor 主循环
// 启动后 actor 处于 Uninitialized 状态，需要调用 SubscribeTopics 开始消费
func (a *ConsumerActor) Start() {
	a.startMu.Lock()
	defer a.startMu.Unlock()
	if a.started || a.lifecycleCtx.Err() != nil {
		return
	}
	a.started = true
	a.wg.Add(1)
	go a.run()
}

// Stop 优雅停止 actor，语义与 Close 一致。
// 会等待已开始的 onMessage 回调和所有后台 goroutine 结束。
func (a *ConsumerActor) Stop() {
	a.shutdown()
}

// run 是 actor 的主循环
// 所有状态修改都在此 goroutine 中执行，保证线程安全
func (a *ConsumerActor) run() {
	defer a.wg.Done()

	for {
		select {
		case cmd := <-a.cmdCh:
			a.handleCommand(cmd)
		case <-a.stopCh:
			a.logger().Debug("Actor 主循环收到停止信号", "consumer-id", a.id)
			return
		}
	}
}

// sendResult 发送结果到 channel 并关闭
func sendResult[R any](ch chan<- R, result R) {
	defer close(ch)
	ch <- result
}

// handleCommand 分发命令到对应的处理方法
func (a *ConsumerActor) handleCommand(cmd Command) {
	switch c := cmd.(type) {
	case HeartbeatCmd:
		sendResult(c.Result(), a.handleHeartbeat(c.context()))
	case PollSnapshotCmd:
		sendResult(c.Result(), a.handlePollSnapshot(c.Committed, c.Epoch))
	case RebalanceCmd:
		sendResult(c.Result(), a.handleRebalance(c.context(), c.NewGeneration, c.NewPartitions))
	case CloseCmd:
		sendResult(c.Result(), a.handleClose())
	case GetStateCmd:
		sendResult(c.Result(), a.handleGetState())
	case SubscribeCmd:
		sendResult(c.Result(), a.handleSubscribe(c.Topics))
	case PrepareCommitCmd:
		sendResult(c.Result(), a.handlePrepareCommit(c))
	case CommittedCmd:
		sendResult(c.Result(), a.handleCommitted(c.PendingCommit))
	case CommitFailedCmd:
		sendResult(c.Result(), a.handleCommitFailed(c.context(), c))
	case UpdateOffsetsCmd:
		sendResult(c.Result(), a.handleUpdateOffsets(c.Offsets, c.Acknowledged))
	default:
		a.logger().Warn("收到未知命令类型", "type", fmt.Sprintf("%T", cmd))
	}
}

// heartbeatLoop 心跳循环，定期发送 HeartbeatCmd 到 actor
func (a *ConsumerActor) heartbeatLoop() {
	defer a.wg.Done()

	ticker := a.clock.NewTicker(a.config.GetHeartbeatInterval())
	defer ticker.Stop()

	for {
		// 发送心跳命令
		cmd := NewHeartbeatCmd(a.loopCtx)
		result, err := sendCmd(a, cmd, cmd.ResultChan())
		if err != nil {
			if a.loopCtx.Err() != nil {
				return
			}
			a.logger().Warn("心跳命令失败", "error", err, "consumer-id", a.id)
		} else if result != nil {
			a.logger().Warn("心跳处理失败", "error", result, "consumer-id", a.id)
		}

		select {
		case <-a.loopCtx.Done():
			return
		default:
		}

		// 等待下一次心跳
		select {
		case <-ticker.C():
		case <-a.loopCtx.Done():
			return
		}
	}
}

// autoCommitLoop 自动提交循环，定期提交偏移量
func (a *ConsumerActor) autoCommitLoop() {
	defer a.wg.Done()

	ticker := a.clock.NewTicker(a.config.AutoCommitInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C():
			if err := a.commitAcknowledged(a.loopCtx); err != nil && a.loopCtx.Err() == nil {
				a.logger().Error("自动提交失败", "error", err, "consumer-id", a.id)
			}
		case <-a.loopCtx.Done():
			// 停止时不需要在这里提交，handleClose 已经负责最终提交
			a.logger().Debug("自动提交循环收到停止信号", "consumer-id", a.id)
			return
		}
	}
}

// ========== 命令处理方法 ==========

// handleHeartbeat 处理心跳命令
func (a *ConsumerActor) handleHeartbeat(ctx context.Context) error {
	// 如果消费者正在停止，不发送心跳
	if a.stateMachine.IsAny(StateStopping, StateStopped) || ctx.Err() != nil {
		return nil
	}

	heartbeatCtx, cancel := context.WithTimeout(ctx, a.config.GetHeartbeatOperationTimeout())
	defer cancel()

	// 注册/更新心跳。关闭时不立即取消：语句可能已发出而尚未执行，若晚于随后的 MarkOffline 执行，
	// 会把本实例改回在线，其分区要等到心跳超时才移交
	upsertCtx, cancelUpsert := context.WithTimeout(context.WithoutCancel(ctx), a.config.GetHeartbeatOperationTimeout())
	defer cancelUpsert()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(time.Second, cancelUpsert) })()
	upsert := a.heartbeatRepo.Upsert
	if !a.registered {
		upsert = a.heartbeatRepo.Register
	}
	if err := upsert(upsertCtx, a.config.GroupID, a.id, a.topics); err != nil {
		return fmt.Errorf("upsert heartbeat: %w", err)
	}
	a.registered = true // 只能重置一次：成员多于分区时，协调器分配的就是空的

	// 从数据库获取我们自己的状态
	hb, err := a.heartbeatRepo.Get(heartbeatCtx, a.config.GroupID, a.id)
	if err != nil {
		return fmt.Errorf("get heartbeat: %w", err)
	}
	if hb == nil {
		a.logger().Warn("心跳写入后读取失败", "consumer-id", a.id)
		return nil
	}

	// 以相同的 ClientID 重启时沿用原来的分配，但订阅可能已减少：在协调器重新分配之前，不得收到不再订阅的 Topic 的消息
	hb.AssignedPartitions = lo.Filter(hb.AssignedPartitions, func(p types.PartitionInfo, _ int) bool {
		return slices.ContainsFunc(a.topics, func(t string) bool { return strings.EqualFold(t, p.Topic) })
	})

	// 检查 generation 变化
	currentGen := a.generationID
	dbGen := hb.GenerationID
	a.warnUnassigned(dbGen)
	a.warnNotPolled()
	a.warnUnstable(dbGen != currentGen)

	if dbGen == currentGen {
		same := utils.SameElements(hb.AssignedPartitions, a.assignment)
		if same && (dbGen == 0 || !a.stateMachine.Is(StateJoining)) { // 代际不为 0 却在 Joining：上次重新均衡失败，须重试
			// 提交时也会核对实例，但没有消息可投递时就不会有提交：丢失的可能正是最后一批消息的处理结果；
			// 若旧主库的时钟较快，新消息的 seq 也可能小于内存中的位置，因而一直取不到
			if len(a.assignment) == 0 || hb.ServerID == a.serverID {
				return nil
			}
		}
		if !same {
			// 同代际但 assignment 与数据库不一致（手动修数据或未知异常），触发自愈
			a.logger().Warn("generation 相同但 assignment 与数据库不一致，触发自愈重平衡",
				"consumer-id", a.id, "generation", dbGen,
				"db-partitions", len(hb.AssignedPartitions), "local-partitions", len(a.assignment))
		}
		return a.doRebalance(ctx, dbGen, hb.AssignedPartitions)
	}
	if dbGen < currentGen {
		// 心跳行可能被删除后以 gen=0 重建，或组被删除重建。仍采纳数据库状态
		// （安全：宁可暂停消费），协调器的 generation 落后检测会很快推进行 generation
		a.logger().Warn("检测到 generation 回退，采纳数据库状态",
			"consumer-id", a.id, "current-generation", currentGen, "db-generation", dbGen)
	}

	// Debug 日志
	a.logger().Debug("检测到 generation 变化，触发重新均衡",
		"consumer-id", a.id,
		"current-generation", currentGen,
		"new-generation", dbGen,
		"current-state", a.stateMachine.Get().String(),
	)

	// 执行重平衡
	return a.doRebalance(ctx, hb.GenerationID, hb.AssignedPartitions)
}

// unassignedWarnAfter 协调器这么久没有处理本消费者时记录警告，正常情况下只需几个 RebalanceInterval
const unassignedWarnAfter = time.Minute

// warnUnassigned 协调器一直没有处理本消费者时提示原因，否则 Poll 只是不断返回 ErrRebalanceInProgress，难以察觉忘了运行 Coordinator
func (a *ConsumerActor) warnUnassigned(dbGen uint) {
	now := a.clock.Now()
	switch {
	case dbGen != 0:
		a.unassignedSince = time.Time{}
	case a.unassignedSince.IsZero():
		a.unassignedSince = now
	case now.Sub(a.unassignedSince) >= unassignedWarnAfter:
		a.logger().Warn("加入消费组后一直没有分配分区，无法消费：请确认有 Coordinator 正在运行，并连接同一个数据库",
			"consumer-id", a.id, "group-id", a.config.GroupID)
		a.unassignedSince = now
	}
}

// notPolledWarnAfter 分到分区后这么久没有调用 Poll 时记录警告
const notPolledWarnAfter = 5 * time.Minute

// warnNotPolled 持有分区却不再调用 Poll 时提示原因，如 Poll 循环出错退出后没有调用 Close：心跳照常进行，分区不会移交，消费停住却没有任何错误。
// onMessage 没有返回的见 deliver
func (a *ConsumerActor) warnNotPolled() {
	a.deliveryMu.Lock()
	delivering := a.deliveryCount > 0
	a.deliveryMu.Unlock()
	now, polls := a.clock.Now(), a.polls.Load()
	if polls != a.seenPolls || len(a.pollPermit) == 0 || delivering || len(a.assignment) == 0 || !a.stateMachine.Is(StateReady) {
		a.seenPolls, a.notPolledSince = polls, now
		return
	}
	if now.Sub(a.notPolledSince) >= notPolledWarnAfter {
		a.logger().Warn("长时间没有调用 Poll，持有的分区不会移交，其中的消息一直积压。不再消费时须调用 Close",
			"consumer-id", a.id, "group-id", a.config.GroupID, "partitions", len(a.assignment), "elapsed", notPolledWarnAfter)
		a.notPolledSince = now
	}
}

// unstableWarnAfter 连续这么多次心跳都发现重新均衡时记录警告。正常发布时，两次重新均衡之间至少隔着几次心跳
const unstableWarnAfter = 5

// warnUnstable 每次心跳都发现重新均衡时提示原因：来不及消费，表现为有成员在线却一直收不到消息，协调器只当作成员正常进出
func (a *ConsumerActor) warnUnstable(rebalanced bool) {
	if !rebalanced {
		a.rebalancedBeats = 0
		return
	}
	if a.rebalancedBeats++; a.rebalancedBeats%unstableWarnAfter == 0 {
		a.logger().Warn("每次心跳都发现消费组已重新均衡，可能一直无法消费：请确认 HeartbeatInterval 明显小于协调器的 HeartbeatTimeout，且没有成员在反复重启",
			"consumer-id", a.id, "group-id", a.config.GroupID, "heartbeat-interval", a.config.GetHeartbeatInterval(), "times", a.rebalancedBeats)
	}
}

// progressLost 数据库是否可能丢失了最近的事务：所在的实例已变化，或进度小于已知写入过的位置。progress 与 serverID 为刚读取的进度。
//
// 异步复制的故障切换会丢失最近的事务，其中可能有使用方的处理结果，而消息已经复制。因此内存中的位置不再可信，
// 全部退回数据库中的进度，重新投递其后的消息，包括已确认而未写入进度的，否则它们永远没有处理结果
func (a *ConsumerActor) progressLost(progress []*consumerprogress.Progress, serverID string) bool {
	if a.serverID != "" && serverID != "" && serverID != a.serverID {
		return true
	}
	return lo.SomeBy(progress, func(c *consumerprogress.Progress) bool {
		known, ok := a.committedSeqs[c.PartitionInfo()]
		return ok && c.LastConsumedSeq < known
	})
}

// handleCommitFailed 处理没有写入的提交：作废被拒绝的投递，并在需要时重新读取进度或分配
func (a *ConsumerActor) handleCommitFailed(ctx context.Context, c CommitFailedCmd) error {
	a.reject(a.exceptRepeated(c.Rejected, c.Repeated), c.Undone)
	if c.GenerationID != a.generationID || !a.stateMachine.Is(StateReady) {
		return nil
	}
	if c.Stale { // 立即得知新的分配，否则会从原来的位置重新投递已移走的分区
		err := a.handleHeartbeat(ctx)
		if c.GenerationID == a.generationID { // 没能得知，如心跳写入失败：立即重新投递只会反复被拒绝
			a.hold(c.Rejected)
		}
		return err
	}
	reloaded := lo.SomeBy(lo.Keys(c.Offsets), func(p types.PartitionInfo) bool { return c.Epoch < a.validEpoch[p] })
	if !c.Lost || reloaded {
		return nil
	}
	err := a.doRebalance(ctx, a.generationID, a.assignment)
	if err != nil { // 由之后的心跳重试
		a.logger().Warn("重新读取消费进度失败", "error", err, "consumer-id", a.id)
	}
	return err
}

// commitFailed 使主循环处理 handleCommitFailed。不等待处理：之后的命令都排在它后面
func (a *ConsumerActor) commitFailed(cmd CommitFailedCmd) {
	select {
	case a.cmdCh <- cmd:
	case <-a.stopCh:
	}
}

// reject 在使用方的事务中提交被拒绝后，使涉及的投递作废，其中尚未处理的消息立即重新投递。
// 作废的不能再提交：处理在另一个 goroutine 中进行时，紧接着的下一批会越过随事务回滚的这一批。
// 同分区此前或之后的其他投递不受影响，它们可能正在处理。
//
// held 表示仍等满 timeout 才重新投递：处理持续失败时，立即重新投递会使使用方不停地重试
func (a *ConsumerActor) reject(offsets acked, held bool) {
	if len(offsets) == 0 {
		return
	}
	a.epoch++
	for k, seq := range offsets {
		if k.delivery != nil {
			k.setTx(seq, rejectedTx)
		}
		if k.delivery != nil && k.voidAt.Load() == 0 {
			k.held.Store(held)
			k.voidAt.Store(a.epoch)
			if k.abandoned != nil {
				k.abandoned.Store(true)
			}
		}
	}
	a.signalProgress()
}

// exceptRepeated 返回 offsets 中应作废的。repeated 是重试已生效的一批时，各分区已提交到的位置（见 delivery.retry）：
// 其中的消息都已处理过，不需要重新投递，因此不作废，否则同一次投递的其余消息，正由其他 goroutine 处理的也会被拒绝
func (a *ConsumerActor) exceptRepeated(offsets acked, repeated map[types.PartitionInfo]int64) acked {
	return lo.PickBy(offsets, func(k ackedKey, seq int64) bool {
		if seq > repeated[k.PartitionInfo] {
			return true
		}
		if k.delivery != nil {
			k.setTx(seq, rejectedTx)
		}
		return false
	})
}

func (a *ConsumerActor) hold(offsets acked) {
	for k := range offsets {
		if k.delivery != nil {
			k.held.Store(true)
		}
	}
}

// invalidate 使这些分区此前投递的消息不能再提交。保留 a.unconfirmed：其中的事务可能尚未结束，之后才写入进度（见 credit）
func (a *ConsumerActor) invalidate(partitions []types.PartitionInfo) {
	if len(partitions) == 0 {
		return
	}
	a.epoch++
	for _, p := range partitions {
		a.validEpoch[p] = a.epoch
	}
}

// outdated 该次投递的消息是否不能再提交：进度可能已丢失，或其中有提交已被拒绝，提交会越过需要重新投递的消息；或分区曾移走
func (a *ConsumerActor) outdated(p types.PartitionInfo, d *delivery) bool {
	return d != nil && (d.voidAt.Load() != 0 || d.epoch < a.validEpoch[p])
}

// late 返回要在使用方的事务中提交的位置中，投递已作废或分区已移走的，及不能提交时的错误。
//
// 同一次投递的消息由多个 goroutine 并行处理时，较晚的可能已先提交：进度已由这次投递越过较早的消息，它们不会再投递，
// 因此必须接受，否则业务随事务回滚，消息就永久丢失。只要提交过较晚的，就由数据库判断。有位置不属于这种情况时返回 err
func (a *ConsumerActor) late(requested acked) (late map[ackedKey]error, err error) {
	late = make(map[ackedKey]error)
	for k, seq := range requested {
		reason := errPartitionRevoked
		if slices.Contains(a.assignment, k.PartitionInfo) {
			if !a.outdated(k.PartitionInfo, k.delivery) {
				continue
			}
			reason = errOutdated
		}
		late[k] = reason
		if k.delivery == nil || !k.written(seq, false) && !k.mayCover(seq) {
			if err == nil || reason == errPartitionRevoked {
				err = reason
			}
		}
	}
	return late, err
}

// credit 记录读到的进度是由哪次投递写入的，见 delivery.done
func (a *ConsumerActor) credit(c *consumerprogress.Progress) {
	p := c.PartitionInfo()
	u := a.unconfirmed[p]
	for _, d := range append(slices.Clone(u.from), a.writers[p]) { // 此前得知的可能已作废，见 history
		if d != nil && d.id == c.LastDelivery {
			a.wrote(p, d, c.LastConsumedSeq)
		}
	}
	if c.LastDelivery == 0 && c.LastConsumedSeq == u.seq { // 重新构造的消息没有标识
		a.wrote(p, nil, c.LastConsumedSeq)
	}
}

// history 标识分区的进度只增不减的一段时期。数据库实例变化或进度变小之后，此前写入的可能已丢失，不能再据此接受提交
type history struct{ over atomic.Bool }

// endHistory 在发现数据库实例变化或进度变小时调用
func (a *ConsumerActor) endHistory(p types.PartitionInfo) {
	if h := a.histories[p]; h != nil {
		h.over.Store(true)
		delete(a.histories, p)
	}
}

// wrote 登记本消费者已将进度写入到 seq，d 为其中的投递，可为 nil
func (a *ConsumerActor) wrote(p types.PartitionInfo, d *delivery, seq int64) {
	a.writtenSeqs[p] = max(a.writtenSeqs[p], seq)
	if d == nil {
		return
	}
	h := a.histories[p]
	if h == nil {
		h = new(history)
		a.histories[p] = h
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.doneIn != h {
		d.done, d.doneIn = 0, h
	}
	d.done = max(d.done, seq)
	a.writers[p] = d
}

// valid 返回可以提交的位置，其余的略去
func (a *ConsumerActor) valid(offsets acked) map[types.PartitionInfo]position {
	positions, omitted := make(map[types.PartitionInfo]position, len(offsets)), false
	for k, seq := range offsets {
		if a.outdated(k.PartitionInfo, k.delivery) {
			omitted = true
		} else {
			positions[k.PartitionInfo] = positions[k.PartitionInfo].max(position{seq: seq, from: k.delivery})
		}
	}
	if omitted {
		a.logger().Warn("忽略已作废的消息确认，它们将重新投递", "consumer-id", a.id)
	}
	return positions
}

// handlePollSnapshot 返回 Poll 流程所需的状态快照（纯读，快速返回）
// Assignment 与 Offsets 在同一条命令内克隆，保证两者一致
func (a *ConsumerActor) handlePollSnapshot(committed []*consumerprogress.Progress, epoch int64) PollSnapshotResult {
	for _, c := range committed {
		p := c.PartitionInfo()
		if epoch < a.validEpoch[p] || !slices.Contains(a.assignment, p) {
			continue
		}
		a.credit(c)
		a.consumedSeqs[p] = max(c.LastConsumedSeq, a.consumedSeqs[p])
		a.committedSeqs[p] = max(c.LastConsumedSeq, a.committedSeqs[p])
	}
	maps.DeleteFunc(a.unconfirmed, func(p types.PartitionInfo, u unconfirmed) bool { return u.seq <= a.consumedSeqs[p] })
	return PollSnapshotResult{
		State:        a.stateMachine.Get(),
		GenerationID: a.generationID,
		Assignment:   slices.Clone(a.assignment),
		Offsets:      maps.Clone(a.consumedSeqs),

		Unconfirmed:   maps.Clone(a.unconfirmed),
		UnconfirmedAt: a.unconfirmedAt,

		Written:    maps.Clone(a.writtenSeqs),
		Epoch:      a.epoch,
		ValidEpoch: lo.PickByKeys(a.validEpoch, a.assignment),
		ServerID:   a.serverID,
	}
}

// checkPollable 校验快照状态是否允许 Poll
func checkPollable(state ConsumerState, groupID string) error {
	switch state {
	case StateReady:
		return nil
	case StateStopping, StateStopped:
		return context.Canceled
	default: // Uninitialized/Joining/Rebalancing
		return &ErrRebalanceInProgress{GroupID: groupID, unsubscribed: state == StateUninitialized}
	}
}

// pollSnapshot 获取 actor 状态快照，并确认在使用方的事务中提交的进度：事务已提交的推进消费位置；
// 已回滚的不变，消息会重新投递。事务尚未结束时同样读不到，留待下次确认。
//
// 距上次投递已有 redeliverAfter 的分区可以重新投递未提交的消息，之前必须先读取它们的进度：消息可能已由其他投递处理，
// 如重新均衡时原持有者较晚提交。不能指望由提交来发现：使用方的业务表有唯一键时，处理它们会先于提交报错，
// 于是一直重新投递，该分区不再前进
func (a *ConsumerActor) pollSnapshot(ctx context.Context, redeliverAfter time.Duration) (PollSnapshotResult, error) {
	cmd := NewPollSnapshotCmd(ctx, nil, 0)
	snap, err := sendCmd(a, cmd, cmd.ResultChan())
	if err != nil {
		return snap, err
	}
	redeliver, inTx := make(map[types.PartitionInfo]bool), make(map[types.PartitionInfo]bool)
	openTxs := make(map[*sql.Tx]bool)
	for _, p := range snap.Assignment {
		if d, ok := a.uncommitted(snap, p); !ok {
			continue
		} else if snap.Unconfirmed[p].open(openTxs) {
			inTx[p] = true
			if now := time.Now(); now.Sub(d.at) > openTxWarnAfter && now.Sub(a.openTxWarnedAt) > openTxWarnAfter {
				a.openTxWarnedAt = now
				a.logger().Warn("提交过消费进度的业务事务一直没有结束，在此之前不再投递该分区的消息：请确认每个事务都会提交或回滚",
					"consumer-id", a.id, "topic", p.Topic, "partition", p.Partition, "since", d.at)
			}
		} else if time.Since(d.at) >= redeliverAfter {
			redeliver[p] = true
		}
	}
	snap.Redeliver, snap.InTx = redeliver, inTx
	partitions := lo.Filter(snap.Assignment, func(p types.PartitionInfo, _ int) bool { return redeliver[p] || lo.HasKey(snap.Unconfirmed, p) })
	if len(partitions) == 0 {
		return snap, nil
	}
	// 在调用者 goroutine 中读取：连接池被业务事务占满时，若主循环等待空闲连接，这些事务又在等主循环处理提交，会互相等待。
	// 不能使用调用方 ctx 中的事务，否则会读到其中尚未提交的进度
	readCtx, cancel := context.WithTimeout(a.lifecycleCtx, a.config.GetPollFetchTimeout())
	defer cancel()
	defer context.AfterFunc(ctx, cancel)()
	progress, serverID, err := a.progressRepo.GetCommittedOffsets(readCtx, a.config.GroupID, partitions)
	if err != nil {
		if closed := cmp.Or(ctx.Err(), a.lifecycleCtx.Err()); closed != nil {
			return snap, closed
		}
		return snap, &ErrFailedFetchMessage{err}
	}
	if serverID != snap.ServerID {
		a.serverChanged(snap)
		cmd = NewPollSnapshotCmd(ctx, nil, 0)
		snap, err = sendCmd(a, cmd, cmd.ResultChan())
		snap.Redeliver, snap.InTx = map[types.PartitionInfo]bool{}, inTx
		return snap, err
	}
	cmd = NewPollSnapshotCmd(ctx, progress, snap.Epoch)
	snap, err = sendCmd(a, cmd, cmd.ResultChan())
	snap.Redeliver, snap.InTx = redeliver, inTx
	return snap, err
}

// serverChanged 拉取之前或拉取时发现数据库实例不是 snap 中的：由主循环重新读取全部进度，此后的快照才可用于投递。
// 不能先按原来的位置投递：新消息会先于丢失了处理结果的消息处理；其中也可能有已处理过的，
// 使用方若把它们与之后的一起处理而只提交最后一条，就无从发现
func (a *ConsumerActor) serverChanged(snap PollSnapshotResult) {
	lost := NewCommitFailedCmd(a.loopCtx, PendingCommit{GenerationID: snap.GenerationID, Epoch: snap.Epoch}, nil)
	lost.Lost, lost.Offsets = true, lo.SliceToMap(snap.Assignment, func(p types.PartitionInfo) (types.PartitionInfo, position) { return p, position{} })
	a.commitFailed(lost)
}

// currentRebalanceCh 返回当前代际的 rebalance 广播 channel。
func (a *ConsumerActor) currentRebalanceCh() <-chan struct{} {
	a.rebalanceMu.Lock()
	defer a.rebalanceMu.Unlock()
	return a.rebalanceCh
}

// lifecycleDone 返回 actor 生命周期结束信号。
func (a *ConsumerActor) lifecycleDone() <-chan struct{} {
	return a.lifecycleCtx.Done()
}

// deliver 串起回调准入与 shutdown：shutdown 返回后不会有新回调开始。
// 回调执行期间不持有任何锁，因此 onMessage 内同步调用 Close/Stop 是安全的
// （此时 shutdown 检测到重入，跳过等待自身回调，不会死锁）。
func (a *ConsumerActor) deliver(messages []ConsumerMessage, onMessage func([]ConsumerMessage)) bool {
	a.deliveryMu.Lock()
	if a.lifecycleCtx.Err() != nil {
		a.deliveryMu.Unlock()
		return false
	}
	a.deliveryCount++
	// 标记本 goroutine 正在回调中，供 shutdown 识别重入调用。
	gid := goroutineID()
	if a.deliveringGIDs == nil {
		a.deliveringGIDs = make(map[int64]int)
	}
	a.deliveringGIDs[gid]++
	a.deliveryMu.Unlock()

	defer func() {
		a.deliveryMu.Lock()
		a.deliveryCount--
		if a.deliveringGIDs[gid] <= 1 {
			delete(a.deliveringGIDs, gid)
		} else {
			a.deliveringGIDs[gid]--
		}
		if a.deliveryCount == 0 && a.deliveryIdle != nil {
			close(a.deliveryIdle)
			a.deliveryIdle = nil
		}
		a.deliveryMu.Unlock()
	}()

	// 期间心跳照常进行，分区不会移交，消费停住却没有任何错误
	slow := time.AfterFunc(slowCallbackAfter, func() {
		a.logger().Warn("onMessage 长时间没有返回，在此之前不会收到新消息，分区也不会移交。若在等待数据库，检查 DSN 是否设置了 readTimeout",
			"group-id", a.config.GroupID, "consumer-id", a.id, "topic", messages[0].Topic, "partition", messages[0].Partition, "count", len(messages), "elapsed", slowCallbackAfter)
	})
	defer slow.Stop()
	onMessage(messages)
	return true
}

const slowCallbackAfter = 5 * time.Minute // onMessage 执行多久仍未返回时记录警告

// inDelivery 当前 goroutine 是否正在执行 onMessage
func (a *ConsumerActor) inDelivery() bool {
	a.deliveryMu.Lock()
	defer a.deliveryMu.Unlock()
	return a.deliveringGIDs[goroutineID()] > 0
}

// waitDeliveriesIdle 等待所有进行中的 onMessage 回调结束。
// 若调用方自身就在回调中（重入 Close/Stop），则不等待自己，避免自锁。
func (a *ConsumerActor) waitDeliveriesIdle() {
	if a.inDelivery() {
		return
	}
	a.deliveryMu.Lock()
	if a.deliveryCount == 0 {
		a.deliveryMu.Unlock()
		return
	}
	if a.deliveryIdle == nil {
		a.deliveryIdle = make(chan struct{})
	}
	idle := a.deliveryIdle
	a.deliveryMu.Unlock()

	<-idle
}

func (a *ConsumerActor) shutdown() {
	// 由抢到 closing 的 goroutine 执行关闭。不要改用 sync.Once：它与 closing 可能被回调与另一个 goroutine 分别抢到，从而互相等待
	if !a.closing.CompareAndSwap(false, true) {
		if !a.inDelivery() { // 在回调中时，正在关闭的 goroutine 可能在等待本回调结束，不能反过来等它
			<-a.closed
		}
		return
	}
	defer close(a.closed)
	// 禁止新的 Poll 和回调，并等待已开始的回调完成。
	// lifecycleCancel 必须早于取 startMu：Start 在 startMu 内检查 lifecycleCtx，
	// 二者共同保证下方 started==false 分支不会与 run goroutine 并发写状态机。
	a.lifecycleCancel()
	// 期间心跳与自动提交照常进行，否则回调超过协调器的 HeartbeatTimeout 时，分区会被移交，剩余的消息由两个消费者同时处理
	a.waitDeliveriesIdle()
	a.loopCancel()

	a.startMu.Lock()
	started := a.started
	a.startMu.Unlock()
	if started {
		// 等待进行中的提交，不再归还：下线后分区随即移交，新的持有者须能读到已提交的进度
		<-a.commitPermit
		cmd := NewCloseCmd()
		_, _ = sendCmd(a, cmd, cmd.ResultChan())
	} else if a.stateMachine.Transition(StateStopping) == nil {
		a.stateMachine.MustTransition(StateStopped)
	}

	close(a.stopCh)
	a.wg.Wait()

	if a.notifier != nil {
		if err := a.notifier.Close(); err != nil {
			a.logger().Warn("关闭通知器失败", "error", err, "consumer-id", a.id)
		}
	}
}

// detachedContext 保留取消与期限，不保留其中的值（如使用方的事务）
type detachedContext struct{ context.Context }

func (detachedContext) Value(any) any { return nil }

// contextWithLifecycle 将调用方 context 与 actor 生命周期绑定。
func (a *ConsumerActor) contextWithLifecycle(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}

	pollCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(a.lifecycleCtx, cancel)
	if a.lifecycleCtx.Err() != nil {
		cancel()
	}
	return pollCtx, func() {
		stop()
		cancel()
	}
}

func (a *ConsumerActor) acquirePoll(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-a.pollPermit:
		return nil
	}
}

func (a *ConsumerActor) releasePoll() {
	a.polls.Add(1)
	a.pollPermit <- struct{}{}
}

// signalRebalance 唤醒当前所有等待中的 Poll，并为下一代创建新 channel。
func (a *ConsumerActor) signalRebalance() {
	a.rebalanceMu.Lock()
	close(a.rebalanceCh)
	a.rebalanceCh = make(chan struct{})
	a.rebalanceMu.Unlock()
}

// signalProgress 唤醒等待中的 Poll：未提交的消息提交后，其后的新消息可以立即投递
func (a *ConsumerActor) signalProgress() {
	a.rebalanceMu.Lock()
	close(a.progressCh)
	a.progressCh = make(chan struct{})
	a.rebalanceMu.Unlock()
}

func (a *ConsumerActor) currentProgressCh() <-chan struct{} {
	a.rebalanceMu.Lock()
	defer a.rebalanceMu.Unlock()
	return a.progressCh
}

// uncommitted 返回消费位置之后的第一条消息最近是在哪次投递的；没有投递过，或那次投递已不能提交时 ok 为 false。
//
// 须按分区判断，不能在重新均衡后全部作废：保留的分区可能有消息正在另一个 goroutine 中处理，立即重投会使它们处理两次。
// 不能只看最近一次投递：重新投递的较少时，提交它们之后，其余的早已等满 timeout，若重新计时，每等满一次 timeout 才前进一小批
func (a *ConsumerActor) uncommitted(snap PollSnapshotResult, p types.PartitionInfo) (d deliveredState, ok bool) {
	if d, ok = a.delivered[p]; !ok {
		return deliveredState{}, false
	}
	for d.maxSeq <= snap.Offsets[p] {
		if d.prev == nil {
			return deliveredState{}, false
		}
		d = *d.prev
	}
	return d, pending(snap, p, d.last)
}

// pending 投递 d 是否仍可以提交，或须等满 timeout 才重新投递
func pending(snap PollSnapshotResult, p types.PartitionInfo, d *delivery) bool {
	if d.epoch < snap.ValidEpoch[p] {
		return false
	}
	voidAt := d.voidAt.Load()
	return voidAt == 0 || voidAt > snap.Epoch || d.held.Load() // 快照之后才作废的，留待下次快照，以便先读取进度
}

// awaitingTx 是否有分区只等使用方的事务结束：事务尚未结束，或已投递的消息全部在事务中提交
func (a *ConsumerActor) awaitingTx(snap PollSnapshotResult) bool {
	return len(snap.InTx) > 0 || lo.SomeBy(snap.Assignment, func(p types.PartitionInfo) bool {
		d, ok := a.uncommitted(snap, p)
		return ok && snap.Unconfirmed[p].seq >= d.maxSeq
	})
}

// redeliverIn 返回再等多久就应重投未提交的消息；没有未提交的消息时 ok 为 false。
//
// 只累计在 Poll 中的时间，不含使用方处理消息的耗时：处理一批的时间超过 timeout、又在另一个 goroutine 中提交时，
// 否则下一次 Poll 会赶在提交之前立即重投整批
func (a *ConsumerActor) redeliverIn(snap PollSnapshotResult, timeout time.Duration) (left time.Duration, ok bool) {
	for _, p := range snap.Assignment {
		if d, uncommitted := a.uncommitted(snap, p); uncommitted && !snap.InTx[p] {
			l := timeout - (a.pollClock() - d.clock)
			if !snap.Redeliver[p] { // 刚好在快照之后等满的，由下次快照先读取进度
				l = max(l, 10*time.Millisecond)
			}
			if !ok || l < left {
				left, ok = l, true
			}
		}
	}
	return left, ok
}

// pollClock 返回至今在 Poll 中度过的总时长，只能在 Poll 中调用
func (a *ConsumerActor) pollClock() time.Duration {
	return a.polled + time.Since(a.pollStart)
}

// recordDelivery 记录即将返回给使用方的消息
func (a *ConsumerActor) recordDelivery(snap PollSnapshotResult, messages []ConsumerMessage) {
	now, clock := time.Now(), a.pollClock()
	if len(messages) > 0 {
		a.deliveredAt = now
	}
	last := make(map[types.PartitionInfo]ConsumerMessage)
	for _, m := range messages {
		if p := m.PartitionInfo(); m.Seq > last[p].Seq {
			last[p] = m
		}
	}
	for p, m := range last {
		s := deliveredState{maxSeq: m.Seq, last: m.delivery, at: now, clock: clock}
		_, s.again = a.uncommitted(snap, p)
		if d, ok := a.delivered[p]; ok {
			s.prev = &d
		}
		for s.prev != nil && (s.prev.maxSeq <= s.maxSeq || !pending(snap, p, s.prev.last)) {
			s.prev = s.prev.prev
		}
		a.delivered[p] = s
	}
}

// fetchMessages 在调用者 goroutine 中按快照批量拉取消息，fresh 表示其中有尚未投递过的消息。
//
// 每个分区总是从已提交的位置开始拉取，因此会再次投递未提交的消息。不能只投递其后的新消息：
// 使用方处理失败后不提交、继续 Poll，若随后提交了更新的消息，失败的消息就会被越过。
// 有未提交消息的分区，距上次投递不足 timeout 时整个跳过（见 PollSnapshotResult.Redeliver），避免新消息频繁到达时反复重投。
// 不能只累计在 Poll 中的时间（见 redeliverIn）：其他分区一直有新消息时，Poll 总是立即返回，失败的消息会永远不重投。
// 因此处理一批的时间超过 timeout 且异步提交时，若其他分区有新消息，整批仍可能在提交之前重投。
// 不要为此跳过上一次 Poll 刚返回的分区：处理慢时，失败的消息要多等一整批才能重试。
func (a *ConsumerActor) fetchMessages(ctx context.Context, snap PollSnapshotResult) (messages []ConsumerMessage, fresh bool, err error) {
	fetchCtx, cancel := context.WithTimeout(ctx, a.config.GetPollFetchTimeout())
	defer cancel()

	requests := make([]message.FetchRequest, 0, len(snap.Assignment))
	for _, p := range snap.Assignment {
		if _, ok := a.uncommitted(snap, p); ok && !snap.Redeliver[p] {
			continue
		}
		requests = append(requests, message.FetchRequest{
			Topic:     p.Topic,
			Partition: p.Partition,
			AfterSeq:  snap.Offsets[p],
			Limit:     a.config.GetPollFetchLimit(),
		})
	}

	allMessages, unread, err := a.messageRepo.FetchBatch(fetchCtx, snap.ServerID, snap.Assignment, requests)
	if err != nil {
		if errors.Is(err, message.ErrServerChanged) {
			a.serverChanged(snap)
		}
		if parentErr := ctx.Err(); parentErr != nil {
			return nil, false, parentErr
		}
		return nil, false, &ErrFailedFetchMessage{err}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	maps.DeleteFunc(a.unread, func(p types.PartitionInfo, _ bool) bool { return !slices.Contains(snap.Assignment, p) })
	maps.Copy(a.unread, unread) // 没有请求的分区保持不变：它们有未提交的消息，提交后仍须立即读取其余的

	if len(allMessages) == 0 { // 未提交的消息已被删除，重新计时，避免反复拉取
		for _, r := range requests {
			p := types.PartitionInfo{Topic: r.Topic, Partition: r.Partition}
			if d, ok := a.uncommitted(snap, p); ok {
				d.clock, d.prev = a.pollClock(), nil
				a.delivered[p] = d
			}
		}
	}
	for _, m := range allMessages {
		d, ok := a.uncommitted(snap, types.PartitionInfo{Topic: m.Topic, Partition: m.Partition})
		fresh = fresh || !ok || m.Seq > d.end()
	}
	if fresh {
		a.retried = 0
		a.expectUntil = time.Time{}
	}
	messages = new(ConsumerMessages).FromDomainMessages(allMessages)
	deliveries := make(map[types.PartitionInfo]*delivery)
	for i := range messages {
		p := messages[i].PartitionInfo()
		if deliveries[p] == nil {
			deliveries[p] = a.delivered[p].next(snap, p)
		}
		messages[i].delivery = deliveries[p]
	}
	return messages, fresh, nil
}

// mergedNotifier 由会合并通知的 Notifier 实现
type mergedNotifier interface {
	// ResetMerge 重置分区的通知合并状态，使下一条消息重新触发通知
	ResetMerge(ctx context.Context, partitions []types.PartitionInfo) error
}

const (
	idleRecheck        = 5 * time.Second // 空闲等待期间检查新消息的间隔，见 Poll
	resetMergeTimeout  = time.Second     // 等待重置完成的时间上限
	resetMergeCooldown = 5 * time.Second // 重置失败后暂停重置的时间
)

// resetMerge 重置通知合并状态，返回是否成功。
//
// Redis 不可用时不能拖慢消费：go-redis 默认不理会 ctx 的期限，因此在独立的 goroutine 中执行；
// 失败后一段时间内不再尝试，期间到达的新消息最迟在这段时间结束后被发现。
//
// 调用者的 ctx 恰好在此时到期或取消，不算失败，否则之后的通知会被合并掉。但须累计等待的时间：
// Redis 挂起而调用者的 ctx 总是先到期时，每次 Poll 都停在这里，未提交的消息一直不会重新投递
func (a *ConsumerActor) resetMerge(ctx context.Context, n mergedNotifier, partitions []types.PartitionInfo) bool {
	start := time.Now()
	if start.Before(a.resetAfter) {
		return false
	}
	resetCtx, cancel := context.WithTimeout(ctx, resetMergeTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.ResetMerge(resetCtx, partitions) }()
	var err error
	select {
	case err = <-done:
	case <-resetCtx.Done():
		err = resetCtx.Err()
	}
	if err == nil {
		a.resetWaited = 0
		return true
	}
	a.resetWaited += time.Since(start)
	// go-redis 可能以 ctx 的期限作为连接的读写期限，此时会比 ctx 略早报错
	deadline, limited := ctx.Deadline()
	if expired := ctx.Err() != nil || limited && !time.Now().Before(deadline); expired && a.resetWaited < resetMergeTimeout {
		return false
	}
	a.resetWaited, a.resetAfter = 0, time.Now().Add(resetMergeCooldown)
	a.logger().Warn("重置通知合并状态失败，新消息可能延迟数秒才被发现", "error", err, "consumer-id", a.id)
	return false
}

// prepareWait 返回是否已有可以立即投递的新消息；没有时重置通知合并状态，为空闲等待做准备。
// checked 表示刚刚拉取过而没有新消息，重置之前不必再检查。
//
// 重置后必须再检查一次：重置前到达的消息由检查发现，重置后到达的消息会触发新的通知。
// 有积压时不访问 Redis，消费速度不受其影响。
// 有未提交消息的分区不参与：它们的新消息要等提交后或等满 timeout 才投递，不需要唤醒。
func (a *ConsumerActor) prepareWait(ctx context.Context, snap PollSnapshotResult, checked bool) (bool, error) {
	n, merged := a.notifier.(mergedNotifier)
	if a.customWaiter && !merged {
		return false, nil
	}
	if !checked || !merged {
		pending, err := a.hasUndelivered(ctx, snap)
		if err != nil || pending || !merged {
			return pending, err
		}
	}
	settled := lo.Reject(snap.Assignment, func(p types.PartitionInfo, _ int) bool {
		_, ok := a.uncommitted(snap, p)
		return ok
	})
	if len(settled) == 0 {
		return false, nil
	}
	if !a.resetMerge(ctx, n, settled) {
		return false, ctx.Err()
	}
	return a.hasUndelivered(ctx, snap)
}

// hasUndelivered 是否有可以立即投递的新消息。
//
// 有未提交消息的分区不算。拉取总是从已提交的位置开始，若其新消息也使 Poll 立即返回，
// 则每到一条新消息，全部未提交的消息都会重投一次：提交越慢重投越多，重投又拖慢处理。
func (a *ConsumerActor) hasUndelivered(ctx context.Context, snap PollSnapshotResult) (bool, error) {
	requests := make([]message.FetchRequest, 0, len(snap.Assignment))
	for _, p := range snap.Assignment {
		if _, ok := a.uncommitted(snap, p); !ok {
			requests = append(requests, message.FetchRequest{Topic: p.Topic, Partition: p.Partition, AfterSeq: snap.Offsets[p]})
		}
	}
	if len(requests) == 0 {
		return false, nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, a.config.GetPollFetchTimeout())
	defer cancel()
	pending, err := a.messageRepo.HasNew(checkCtx, requests)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, &ErrFailedFetchMessage{err}
	}
	return pending, nil
}

// fetchNotified 拉取已知存在的新消息，fresh 含义同 fetchMessages。
// 消息提交后可能尚未编号（见 message.Repo.AssignSeqs），因此在 retryFor 内短暂重试，避免扑空后又等待一个完整的 timeout。
func (a *ConsumerActor) fetchNotified(ctx context.Context, snap PollSnapshotResult, rebalanceCh <-chan struct{}, retryFor time.Duration) (messages []ConsumerMessage, fresh bool, err error) {
	for _, delay := range notifiedFetchRetryDelays {
		messages, fresh, err = a.fetchMessages(ctx, snap)
		if err != nil || fresh || delay > retryFor {
			return messages, fresh, err
		}
		retryFor -= delay
		select {
		case <-time.After(delay):
		case <-rebalanceCh:
			return messages, false, nil
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
	return a.fetchMessages(ctx, snap)
}

// notifiedFetchRetryDelays 被通知唤醒但未拉取到消息时的重试间隔。编号大多在 20ms（Leader 的 SequenceInterval）内完成
var notifiedFetchRetryDelays = []time.Duration{
	10 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond,
}

// maxNotifiedFetchRetry 重试时间上限，不小于上述间隔之和
const maxNotifiedFetchRetry = 500 * time.Millisecond

// unnumberedRecheck 重试后新消息仍未编号时，再次检查的间隔。
// 编号因 Leader 切换、磁盘卡顿等推迟时不会再有通知，只靠 idleRecheck 会使延迟远大于编号的耗时
const unnumberedRecheck = time.Second

// expectWatch 得知有新消息后，未取到之前持续检查的时长。
// 通知只有一次，且早于编号；而 message.Repo.HasNew 只查最近的批次，编号之前若有大量其他批次写入，就查不到它了
const expectWatch = 20 * time.Second

// uncommittedWatch 收到事务中的消息的通知后，检查其是否已提交的时长。更晚提交的消息每 idleRecheck 检查一次
const uncommittedWatch = 5 * time.Second

// spaceOut 使两次投递至少间隔 MinPollInterval，把期间到达的消息合并为一次拉取，并返回是否多半已有新消息，即等待过或有积压。
//
// 启用通知时，每条消息都会唤醒订阅它的每个消费组，每次唤醒需要数条查询：每秒只有几十条消息、但消费组较多时，
// 数据库的 CPU 几乎全部用于此。有积压时不等待，等待期间因提交而可以读取积压的也立即返回。
// 间隔包括使用方的处理时间，消息较少或处理较慢时也不增加延迟。它不超过 timeout，须从上次投递算起：ctx 总是先到期时，每次 Poll 重新计时会一直等到间隔结束。
// 未启用通知时，Poll 等满 timeout 才检查一次，不需要限制
func (a *ConsumerActor) spaceOut(ctx context.Context, timeout time.Duration) (bool, error) {
	if timeout <= 0 || a.customWaiter {
		return false, nil
	}
	unread := lo.Filter(lo.Keys(a.unread), func(p types.PartitionInfo, _ int) bool { return a.unread[p] })
	wait := time.Until(a.deliveredAt.Add(min(a.config.GetMinPollInterval(), timeout)))
	if a.notifier == nil || wait <= 0 {
		return lo.SomeBy(unread, func(p types.PartitionInfo) bool { return !a.delivered[p].again }), nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		var progressCh <-chan struct{}
		if len(unread) > 0 {
			progressCh = a.currentProgressCh() // 须在快照之前
			snap, err := a.pollSnapshot(ctx, math.MaxInt64)
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			// 其他错误由之后的 Poll 报告
			if err == nil && lo.SomeBy(unread, func(p types.PartitionInfo) bool {
				d, uncommitted := a.uncommitted(snap, p)
				return !uncommitted || !d.again && time.Since(d.at) < backlogHold
			}) {
				return true, nil
			}
		}
		select {
		case <-timer.C:
			return true, nil
		case <-progressCh:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// backlogHold 有积压的分区在投递之后多久以内，即使尚未提交，也不使 spaceOut 等待：多半很快就会提交，在业务事务中提交时又没有信号。
// 更久的（在另一个 goroutine 中处理很慢）与重新投递的（可能一直失败），提交之前读不到其余的积压，
// 若也不等待，间隔对其他分区就一直不起作用
const backlogHold = time.Second

// pauseBeforeError 在 Poll 返回错误之前稍等，否则使用方的 Poll 循环会空转。start 与 timeout 为 Poll 的开始时间与参数
func (a *ConsumerActor) pauseBeforeError(ctx context.Context, start time.Time, timeout time.Duration) {
	select {
	case <-time.After(time.Until(start.Add(min(timeout, pollErrorDelay)))):
	case <-ctx.Done():
	}
}

// pollErrorDelay 见 pauseBeforeError
const pollErrorDelay = 100 * time.Millisecond

// waitForNotification 等待通知、超时、rebalance 广播，或 settled 返回 true。
// settled 在消费位置前进时调用，可为 nil。
func (a *ConsumerActor) waitForNotification(ctx context.Context, timeout time.Duration, rebalanceCh, progressCh <-chan struct{}, settled func() (bool, error)) error {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 等待期间只调用一次 Wait：取消后重新等待可能丢失刚到达的通知
	wake := a.waiter.Wait(waitCtx, timeout)
	for {
		select {
		case <-wake:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			select {
			case <-a.stopCh:
				return context.Canceled
			default:
				return nil
			}
		case <-rebalanceCh:
			return nil
		case <-progressCh:
			progressCh = a.currentProgressCh()
			if done, err := settled(); err != nil || done {
				return err
			}
		case <-a.stopCh:
			return context.Canceled
		}
	}
}

// handleRebalance 处理重平衡命令
func (a *ConsumerActor) handleRebalance(ctx context.Context, newGeneration uint, newPartitions []types.PartitionInfo) error {
	return a.doRebalance(ctx, newGeneration, newPartitions)
}

// rebalanceTimeout 重平衡的 DB 操作超时上限。
// 限制 DB 无响应时的 actor 阻塞时间；失败后进入 Joining，下次心跳会重试。
const rebalanceTimeout = 15 * time.Second

// doRebalance 执行重平衡逻辑
func (a *ConsumerActor) doRebalance(ctx context.Context, newGeneration uint, newPartitions []types.PartitionInfo) error {
	ctx, cancel := context.WithTimeout(ctx, rebalanceTimeout)
	defer cancel()

	prevState := a.stateMachine.Get()
	isInitialJoin := prevState == StateJoining

	// 状态转换到 Rebalancing
	if err := a.stateMachine.Transition(StateRebalancing); err != nil {
		return fmt.Errorf("state transition failed: %s -> %s: %w", prevState, StateRebalancing, err)
	}
	a.signalRebalance()

	oldPartitions := a.assignment

	// 自动提交模式：先以旧代际提交已确认的进度，再读取数据库中的进度。
	// 否则被撤销分区的确认会丢失，保留分区的拉取位置会回退，导致重复投递。
	if a.config.EnableAutoCommit {
		// 撤销的分区若被锁住，只稍等片刻：期间不能发送心跳。保留的分区不必等待，重新均衡后再写入
		err := a.commitInLoop(ctx, utils.Subtract(oldPartitions, newPartitions), time.Second)
		if err != nil && !errors.Is(err, consumerprogress.ErrLost) { // 可能丢失时，由下面读取进度后处理
			a.logger().Warn("重新均衡前提交偏移量失败，未提交的消息可能重复投递", "error", err, "consumer-id", a.id)
		}
	}

	// 清理旧状态并获取新分配的偏移量
	if err := a.clearAndFetchOffsetsForNewAssignment(ctx, newGeneration, newPartitions); err != nil {
		// 保持暂停消费，下次心跳继续重试数据库中的新分配。
		if transErr := a.stateMachine.Transition(StateJoining); transErr != nil {
			a.logger().Warn("进入重试状态失败", "error", transErr, "from", StateRebalancing, "to", StateJoining, "consumer-id", a.id)
		}
		return fmt.Errorf("fetch offsets for new assignment: %w", err)
	}

	// 处理通知订阅（失败不阻止重平衡，但记录日志）
	if a.notifier != nil {
		if err := a.notifier.Unsubscribe(utils.Subtract(oldPartitions, newPartitions)); err != nil {
			a.logger().Warn("取消订阅旧分区失败", "error", err, "consumer-id", a.id)
		}
		if err := a.notifier.Subscribe(newPartitions); err != nil {
			a.logger().Warn("订阅新分区失败", "error", err, "consumer-id", a.id)
		}
	}

	// 状态转换到 Ready
	if err := a.stateMachine.Transition(StateReady); err != nil {
		return fmt.Errorf("state transition failed: %s -> %s: %w", StateRebalancing, StateReady, err)
	}

	// 区分初始化完成和普通重新均衡
	if isInitialJoin {
		a.logger().Info("✅ 消费者初始化完成",
			"consumer-id", a.id,
			"group-id", a.config.GroupID,
			"generation-id", a.generationID,
			"assigned-partitions", len(a.assignment),
		)
	} else {
		a.logger().Info("消费者重新均衡完成",
			"consumer-id", a.id,
			"generation-id", a.generationID,
			"old-partitions", len(oldPartitions),
			"new-partitions", len(a.assignment),
		)
	}

	return nil
}

// clearAndFetchOffsetsForNewAssignment 清除旧状态并获取新分配的已提交偏移量
func (a *ConsumerActor) clearAndFetchOffsetsForNewAssignment(ctx context.Context, newGenerationID uint, newPartitions []types.PartitionInfo) error {
	// 计算被撤销的分区（在 oldPartitions 中但不在 newPartitions 中）
	revokedPartitions := utils.Subtract(a.assignment, newPartitions)

	// 获取已提交的偏移量
	offsets, startSeqs := make(map[types.PartitionInfo]int64), make(map[types.PartitionInfo]int64)
	record := func(progress []*consumerprogress.Progress) {
		for _, c := range progress {
			offsets[c.PartitionInfo()], startSeqs[c.PartitionInfo()] = c.LastConsumedSeq, max(firstSeq, c.SubscriptionStartWatermark)
		}
	}
	// 移走的分区也读取，以便得知其进度是否由本消费者写入（见 credit）：新的持有者提交之后就无从得知了
	unknown := lo.Filter(revokedPartitions, func(p types.PartitionInfo, _ int) bool { return lo.HasKey(a.unconfirmed, p) })
	progress, serverID, err := a.progressRepo.GetCommittedOffsets(ctx, a.config.GroupID, slices.Concat(newPartitions, unknown))
	if err != nil {
		return fmt.Errorf("get committed offsets: %w", err)
	}
	current := lo.Filter(progress, func(c *consumerprogress.Progress, _ int) bool { return !slices.Contains(unknown, c.PartitionInfo()) })
	record(current)
	lost := a.progressLost(current, serverID)

	// 为尚无进度的分区确定起始消费序号并登记
	addedPartitions := lo.Filter(newPartitions, func(p types.PartitionInfo, _ int) bool { return !lo.HasKey(offsets, p) })
	if len(addedPartitions) > 0 {
		partitionStartSeqs, err := a.determineStartSeq(ctx, addedPartitions)
		if err != nil {
			return err
		}
		if lost { // 登记也已丢失，其后的消息可能已投递过，不能再从最新的开始
			maps.Copy(partitionStartSeqs, lo.PickByKeys(a.startSeqs, addedPartitions))
		}
		initial := make(map[types.PartitionInfo]consumerprogress.ProgressWithWatermark)
		for p, startSeq := range partitionStartSeqs {
			initial[p] = consumerprogress.ProgressWithWatermark{LastConsumedSeq: startSeq - 1, SubscriptionStartWatermark: startSeq}
			offsets[p] = startSeq - 1
		}
		if err := a.progressRepo.BatchCommitOffsetsWithWatermark(ctx, a.config.GroupID, newGenerationID, initial); err != nil {
			return fmt.Errorf("batch commit initial watermark: %w", err)
		}
		// 以数据库中的为准：上一个持有者可能刚登记了更早的位置，它已投递而未提交的消息须重新投递
		registered, id, err := a.progressRepo.GetCommittedOffsets(ctx, a.config.GroupID, addedPartitions)
		if err != nil {
			return fmt.Errorf("get registered offsets: %w", err)
		}
		if id != serverID {
			return errors.New("database server changed while registering consumer progress")
		}
		record(registered)
	}

	oldServerID := a.serverID
	if serverID != "" && serverID != a.serverID {
		a.serverID = serverID
		for p := range a.histories {
			a.endHistory(p)
		}
	}
	for p, seq := range offsets { // 已被改小或随故障切换丢失，包括整行丢失而重新登记的
		if a.writtenSeqs[p] > seq {
			a.writtenSeqs[p] = seq
			a.endHistory(p)
		}
	}
	for _, c := range progress {
		a.credit(c)
	}
	// 曾移走的分区，此前的投递中可能有提交因此被拒绝，不能再提交其后的消息
	regained := utils.Subtract(newPartitions, a.assignment)
	if lost {
		a.logger().Warn("数据库实例已变化或消费进度已回退，可能刚发生故障切换并丢失了最近的事务，数据库中的进度之后的消息将重新投递",
			"consumer-id", a.id, "group-id", a.config.GroupID, "old-server", oldServerID, "new-server", serverID)
		regained = newPartitions
		a.ackDropped = a.ackDropped || len(a.offsetsToCommit) > 0
		clear(a.offsetsToCommit)
	}
	a.invalidate(regained)

	// 清理被撤销分区的状态
	for _, p := range revokedPartitions {
		a.ackDropped = a.ackDropped || lo.HasKey(a.offsetsToCommit, p)
		delete(a.offsetsToCommit, p)
		delete(a.consumedSeqs, p)
		// 保留 a.unconfirmed：再次分到时，据此判断其间的进度是否由本消费者写入（见 credit）
	}

	// 更新各分区的消费位置
	a.startSeqs = startSeqs
	a.committedSeqs = maps.Clone(offsets)
	maps.Copy(a.consumedSeqs, offsets)
	if a.config.EnableAutoCommit { // 已确认而未能写入的不再投递，留待之后写入
		for p, pos := range a.offsetsToCommit {
			a.consumedSeqs[p] = max(pos.seq, a.consumedSeqs[p])
		}
	}

	// 更新 generation 和分配
	a.generationID = newGenerationID
	a.assignment = newPartitions

	return nil
}

// determineStartSeq 根据消费策略确定起始消费序号
func (a *ConsumerActor) determineStartSeq(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	ret := make(map[types.PartitionInfo]int64)

	var needFetchFromDB []types.PartitionInfo
	for _, partition := range partitions {
		ret[partition] = firstSeq
		if a.config.ConsumeStrategy == ConsumeFromLatest {
			needFetchFromDB = append(needFetchFromDB, partition)
		}
	}

	if len(needFetchFromDB) > 0 {
		byPartitions, err := a.messageRepo.GetLatestSeqs(ctx, needFetchFromDB)
		if err != nil {
			return nil, fmt.Errorf("get latest message seqs: %w", err)
		}
		for partition, latest := range byPartitions {
			ret[partition] = latest + 1 // 从最新消息的下一条开始
		}
	}

	return ret, nil
}

// handleClose 处理关闭命令
func (a *ConsumerActor) handleClose() error {
	// 状态转换到 Stopping
	if err := a.stateMachine.Transition(StateStopping); err != nil {
		return nil // 已经在停止中，直接返回
	}

	// 如果是自动提交模式，执行最后一次提交
	if a.config.EnableAutoCommit {
		if err := a.commitInLoop(context.Background(), a.assignment, commitTimeout); err != nil {
			a.logger().Warn("关闭时提交偏移量失败", "error", err, "consumer-id", a.id)
		}
	}

	// 标记消费者为离线
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.heartbeatRepo.MarkOffline(ctx, a.config.GroupID, a.id); err != nil {
		a.logger().Warn("标记消费者离线失败", "error", err, "consumer-id", a.id)
	}

	// 状态转换到 Stopped（从 Stopping -> Stopped 一定合法，不需要检查错误）
	a.stateMachine.MustTransition(StateStopped)

	return nil
}

// handleGetState 处理获取状态命令
func (a *ConsumerActor) handleGetState() GetStateResult {
	return GetStateResult{
		State:        a.stateMachine.Get(),
		GenerationID: a.generationID,
		Assignment:   slices.Clone(a.assignment),
	}
}

// handleSubscribe 处理订阅命令
func (a *ConsumerActor) handleSubscribe(topics []string) SubscribeResult {
	if removed := lo.Without(a.topics, topics...); len(removed) > 0 {
		a.logger().Warn("再次订阅替换了之前的列表，这些 Topic 不再消费", "consumer-id", a.id, "removed", removed, "topics", topics)
	}
	a.topics = topics

	// 状态转换: Uninitialized -> Joining
	if a.stateMachine.TransitionIf(StateUninitialized, StateJoining) {
		// 启动心跳循环
		a.wg.Add(1)
		go a.heartbeatLoop()

		// 如果启用了自动提交，启动自动提交循环
		if a.config.EnableAutoCommit {
			a.wg.Add(1)
			go a.autoCommitLoop()
		}

		return SubscribeResult{Started: true}
	}

	return SubscribeResult{Started: false}
}

// commitTimeout 提交进度的时限，在使用方的事务中提交时只受调用方 ctx 限制
const commitTimeout = 5 * time.Second

// lockedForgetAfter 到了重试时间却这么久没有重试，说明等待的调用者已放弃，再次遇到的是另一次加锁，重新计时
const lockedForgetAfter = time.Second

var errProgressLocked = fmt.Errorf("consumer progress is locked by another transaction: %w", context.DeadlineExceeded)

var (
	errOutdated         = errors.New("consumer progress was reloaded after these messages were delivered: they will be redelivered unless already processed by another consumer")
	errPartitionRevoked = errors.New("partition was reassigned during rebalance: the messages will be redelivered")
	errAdvanced         = errors.New("some of the messages were already processed by another delivery or by a transaction that was already committed, or later messages of the partition were committed first: only messages after the committed progress will be redelivered")
	errUndone           = errors.New("earlier messages of the partition were not committed or were rolled back: they will be redelivered together with these messages")
)

// lockedRetryDelay 返回进度已被其他事务锁住 elapsed 时，多久之后重试
func lockedRetryDelay(elapsed time.Duration) time.Duration {
	return min(max(elapsed/4, 10*time.Millisecond), 500*time.Millisecond)
}

// commitInLoop 在主循环中提交已确认的全部位置，只用于自动提交模式下的重新均衡与关闭。
// partitions 中的分区被其他事务锁住时，最多等待 wait
func (a *ConsumerActor) commitInLoop(ctx context.Context, partitions []types.PartitionInfo, wait time.Duration) error {
	for start := time.Now(); len(a.offsetsToCommit) > 0; {
		commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
		skipped, err := a.progressRepo.Commit(commitCtx, a.config.GroupID, a.generationID, a.serverID, offsetsOf(a.withKnown(a.offsetsToCommit)), false)
		cancel()
		if err != nil {
			return fmt.Errorf("batch commit offsets: %w", err)
		}
		a.offsetsToCommit = omit(a.offsetsToCommit, skipped.Stale) // 没有写入，由之后的持有者处理
		a.handleCommitted(PendingCommit{GenerationID: a.generationID, Offsets: omit(a.offsetsToCommit, skipped.Locked), Epoch: a.epoch})
		if !lo.SomeBy(partitions, func(p types.PartitionInfo) bool { return skipped.Locked[p] }) {
			return nil
		}
		elapsed := time.Since(start)
		if elapsed >= wait {
			return errProgressLocked
		}
		time.Sleep(lockedRetryDelay(elapsed))
	}
	return nil
}

func omit(offsets map[types.PartitionInfo]position, excluded map[types.PartitionInfo]bool) map[types.PartitionInfo]position {
	return lo.OmitBy(offsets, func(p types.PartitionInfo, _ position) bool { return excluded[p] })
}

// handleCommitted 登记已写入数据库的位置
func (a *ConsumerActor) handleCommitted(c PendingCommit) struct{} {
	// 写入期间已重新均衡的，保留的分区同样要登记，否则会等到重新投递后才知道已提交
	offsets := lo.PickBy(c.Offsets, func(p types.PartitionInfo, _ position) bool {
		return slices.Contains(a.assignment, p) && c.Epoch >= a.validEpoch[p]
	})
	for p, pos := range offsets {
		a.consumedSeqs[p] = max(pos.seq, a.consumedSeqs[p])
		a.committedSeqs[p] = max(pos.seq, a.committedSeqs[p])
		a.wrote(p, pos.from, pos.seq)
	}
	a.dropCommitted(offsets)
	a.signalProgress()
	return struct{}{}
}

// dropCommitted 移除待提交的位置中已包含在 offsets 内的
func (a *ConsumerActor) dropCommitted(offsets map[types.PartitionInfo]position) {
	maps.DeleteFunc(a.offsetsToCommit, func(p types.PartitionInfo, pos position) bool { return pos.seq <= offsets[p].seq })
}

// withKnown 填入各分区已知写入数据库的位置
func (a *ConsumerActor) withKnown(offsets map[types.PartitionInfo]position) map[types.PartitionInfo]position {
	return lo.MapValues(offsets, func(pos position, p types.PartitionInfo) position {
		if seq, ok := a.committedSeqs[p]; ok {
			pos.known = seq
		} else {
			pos.known = -1
		}
		return pos
	})
}

// handlePrepareCommit 返回需要写入数据库的位置
func (a *ConsumerActor) handlePrepareCommit(c PrepareCommitCmd) PendingCommit {
	inTx, requested := c.InTx, c.Offsets
	var late map[ackedKey]error
	if inTx {
		var err error
		if late, err = a.late(requested); err != nil {
			a.reject(requested, false)
			return PendingCommit{Rejected: err}
		}
	}
	if requested == nil {
		dropped := a.ackDropped && !a.config.EnableAutoCommit
		a.ackDropped = false
		if dropped && inTx { // 其中的消息会重新投递，使用方却不知道，因此须报错，使业务一并回滚
			a.rejectAcknowledged()
			return PendingCommit{Rejected: errOutdated}
		}
	}
	if inTx && a.rejectOvertaken(requested) {
		return PendingCommit{Rejected: errAdvanced}
	}
	if !inTx {
		offsets := a.offsetsToCommit
		if requested != nil {
			offsets = a.valid(requested)
		}
		for _, pos := range offsets {
			if pos.from != nil {
				pos.from.outside = max(pos.from.outside, pos.seq)
			}
		}
		wanted := lo.PickBy(offsets, func(p types.PartitionInfo, pos position) bool {
			return pos.seq > a.committedSeqs[p] && slices.Contains(a.assignment, p)
		})
		if len(wanted) == 0 {
			return PendingCommit{}
		}
		pending := maps.Clone(a.offsetsToCommit)
		for p, pos := range wanted { // 排队期间可能已被同分区在事务中的提交移除，而该事务可能回滚
			pending[p] = pos.max(pending[p])
		}
		return PendingCommit{GenerationID: a.generationID, ServerID: a.serverID, Offsets: a.withKnown(pending), Wanted: wanted, Epoch: a.epoch}
	}
	// 使用方的事务可能回滚，因此不推进消费位置，也不能留到之后再提交，否则回滚后消息会被越过
	offsets := make(map[types.PartitionInfo]position)
	if requested != nil {
		repeated := make(map[types.PartitionInfo]int64)
		for k, seq := range requested {
			if k.delivery != nil && seq == k.done && k.retry(seq, c.Tx) {
				repeated[k.PartitionInfo] = max(repeated[k.PartitionInfo], seq)
			}
		}
		if len(repeated) > 0 {
			a.reject(a.exceptRepeated(requested, repeated), false)
			return PendingCommit{Rejected: errAdvanced}
		}
		for k, seq := range requested {
			pos := position{seq: seq, from: k.delivery}
			if k.delivery == nil {
				if !a.acceptOffset(k.PartitionInfo, seq) {
					continue
				}
			} else if a.config.EnableAutoCommit && late[k] == nil && seq <= k.outside {
				continue // 其后的已确认，不会再投递，进度由自动提交写入
			} else if pos.written = k.written(seq, false); pos.written || late[k] != nil {
				// 同一次投递中较晚处理完的较早的消息：进度已由它自己越过，不会再投递，必须成功。
				// 仍须由数据库核对进度确实不小于它：可能已随故障切换丢失，或已用 SQL 改小，而本实例尚未得知
				pos.floor, pos.late = seq, late[k]
			} else { // 即使不大于消费位置也要由数据库判断：可能已由其他投递处理过
				k.submitted = max(k.submitted, seq)
			}
			offsets[k.PartitionInfo] = offsets[k.PartitionInfo].max(pos)
		}
	} else {
		offsets = maps.Clone(a.offsetsToCommit)
	}
	if !a.config.EnableAutoCommit { // 自动提交模式下，确认后不再投递，进度须最终写入
		a.dropCommitted(offsets)
	}
	tx := &interfaces.UserTx{Tx: c.Tx} // 各分区共用
	for p, pos := range offsets {
		if pos.written {
			continue
		}
		if requested != nil || !a.config.EnableAutoCommit { // 自动提交模式下，CommitSync 总是包括此前在事务中提交过的
			pos.retry = pos.from.retry(pos.seq, c.Tx)
			offsets[p] = pos
		}
		u := a.unconfirmed[p]
		u.seq = max(pos.seq, u.seq)
		if pos.from != nil && !slices.Contains(u.from, pos.from) {
			u.from = appendRecent(u.from, pos.from)
		}
		if c.Tx != nil && !slices.ContainsFunc(u.txs, func(t *interfaces.UserTx) bool { return t.Tx == c.Tx }) {
			u.txs = appendRecent(u.txs, tx)
		}
		a.unconfirmed[p] = u
	}
	a.unconfirmedAt = time.Now()
	a.signalProgress()
	return PendingCommit{GenerationID: a.generationID, ServerID: a.serverID, Offsets: a.withKnown(offsets), Epoch: a.epoch}
}

// rejectOvertaken 要提交的位置（nil 表示已确认的全部）中有 delivery.overtaken 的投递时，使它们作废并返回 true
func (a *ConsumerActor) rejectOvertaken(requested acked) bool {
	all := requested == nil
	if all {
		if a.config.EnableAutoCommit { // 确认后不再投递，作废了也不会重来
			return false
		}
		requested = a.acknowledged()
	}
	overtaken := lo.Filter(lo.Keys(requested), func(k ackedKey, _ int) bool { return k.overtaken() })
	if len(overtaken) == 0 {
		return false
	}
	for _, k := range overtaken {
		k.after.Store(true)
	}
	if all {
		a.rejectAcknowledged()
	} else {
		a.reject(requested, false)
	}
	return true
}

// acknowledged 返回已确认而未提交的位置，及其中的各次投递
func (a *ConsumerActor) acknowledged() acked {
	ret := make(acked)
	for p, pos := range a.offsetsToCommit {
		for _, d := range pos.deliveries() {
			ret[ackedKey{p, d}] = pos.seq
		}
	}
	return ret
}

// rejectAcknowledged 在使用方的事务中不能提交已确认的位置时，使它们作废：使用方会回滚该事务，不能留到之后再提交
func (a *ConsumerActor) rejectAcknowledged() {
	a.reject(a.acknowledged(), false)
	clear(a.offsetsToCommit)
}

// acceptOffset 判断是否接受对某个分区的确认
func (a *ConsumerActor) acceptOffset(partition types.PartitionInfo, seq int64) bool {
	// 分区已被撤销：新 owner 可能已提交更新的进度，迟到的确认不能再提交
	if !slices.Contains(a.assignment, partition) {
		if warned, ok := a.revokedWarned[partition]; !ok || warned != a.generationID { // 逐条确认一批消息时只提示一次
			a.revokedWarned[partition] = a.generationID
			a.logger().Warn("忽略未分配分区的消息确认", "topic", partition.Topic, "partition", partition.Partition, "consumer-id", a.id)
		}
		return false
	}
	// 乱序确认：更大的 seq 已提交，不能回退
	return seq > a.consumedSeqs[partition]
}

// handleUpdateOffsets 处理更新偏移量命令。acknowledged 表示由 Acknowledge 确认，被忽略时须由之后的 CommitSync 报错；
// 事务之外的 CommitMessages 则按约定忽略并返回 nil，与之后在事务中处理的消息无关
func (a *ConsumerActor) handleUpdateOffsets(offsets acked, acknowledged bool) struct{} {
	for k, seq := range offsets {
		if acknowledged && k.delivery != nil && !k.written(seq, false) && (a.outdated(k.PartitionInfo, k.delivery) || !slices.Contains(a.assignment, k.PartitionInfo) || seq <= a.consumedSeqs[k.PartitionInfo]) {
			a.ackDropped = true
		}
	}
	for partition, pos := range a.valid(offsets) {
		if !a.acceptOffset(partition, pos.seq) {
			continue
		}
		if a.config.EnableAutoCommit { // 只在事务之外提交，不需要核对其他投递
			a.offsetsToCommit[partition] = pos
		} else {
			a.offsetsToCommit[partition] = pos.max(a.offsetsToCommit[partition]).compact()
		}
		if a.config.EnableAutoCommit {
			// 自动提交模式下确认即视为已消费，拉取位置立即前进，不等待后台提交
			a.consumedSeqs[partition] = pos.seq
			a.wrote(partition, pos.from, pos.seq)
			if pos.from != nil {
				pos.from.outside = max(pos.from.outside, pos.seq)
			}
		}
	}
	if a.config.EnableAutoCommit {
		a.signalProgress()
	}

	return struct{}{}
}

// ========== 公开 API 方法 ==========

// Poll 从订阅的 Topic 和分区中拉取消息
// timeout 是没有新消息时的最长等待时间；已有尚未投递过的消息时立即返回
// 等待与拉取在调用者 goroutine 中执行，不会阻塞 actor 主循环——
// 否则心跳命令会排队等待长达整个 Poll timeout，导致消费者被协调器误判死亡。
// 每个 ConsumerActor 同时执行一个 Poll；并发调用会等待当前 Poll 完成。
// 会返回的错误见 Consumer.Poll
func (a *ConsumerActor) Poll(ctx context.Context, timeout time.Duration) (messages []ConsumerMessage, err error) {
	if ctx != nil && a.inUserTx(ctx) { // 在事务中会一直读取它的快照，看不到等待期间到达的消息
		ctx = detachedContext{ctx}
	}
	pollCtx, releaseLifecycle := a.contextWithLifecycle(ctx)
	defer releaseLifecycle()
	if err := a.acquirePoll(pollCtx); err != nil {
		return nil, err
	}
	defer a.releasePoll()

	if err := pollCtx.Err(); err != nil {
		return nil, err
	}

	a.pollStart = time.Now()
	defer func() { a.polled += time.Since(a.pollStart) }()
	likely, err := a.spaceOut(pollCtx, timeout)
	if err != nil {
		return nil, err
	}
	defer func() { // 无法连接数据库时会立即失败
		if errors.As(err, new(*ErrFailedFetchMessage)) {
			a.pauseBeforeError(pollCtx, a.pollStart, timeout)
		}
	}()
	deadline := a.pollStart.Add(timeout)
	if a.customWaiter && a.notifier == nil {
		// 只在等待结束后拉取，不检查有没有新消息。若 ctx 的期限不大于 timeout，需跨多次 Poll 累计，否则永远不会拉取
		deadline = deadline.Add(-min(a.waited, timeout))
		defer func() {
			if err == nil {
				a.waited = 0
			} else if pollCtx.Err() != nil {
				a.waited += time.Since(a.pollStart)
			}
		}()
	}
	var generation uint
	serverChanged := false
	// 拉取时发现数据库已切换的，重新读取进度后再试一次。连接被分发到多个实例时会再次遇到，此时返回错误，以免一直循环
	refetch := func(err error) bool {
		again := !serverChanged && errors.Is(err, message.ErrServerChanged)
		serverChanged = serverChanged || again
		return again
	}
	for first := true; ; first = false {
		// 在快照前捕获 channel，覆盖信号发生在 channel 读取与快照之间的竞态。
		rebalanceCh, progressCh := a.currentRebalanceCh(), a.currentProgressCh()

		// 每轮重新快照：等待期间提交会推进 offsets；同代际 assignment 自愈（见 handleHeartbeat）仅比较 generation 查不出
		redeliverAfter := timeout
		expired := !first && (a.customWaiter && a.notifier == nil || time.Until(deadline) <= 0)
		if expired {
			redeliverAfter = 0
		} else if timeout <= 0 { // 第一轮不拉取
			redeliverAfter = math.MaxInt64
		}
		snap, err := a.pollSnapshot(pollCtx, redeliverAfter)
		if err != nil {
			return nil, err
		}
		if err := checkPollable(snap.State, a.config.GroupID); err != nil {
			if !first || !errors.As(err, new(*ErrRebalanceInProgress)) {
				return nil, err
			}
			a.pauseBeforeError(pollCtx, a.pollStart, timeout)
			return nil, cmp.Or(pollCtx.Err(), err)
		}
		if first {
			generation = snap.GenerationID
		} else if snap.GenerationID != generation {
			return nil, &ErrRebalanceInProgress{GroupID: a.config.GroupID}
		}
		if len(snap.Assignment) == 0 { // 消费者多于分区，或 Topic 尚未创建
			select {
			case <-time.After(time.Until(deadline)):
				return nil, nil
			case <-rebalanceCh:
				continue
			case <-pollCtx.Done():
				return nil, pollCtx.Err()
			}
		}

		// 已等满 timeout：拉取全部分区，未提交的消息会再次投递。
		// 快照通过后到 FetchBatch 之间存在极小窗口可能拉到刚被撤销分区的消息，
		// 与旧实现（fetch 后排队的 rebalance 同样在应用处理消息前执行）暴露等价，
		// at-least-once 语义下可接受
		if expired {
			messages, _, err := a.fetchMessages(pollCtx, snap)
			if refetch(err) {
				continue
			}
			if err == nil {
				a.recordDelivery(snap, messages)
			}
			return messages, err
		}

		// 直接拉取，省去一次检查。有分区可以重投时仍须检查：没有新消息时不能提前重投，否则它们可能正在处理；
		// 也不能在拉取时排除它们，否则其他分区一直有新消息时，失败的消息永远不会重投
		fetched := likely && len(snap.Redeliver) == 0
		if fetched {
			likely = false
			messages, fresh, err := a.fetchMessages(pollCtx, snap)
			if refetch(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if fresh {
				a.recordDelivery(snap, messages)
				return messages, nil
			}
		}

		// 已有可以立即投递的新消息时不等待，直接返回
		maxWait := time.Duration(math.MaxInt64)
		if timeout > 0 {
			pending, err := a.prepareWait(pollCtx, snap, fetched)
			if err != nil {
				return nil, err
			}
			if pending {
				fetchStart := time.Now()
				messages, fresh, err := a.fetchNotified(pollCtx, snap, rebalanceCh, min(time.Until(deadline), maxNotifiedFetchRetry-a.retried))
				if refetch(err) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if fresh {
					a.recordDelivery(snap, messages)
					return messages, nil
				}
				a.retried += time.Since(fetchStart)
				a.expectUntil = time.Now().Add(expectWatch)
			} else if n, ok := a.notifier.(interface{ UncommittedNotifiedAt() time.Time }); ok {
				// 消息在使用方的事务中写入，提交时不会再有通知，因此按递增的间隔检查一段时间
				if since := time.Since(n.UncommittedNotifiedAt()); since < uncommittedWatch {
					maxWait = max(since, 10*time.Millisecond)
				}
			}
			if time.Now().Before(a.expectUntil) {
				maxWait = min(maxWait, unnumberedRecheck)
			}
			// 不能只依赖通知：订阅正常时也可能收不到。例如 Redis Cluster 中另一个主节点故障而发布失败；
			// 主从切换后、旧主降级前，订阅仍在旧主上；重置失败后，通知一直被生产者合并掉
			if !a.customWaiter || a.notifier != nil {
				maxWait = min(maxWait, idleRecheck)
				// 使用方的事务结束时没有信号，因此按递增的间隔检查
				if a.awaitingTx(snap) {
					maxWait = min(maxWait, max(time.Since(snap.UnconfirmedAt)/4, 10*time.Millisecond))
				}
				// 未提交的消息累计等满 timeout 才重投。须跨多次 Poll 累计：期间可能因其他分区的消息而返回；
				// 若 ctx 的期限不大于 timeout，单次 Poll 永远等不满
				if left, ok := a.redeliverIn(snap, timeout); ok && left <= 0 {
					messages, _, err := a.fetchMessages(pollCtx, snap)
					if refetch(err) {
						continue
					}
					if err != nil {
						return nil, err
					}
					if len(messages) > 0 {
						a.recordDelivery(snap, messages)
						return messages, nil
					}
				} else if ok {
					maxWait = min(maxWait, left)
				}
			}
		}

		// 在调用者 goroutine 中等待（a.waiter 构造后不可变、a.stopCh 仅 close，线程安全）。
		// 未提交的消息全部提交后，该分区的新消息可以立即投递，因此提前结束等待
		if a.customWaiter && a.notifier == nil {
			progressCh = nil
		}
		wait := min(max(0, time.Until(deadline)), maxWait)
		waitStart := time.Now()
		if err := a.waitForNotification(pollCtx, wait, rebalanceCh, progressCh, func() (bool, error) {
			now, err := a.pollSnapshot(pollCtx, math.MaxInt64)
			// 部分提交后，其余的可能是更早投递的，应比原定的时间更早重新投递
			if left, ok := a.redeliverIn(now, timeout); ok && time.Since(waitStart)+left+10*time.Millisecond < wait {
				return true, err
			}
			return now.UnconfirmedAt.After(snap.UnconfirmedAt) && a.awaitingTx(now) || lo.SomeBy(snap.Assignment, func(p types.PartitionInfo) bool {
				_, before := a.uncommitted(snap, p)
				_, after := a.uncommitted(now, p)
				return before && !after
			}), err
		}); err != nil {
			return nil, err
		}
		if a.notifier != nil && time.Since(waitStart) < wait {
			// 收到通知说明有新消息，重新计算重试额度
			a.retried = 0
			a.expectUntil = time.Now().Add(expectWatch)
		}
	}
}

// SubscribeTopics 注册消费者要监听的 Topic 列表
// 必须在第一次调用 Poll 之前调用，同时触发消费者加入消费组并开始心跳
func (a *ConsumerActor) SubscribeTopics(topics ...string) {
	cmd := NewSubscribeCmd(topics)
	_, _ = sendCmd(a, cmd, cmd.ResultChan())
}

// Close 优雅关闭消费者，见 Consumer.Close
// 此方法是幂等的，多次调用是安全的
func (a *ConsumerActor) Close() {
	a.shutdown()
}

// CommitSync 同步提交所有当前分配分区的消费进度
// ctx 用于控制超时，因为提交涉及数据库操作
func (a *ConsumerActor) CommitSync(ctx context.Context) error {
	if a.inUserTx(ctx) {
		return a.commitInTx(ctx, nil, nil)
	}
	return a.commitAcknowledged(ctx)
}

// commitAcknowledged 提交已确认的全部位置
func (a *ConsumerActor) commitAcknowledged(ctx context.Context) error {
	cmd := NewPrepareCommitCmd(ctx, false, nil)
	pending, err := sendCmd(a, cmd, cmd.ResultChan())
	if err != nil {
		return err
	}
	return a.commit(ctx, ackedPositions(pending.Wanted))
}

// commit 提交 offsets，返回 nil 时均已写入数据库；分区已移走的忽略。
//
// 在调用者 goroutine 中写入，不占用主循环：进度行可能被使用方的事务锁住，而该事务又可能在等待主循环处理它的下一次提交。
// 被锁住的分区不影响其他分区，只由提交它的调用者等待，并且不占用连接
func (a *ConsumerActor) commit(ctx context.Context, offsets acked) error {
	count, deadline := a.commitCount.Load(), time.Now().Add(commitTimeout)
	for len(offsets) > 0 {
		retryAt, err := a.tryCommit(ctx, offsets, count)
		if err != nil || retryAt.IsZero() {
			return err
		}
		if time.Now().After(deadline) {
			return errProgressLocked
		}
		select {
		case <-time.After(time.Until(retryAt)):
		case <-ctx.Done():
			return ctx.Err()
		case <-a.stopCh:
			return context.Canceled
		}
	}
	return nil
}

// tryCommit 写入 offsets 及此前确认的其他位置。offsets 中有分区被锁住时，返回重试的时间。
// 同时只有一个在写入，其间到来的由下一个一并写入，因此轮到时可能已无需写入。count 为开始提交时的 commitCount
func (a *ConsumerActor) tryCommit(ctx context.Context, offsets acked, count int64) (retryAt time.Time, err error) {
	select {
	case <-a.commitPermit:
		defer func() { a.commitPermit <- struct{}{} }()
	case <-ctx.Done():
		return retryAt, ctx.Err()
	case <-a.stopCh:
		return retryAt, context.Canceled
	}
	if a.commitTimedOut > count { // 数据库无响应时，若排队的逐个等到超时，Close 也要等它们全部结束
		return retryAt, fmt.Errorf("batch commit offsets: %w", context.DeadlineExceeded)
	}
	prepare := NewPrepareCommitCmd(ctx, false, offsets)
	pending, err := sendCmd(a, prepare, prepare.ResultChan())
	if err != nil {
		return retryAt, err
	}
	for k := range offsets {
		if _, ok := pending.Wanted[k.PartitionInfo]; !ok { // 等待期间已由使用方的事务写入，此前的锁已释放
			delete(a.lockedProgress, k.PartitionInfo)
		}
	}
	if len(pending.Wanted) == 0 {
		return retryAt, nil
	}

	start, current := time.Now(), a.commitCount.Add(1)
	maps.DeleteFunc(pending.Offsets, func(p types.PartitionInfo, _ position) bool { return a.lockedProgress[p].retryAt.After(start) })
	if len(pending.Offsets) > 0 {
		commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
		defer cancel()
		skipped, err := a.progressRepo.Commit(commitCtx, a.config.GroupID, pending.GenerationID, pending.ServerID, offsetsOf(pending.Offsets), false)
		if errors.Is(err, consumerprogress.ErrLost) {
			a.commitFailing = 0
			failed := NewCommitFailedCmd(a.loopCtx, pending, nil)
			failed.Lost = true
			a.commitFailed(failed)
			return retryAt, fmt.Errorf("the messages will be redelivered: %w", err)
		}
		if err != nil {
			if ctx.Err() == nil {
				// 按累计的耗时判断：DSN 设置了 readTimeout 等时，驱动会先于 commitCtx 超时；而只是偶尔超时，不应使排队的也失败
				if a.commitFailing += time.Since(start); a.commitFailing >= commitTimeout {
					a.commitTimedOut = current
				}
			}
			return retryAt, fmt.Errorf("batch commit offsets: %w", err)
		}
		a.commitFailing = 0
		now := time.Now()
		for p := range pending.Offsets {
			if !skipped.Locked[p] {
				delete(a.lockedProgress, p)
				continue
			}
			l := a.lockedProgress[p]
			if start.Sub(l.retryAt) > lockedForgetAfter {
				l.since = start
			}
			l.retryAt = now.Add(lockedRetryDelay(now.Sub(l.since)))
			a.lockedProgress[p] = l
		}
		// 已写入，ctx 到期也须登记。不等待处理：之后的命令都排在它后面，而主循环可能正在等待数据库
		pending.Offsets = omit(omit(pending.Offsets, skipped.Locked), skipped.Stale)
		select {
		case a.cmdCh <- NewCommittedCmd(context.Background(), pending):
		case <-a.stopCh:
		}
		if len(skipped.Stale) > 0 {
			failed := NewCommitFailedCmd(a.loopCtx, pending, nil)
			failed.Stale = true
			a.commitFailed(failed)
		}
	}
	for p := range pending.Wanted {
		if l, ok := a.lockedProgress[p]; ok && (retryAt.IsZero() || l.retryAt.Before(retryAt)) {
			retryAt = l.retryAt
		}
	}
	return retryAt, nil
}

// commitMessages 确认 messages 并提交
func (a *ConsumerActor) commitMessages(ctx context.Context, messages []ConsumerMessage) error {
	offsets := ackedOf(messages)
	if a.inUserTx(ctx) {
		floors := make(map[types.PartitionInfo]int64)
		for k, first := range firstsOf(messages) {
			if k.delivery != nil {
				floors[k.PartitionInfo] = max(floors[k.PartitionInfo], k.floor(first))
				// 无论成败都登记。须在返回前、写入后：并行提交同一次投递的多批时，否则较晚的一批可能先执行，误以为较早的已回滚
				defer k.attempt(offsets[k])
			}
		}
		return a.commitInTx(ctx, offsets, floors)
	}
	cmd := NewUpdateOffsetsCmd(ctx, offsets, false)
	if _, err := sendCmd(a, cmd, cmd.ResultChan()); err != nil {
		return err
	}
	return a.commit(ctx, offsets)
}

// inUserTx 使用方的 DB 是否按 ctx 返回了事务
func (a *ConsumerActor) inUserTx(ctx context.Context) bool {
	return a.config.DB != nil && interfaces.InTransaction(a.config.DB.WithContext(ctx))
}

// commitInTx 在使用方的事务中提交；offsets 为 nil 时提交此前确认的全部位置。floors 见 delivery.floor。
// 事务结束后，由 pollSnapshot 根据数据库中的进度推进消费位置
func (a *ConsumerActor) commitInTx(ctx context.Context, offsets acked, floors map[types.PartitionInfo]int64) error {
	cmdCtx := ctx
	if offsets == nil {
		// ctx 已到期也须送达，否则已确认的位置会留到之后再提交，而使用方会因此回滚事务，消息会被越过
		cmdCtx = context.WithoutCancel(ctx)
	}
	cmd := NewPrepareCommitCmd(cmdCtx, true, offsets)
	cmd.Tx = interfaces.SQLTx(a.config.DB.WithContext(ctx))
	pending, err := sendCmd(a, cmd, cmd.ResultChan())
	if err != nil {
		return err
	}
	// 进度没有写入时必须报错，使业务一并回滚：消息还会投递，否则业务会重复执行
	if pending.Rejected != nil {
		return pending.Rejected
	}
	pending.Offsets = lo.MapValues(pending.Offsets, func(pos position, p types.PartitionInfo) position {
		pos.floor = max(pos.floor, floors[p])
		return pos
	})
	skipped, err := a.progressRepo.Commit(ctx, a.config.GroupID, pending.GenerationID, pending.ServerID, offsetsOf(pending.Offsets), true)
	if offsets == nil {
		offsets = ackedPositions(pending.Offsets)
	}
	failed := NewCommitFailedCmd(a.loopCtx, pending, offsets)
	switch {
	case errors.Is(err, consumerprogress.ErrLost):
		failed.Lost = true
		err = fmt.Errorf("the messages will be redelivered: %w", err)
	case err != nil:
		return fmt.Errorf("batch commit offsets: %w", err)
	case len(skipped.Stale) > 0:
		failed.Stale = true
		err = errPartitionRevoked
	case len(skipped.Advanced)+len(skipped.Repeated) > 0:
		failed.Repeated = lo.MapValues(lo.PickByKeys(pending.Offsets, lo.Keys(skipped.Repeated)), func(pos position, _ types.PartitionInfo) int64 { return pos.seq })
		err = errAdvanced
	case len(skipped.Undone) > 0:
		failed.Undone, err = true, errUndone
		for p := range skipped.Undone {
			if late := pending.Offsets[p].late; late != nil {
				failed.Undone, err = false, late
			}
		}
	default:
		return nil
	}
	a.commitFailed(failed)
	return err
}

// State 返回消费者当前的状态
func (a *ConsumerActor) State() ConsumerState {
	return a.getState(context.Background()).State
}

// getState 消费者已停止或 ctx 到期时，State 为 StateStopped
func (a *ConsumerActor) getState(ctx context.Context) GetStateResult {
	cmd := NewGetStateCmd(ctx)
	result, err := sendCmd(a, cmd, cmd.ResultChan())
	if err != nil {
		return GetStateResult{State: StateStopped}
	}
	return result
}

// ID 返回消费者 ID
func (a *ConsumerActor) ID() string {
	return a.id
}

// IsReady 如果消费者处于 Ready 状态且有分配的分区，返回 true
func (a *ConsumerActor) IsReady() bool {
	return a.getState(context.Background()).ready()
}

// Acknowledge 确认一批消息已经成功处理
// 这会将这批消息中最大的偏移量标记为准备提交
func (a *ConsumerActor) Acknowledge(messages ...ConsumerMessage) {
	for _, msg := range messages {
		if msg.Seq <= 0 {
			// 只有手工构造的消息才会没有 Seq；提交 0 会使进度回到起点，必须忽略
			a.logger().Warn("忽略没有 Seq 的消息确认", "topic", msg.Topic, "partition", msg.Partition, "id", msg.ID)
		}
	}
	offsets := ackedOf(messages)
	if len(offsets) == 0 {
		return
	}

	cmd := NewUpdateOffsetsCmd(context.Background(), offsets, true)
	_, _ = sendCmd(a, cmd, cmd.ResultChan())
}

func (a *ConsumerActor) logger() *slog.Logger {
	return logger.GetLogger().With("component", "consumer-actor")
}
