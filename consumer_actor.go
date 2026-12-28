package dbmq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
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
	offsetsToCommit map[types.PartitionInfo]int64 // 已确认而未写入数据库的位置
	revokedWarned   map[types.PartitionInfo]uint  // 上次提示忽略该分区的确认时的代际，见 acceptOffset
	committedSeqs   map[types.PartitionInfo]int64 // 已知写入数据库的位置；自动提交模式下，consumedSeqs 在写入之前就已前进
	startSeqs       map[types.PartitionInfo]int64 // 消费组登记各分区时的位置，登记随故障切换丢失时据此恢复
	serverID        string                        // 读取进度时所在的数据库实例，见 progressLost
	registered      bool                          // 是否已写入过心跳
	unassignedSince time.Time                     // 从何时起协调器一直没有处理本消费者，见 warnUnassigned
	epoch           int64                         // 从 1 开始，有投递过的消息作废时递增，见 invalidate
	validEpoch      map[types.PartitionInfo]int64 // 从哪个 epoch 起投递的消息有效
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
	commitPermit    chan struct{} // 见 commit
	commitCount     atomic.Int64  // 已开始的写入次数，在读取待提交的位置之前递增
	commitDone      int64         // 最近成功的是第几次写入，仅由持有 commitPermit 的 goroutine 访问
	commitFailing   time.Duration // 上次写入成功以来，失败的写入累计耗时，访问约束同上
	commitTimedOut  int64         // 数据库无响应时，最近失败的是第几次写入，访问约束同上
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

// deliveredState 记录分区最近一次投递的情况
type deliveredState struct {
	maxSeq int64 // 其中最大的 seq
	epoch  int64 // 投递时的 ConsumerActor.epoch
	at     time.Time
	clock  time.Duration // 投递时的 pollClock，见 redeliverIn
	again  bool          // 是重新投递，见 spaceOut
}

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
		offsetsToCommit: make(map[types.PartitionInfo]int64),
		epoch:           1,
		validEpoch:      make(map[types.PartitionInfo]int64),
		unread:          make(map[types.PartitionInfo]bool),
		revokedWarned:   make(map[types.PartitionInfo]uint),
		delivered:       make(map[types.PartitionInfo]deliveredState),
		committedSeqs:   make(map[types.PartitionInfo]int64),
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
		sendResult(c.Result(), a.handlePollSnapshot())
	case RebalanceCmd:
		sendResult(c.Result(), a.handleRebalance(c.context(), c.NewGeneration, c.NewPartitions))
	case CloseCmd:
		sendResult(c.Result(), a.handleClose())
	case GetStateCmd:
		sendResult(c.Result(), a.handleGetState())
	case SubscribeCmd:
		sendResult(c.Result(), a.handleSubscribe(c.Topics))
	case PrepareCommitCmd:
		sendResult(c.Result(), a.handlePrepareCommit())
	case CommittedCmd:
		sendResult(c.Result(), a.handleCommitted(c.PendingCommit))
	case ReloadCmd:
		sendResult(c.Result(), a.handleReload(c.context(), c.GenerationID, c.Epoch))
	case UpdateOffsetsCmd:
		sendResult(c.Result(), a.handleUpdateOffsets(c.Offsets))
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
			if err := a.commit(a.loopCtx); err != nil && a.loopCtx.Err() == nil {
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

// reload 使主循环重新读取消费进度，在发现数据库可能丢失了最近的事务时调用，参数为发现时的状态。
// 不等待处理：之后的命令都排在它后面
func (a *ConsumerActor) reload(generationID uint, epoch int64) {
	select {
	case a.cmdCh <- NewReloadCmd(a.loopCtx, generationID, epoch):
	case <-a.stopCh:
	}
}

func (a *ConsumerActor) handleReload(ctx context.Context, generationID uint, epoch int64) error {
	if generationID != a.generationID || epoch != a.epoch || !a.stateMachine.Is(StateReady) { // 其间已重新读取过
		return nil
	}
	err := a.doRebalance(ctx, a.generationID, a.assignment)
	if err != nil { // 由之后的心跳重试
		a.logger().Warn("重新读取消费进度失败", "error", err, "consumer-id", a.id)
	}
	return err
}

// invalidate 使这些分区此前投递的消息作废：确认时忽略，并立即重新投递
func (a *ConsumerActor) invalidate(partitions []types.PartitionInfo) {
	if len(partitions) == 0 {
		return
	}
	a.epoch++
	for _, p := range partitions {
		a.validEpoch[p] = a.epoch
	}
}

// handlePollSnapshot 返回 Poll 流程所需的状态快照（纯读，快速返回）
// Assignment 与 Offsets 在同一条命令内克隆，保证两者一致
func (a *ConsumerActor) handlePollSnapshot() PollSnapshotResult {
	return PollSnapshotResult{
		State:        a.stateMachine.Get(),
		GenerationID: a.generationID,
		Assignment:   slices.Clone(a.assignment),
		Offsets:      maps.Clone(a.consumedSeqs),
		Epoch:        a.epoch,
		ValidEpoch:   lo.PickByKeys(a.validEpoch, a.assignment),
		ServerID:     a.serverID,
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

func (a *ConsumerActor) pollSnapshot(ctx context.Context) (PollSnapshotResult, error) {
	cmd := NewPollSnapshotCmd(ctx)
	return sendCmd(a, cmd, cmd.ResultChan())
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

// uncommitted 返回分区最近一次投递的情况；其中的消息都已提交，或已作废时 ok 为 false。
// 重新均衡后不能使保留的分区全部作废：可能有消息正在另一个 goroutine 中处理
func (a *ConsumerActor) uncommitted(snap PollSnapshotResult, p types.PartitionInfo) (d deliveredState, ok bool) {
	d, ok = a.delivered[p]
	return d, ok && d.maxSeq > snap.Offsets[p] && d.epoch >= snap.ValidEpoch[p]
}

// redeliverIn 返回再等多久就应重投未提交的消息；没有未提交的消息时 ok 为 false。
//
// 只累计在 Poll 中的时间，不含使用方处理消息的耗时：处理一批的时间超过 timeout、又在另一个 goroutine 中提交时，
// 否则下一次 Poll 会赶在提交之前立即重投整批
func (a *ConsumerActor) redeliverIn(snap PollSnapshotResult, timeout time.Duration) (left time.Duration, ok bool) {
	for _, p := range snap.Assignment {
		if d, uncommitted := a.uncommitted(snap, p); uncommitted {
			if l := timeout - (a.pollClock() - d.clock); !ok || l < left {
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
		s := deliveredState{maxSeq: m.Seq, epoch: m.epoch, at: now, clock: clock}
		_, s.again = a.uncommitted(snap, p)
		a.delivered[p] = s
	}
}

// fetchMessages 在调用者 goroutine 中按快照批量拉取消息，fresh 表示其中有尚未投递过的消息。
//
// 每个分区总是从已提交的位置开始拉取，因此会再次投递未提交的消息。不能只投递其后的新消息：
// 使用方处理失败后不提交、继续 Poll，若随后提交了更新的消息，失败的消息就会被越过。
// 有未提交消息的分区，距上次投递不足 redeliverAfter 时整个跳过，避免新消息频繁到达时反复重投。
// 不能只累计在 Poll 中的时间（见 redeliverIn）：其他分区一直有新消息时，Poll 总是立即返回，失败的消息会永远不重投。
// 因此处理一批的时间超过 timeout 且异步提交时，若其他分区有新消息，整批仍可能在提交之前重投。
// 不要为此跳过上一次 Poll 刚返回的分区：处理慢时，失败的消息要多等一整批才能重试。
func (a *ConsumerActor) fetchMessages(ctx context.Context, snap PollSnapshotResult, redeliverAfter time.Duration) (messages []ConsumerMessage, fresh bool, err error) {
	fetchCtx, cancel := context.WithTimeout(ctx, a.config.GetPollFetchTimeout())
	defer cancel()

	requests := make([]message.FetchRequest, 0, len(snap.Assignment))
	for _, p := range snap.Assignment {
		if d, ok := a.uncommitted(snap, p); ok && time.Since(d.at) < redeliverAfter {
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
			a.reload(snap.GenerationID, snap.Epoch)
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
				d.clock = a.pollClock()
				a.delivered[p] = d
			}
		}
	}
	for _, m := range allMessages {
		d, ok := a.uncommitted(snap, types.PartitionInfo{Topic: m.Topic, Partition: m.Partition})
		fresh = fresh || !ok || m.Seq > d.maxSeq
	}
	if fresh {
		a.retried = 0
		a.expectUntil = time.Time{}
	}
	messages = new(ConsumerMessages).FromDomainMessages(allMessages)
	for i := range messages {
		messages[i].epoch = snap.Epoch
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
func (a *ConsumerActor) fetchNotified(ctx context.Context, snap PollSnapshotResult, rebalanceCh <-chan struct{}, redeliverAfter, retryFor time.Duration) (messages []ConsumerMessage, fresh bool, err error) {
	for _, delay := range notifiedFetchRetryDelays {
		messages, fresh, err = a.fetchMessages(ctx, snap, redeliverAfter)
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
	return a.fetchMessages(ctx, snap, redeliverAfter)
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
			snap, err := a.pollSnapshot(ctx)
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

// backlogHold 有积压的分区在投递之后多久以内，即使尚未提交，也不使 spaceOut 等待：多半很快就会提交。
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
		err := a.commitInLoop(ctx)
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
	progress, serverID, err := a.progressRepo.GetCommittedOffsets(ctx, a.config.GroupID, newPartitions)
	if err != nil {
		return fmt.Errorf("get committed offsets: %w", err)
	}
	record(progress)
	lost := a.progressLost(progress, serverID)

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
	if serverID != "" {
		a.serverID = serverID
	}
	regained := utils.Subtract(newPartitions, a.assignment)
	if lost {
		a.logger().Warn("数据库实例已变化或消费进度已回退，可能刚发生故障切换并丢失了最近的事务，数据库中的进度之后的消息将重新投递",
			"consumer-id", a.id, "group-id", a.config.GroupID, "old-server", oldServerID, "new-server", serverID)
		regained = newPartitions
		clear(a.offsetsToCommit)
	}
	a.invalidate(regained)

	// 清理被撤销分区的状态
	for _, p := range revokedPartitions {
		delete(a.offsetsToCommit, p)
		delete(a.consumedSeqs, p)
	}

	// 更新各分区的消费位置
	a.startSeqs = startSeqs
	a.committedSeqs = maps.Clone(offsets)
	maps.Copy(a.consumedSeqs, offsets)
	if a.config.EnableAutoCommit { // 已确认而未能写入的不再投递，留待之后写入
		for p, seq := range a.offsetsToCommit {
			a.consumedSeqs[p] = max(seq, a.consumedSeqs[p])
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
		if err := a.commitInLoop(context.Background()); err != nil {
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

const commitTimeout = 5 * time.Second // 提交进度的时限

// errInTransaction 在业务事务中提交进度。事务若没有提交成功，进度却已前进，消息就永久丢失
var errInTransaction = errors.New("consumer progress must be committed after the business transaction is committed, not inside it: otherwise the messages are lost if the transaction is rolled back")

// commitInLoop 在主循环中提交已确认的全部位置，只用于自动提交模式下的重新均衡与关闭
func (a *ConsumerActor) commitInLoop(ctx context.Context) error {
	pending := a.handlePrepareCommit()
	if len(pending.Offsets) == 0 {
		return nil
	}
	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	stale, err := a.progressRepo.Commit(commitCtx, a.config.GroupID, pending.GenerationID, pending.ServerID, pending.Offsets)
	if err != nil {
		return fmt.Errorf("batch commit offsets: %w", err)
	}
	pending.Offsets = lo.OmitByKeys(pending.Offsets, stale)
	a.handleCommitted(pending)
	return nil
}

// handlePrepareCommit 返回已确认而未写入数据库的位置
func (a *ConsumerActor) handlePrepareCommit() PendingCommit {
	offsets := lo.MapValues(a.offsetsToCommit, func(seq int64, p types.PartitionInfo) consumerprogress.Offset {
		known, ok := a.committedSeqs[p]
		if !ok {
			known = -1
		}
		return consumerprogress.Offset{Seq: seq, Known: known}
	})
	return PendingCommit{GenerationID: a.generationID, ServerID: a.serverID, Offsets: offsets, Epoch: a.epoch}
}

// handleCommitted 登记已写入数据库的位置
func (a *ConsumerActor) handleCommitted(c PendingCommit) struct{} {
	for p, o := range c.Offsets {
		// 写入期间已重新均衡的，保留的分区同样要登记，否则会等到重新投递后才知道已提交
		if !slices.Contains(a.assignment, p) || c.Epoch < a.validEpoch[p] {
			continue
		}
		a.consumedSeqs[p] = max(o.Seq, a.consumedSeqs[p])
		a.committedSeqs[p] = max(o.Seq, a.committedSeqs[p])
		if a.offsetsToCommit[p] <= o.Seq {
			delete(a.offsetsToCommit, p)
		}
	}
	a.signalProgress()
	return struct{}{}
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

// handleUpdateOffsets 处理对消息的确认
func (a *ConsumerActor) handleUpdateOffsets(offsets acked) struct{} {
	outdated := false
	for k, seq := range offsets {
		p := k.PartitionInfo
		if k.epoch != 0 && k.epoch < a.validEpoch[p] {
			outdated = true
			continue
		}
		if !a.acceptOffset(p, seq) {
			continue
		}
		a.offsetsToCommit[p] = max(seq, a.offsetsToCommit[p])
		if a.config.EnableAutoCommit {
			// 自动提交模式下确认即视为已消费，拉取位置立即前进，不等待后台提交
			a.consumedSeqs[p] = seq
		}
	}
	if outdated {
		a.logger().Warn("忽略已作废的消息确认，它们将重新投递", "consumer-id", a.id)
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
		expired := !first && (a.customWaiter && a.notifier == nil || time.Until(deadline) <= 0)
		snap, err := a.pollSnapshot(pollCtx)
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
			messages, _, err := a.fetchMessages(pollCtx, snap, 0)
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
		fetched := likely && !lo.SomeBy(snap.Assignment, func(p types.PartitionInfo) bool {
			d, ok := a.uncommitted(snap, p)
			return ok && time.Since(d.at) >= timeout
		})
		if fetched {
			likely = false
			messages, fresh, err := a.fetchMessages(pollCtx, snap, timeout)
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
				messages, fresh, err := a.fetchNotified(pollCtx, snap, rebalanceCh, timeout, min(time.Until(deadline), maxNotifiedFetchRetry-a.retried))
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
				// 未提交的消息累计等满 timeout 才重投。须跨多次 Poll 累计：期间可能因其他分区的消息而返回；
				// 若 ctx 的期限不大于 timeout，单次 Poll 永远等不满
				if left, ok := a.redeliverIn(snap, timeout); ok && left <= 0 {
					messages, _, err := a.fetchMessages(pollCtx, snap, timeout)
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
			now, err := a.pollSnapshot(pollCtx)
			return lo.SomeBy(snap.Assignment, func(p types.PartitionInfo) bool {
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

// CommitSync 同步提交已确认的消费进度，见 Consumer.CommitSync
func (a *ConsumerActor) CommitSync(ctx context.Context) error {
	if a.inUserTx(ctx) {
		return errInTransaction
	}
	return a.commit(ctx)
}

// commitMessages 确认 messages 并提交
func (a *ConsumerActor) commitMessages(ctx context.Context, messages []ConsumerMessage) error {
	if a.inUserTx(ctx) {
		return errInTransaction
	}
	cmd := NewUpdateOffsetsCmd(ctx, ackedOf(messages))
	if _, err := sendCmd(a, cmd, cmd.ResultChan()); err != nil {
		return err
	}
	return a.commit(ctx)
}

// inUserTx 使用方的 DB 是否按 ctx 返回了事务
func (a *ConsumerActor) inUserTx(ctx context.Context) bool {
	return a.config.DB != nil && interfaces.InTransaction(a.config.DB.WithContext(ctx))
}

// commit 提交已确认的全部位置，返回 nil 时均已写入数据库；分区已移走的忽略。
//
// 在调用者 goroutine 中写入，不占用主循环，以免数据库缓慢时耽误心跳。
// 同时只有一个在写入，其间确认的由下一个一并写入
func (a *ConsumerActor) commit(ctx context.Context) error {
	count := a.commitCount.Load()
	select {
	case <-a.commitPermit:
		defer func() { a.commitPermit <- struct{}{} }()
	case <-ctx.Done():
		return ctx.Err()
	case <-a.stopCh:
		return context.Canceled
	}
	if a.commitDone > count { // 已由排在前面的一并写入。再写入的话，并发提交时每次只会写入刚确认的几个分区，次数很多
		return nil
	}
	if a.commitTimedOut > count { // 数据库无响应时，若排队的逐个等到超时，Close 也要等它们全部结束
		return fmt.Errorf("batch commit offsets: %w", context.DeadlineExceeded)
	}
	start, current := time.Now(), a.commitCount.Add(1)
	cmd := NewPrepareCommitCmd(ctx)
	pending, err := sendCmd(a, cmd, cmd.ResultChan())
	if err != nil || len(pending.Offsets) == 0 {
		return err
	}

	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	stale, err := a.progressRepo.Commit(commitCtx, a.config.GroupID, pending.GenerationID, pending.ServerID, pending.Offsets)
	if errors.Is(err, consumerprogress.ErrLost) {
		a.commitFailing = 0
		a.reload(pending.GenerationID, pending.Epoch)
		return fmt.Errorf("the messages will be redelivered: %w", err)
	}
	if err != nil {
		if ctx.Err() == nil {
			// 按累计的耗时判断：DSN 设置了 readTimeout 等时，驱动会先于 commitCtx 超时；而只是偶尔超时，不应使排队的也失败
			if a.commitFailing += time.Since(start); a.commitFailing >= commitTimeout {
				a.commitTimedOut = current
			}
		}
		return fmt.Errorf("batch commit offsets: %w", err)
	}
	a.commitDone, a.commitFailing = current, 0
	// 已写入，ctx 到期也须登记。不等待处理：之后的命令都排在它后面，而主循环可能正在等待数据库
	pending.Offsets = lo.OmitByKeys(pending.Offsets, stale)
	select {
	case a.cmdCh <- NewCommittedCmd(context.Background(), pending):
	case <-a.stopCh:
	}
	return nil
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

	cmd := NewUpdateOffsetsCmd(context.Background(), offsets)
	_, _ = sendCmd(a, cmd, cmd.ResultChan())
}

func (a *ConsumerActor) logger() *slog.Logger {
	return logger.GetLogger().With("component", "consumer-actor")
}
