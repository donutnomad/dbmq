package dbmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/logger"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
)

// Consumer 代表一个消费者实例，属于某个消费组
// 消费者负责从分配的分区中拉取消息、处理消息、提交偏移量
// 支持自动重新均衡和故障恢复
//
// 内部实现基于 Actor 模型，所有状态修改都在单一 goroutine 中执行
type Consumer struct {
	config          ConsumerConfig        // 消费者配置
	redis           redis.UniversalClient // Redis连接（可选）
	fetchRetryDelay func(attempt int) time.Duration

	// Actor 实现
	actor *ConsumerActor
}

// ConsumerOption 定义 Consumer 的可选配置函数
type ConsumerOption func(*ConsumerActor)

// WithConsumerRepos 设置自定义的数据访问层实现
// 主要用于单元测试时注入 mock 实现
func WithConsumerRepos(heartbeatRepo heartbeat.Repo, progressRepo consumerprogress.Repo, messageRepo message.Repo) ConsumerOption {
	return func(a *ConsumerActor) {
		a.heartbeatRepo = heartbeatRepo
		a.progressRepo = progressRepo
		a.messageRepo = messageRepo
	}
}

// WithConsumerClock 设置自定义的时钟实现
// 主要用于单元测试时注入 FakeClock 以控制时间
func WithConsumerClock(clock Clock) ConsumerOption {
	return func(a *ConsumerActor) {
		a.clock = clock
	}
}

// WithConsumerNotifier 设置自定义的通知器实现
// 主要用于单元测试时注入 FakeNotifier
func WithConsumerNotifier(notifier Notifier) ConsumerOption {
	return func(a *ConsumerActor) {
		a.notifier = notifier
	}
}

// NewConsumer 创建一个新的消费者实例。连接的是只读实例时返回 ErrReadOnly
// 可选参数 opts 用于自定义配置，如注入自定义的 Repo 实现
func NewConsumer(config ConsumerConfig, opts ...ConsumerOption) (*Consumer, error) {
	if config.GroupID == "" { // 漏配的各个服务会共用同一个消费组，各收到一部分消息
		return nil, errors.New("ConsumerConfig.GroupID is required")
	}
	if s := config.ConsumeStrategy; s != ConsumeFromEarliest && s != ConsumeFromLatest {
		return nil, fmt.Errorf("invalid ConsumerConfig.ConsumeStrategy: %d", s)
	}
	config.DB = interfaces.Plain(config.DB)
	if err := interfaces.CheckWritable(config.DB); err != nil {
		return nil, err
	}

	if lo.IsNil(config.Redis) { // 可能是没有赋值的 *redis.Client 变量
		config.Redis = nil
	}

	config.AutoCommitInterval = config.GetAutoCommitInterval()

	// 创建 Actor，使用自定义配置
	actorOpts := make([]ConsumerActorOption, 0, len(opts)+2)

	// 默认设置
	if config.DB != nil {
		actorOpts = append(actorOpts,
			WithHeartbeatRepo(heartbeatrepo.New(config.DB)),
			WithProgressRepo(consumerprogressrepo.New(config.DB)),
			WithMessageRepo(messagerepo.New(config.DB)),
		)
	}
	if config.NotificationEnabled && config.Redis != nil {
		actorOpts = append(actorOpts, WithNotifier(NewRedisNotifier(config.Redis)))
	}

	// 将 ConsumerOption 转换为 ConsumerActorOption
	for _, opt := range opts {
		actorOpts = append(actorOpts, ConsumerActorOption(opt))
	}

	actor := NewConsumerActor(config, actorOpts...)
	if actor.heartbeatRepo == nil || actor.progressRepo == nil || actor.messageRepo == nil {
		return nil, errors.New("ConsumerConfig.DB is required")
	}

	consumer := &Consumer{
		config: config,
		redis:  config.Redis,
		actor:  actor,
	}

	// 启动 actor
	actor.Start()

	return consumer, nil
}

// SubscribeTopics 注册消费者要监听的Topic列表。再次调用会替换之前的列表，而不是追加
// 必须在第一次调用Poll之前调用, 同时触发消费者加入消费组并开始心跳
func (c *Consumer) SubscribeTopics(topics ...string) {
	c.actor.SubscribeTopics(slices.Clone(topics)...) // 调用方可能复用传入的切片
}

// Close 优雅关闭消费者，停止所有循环。自动提交模式下最后提交一次已 Acknowledge 的位置；
// 手动提交模式下不提交，已 Acknowledge 而没有调用 CommitSync 的消息会重新投递。
// Close 会等待已开始的 PollLoop onMessage 回调完成。
// 等待期间仍持有原有的分区，以免剩余的消息被两个消费者同时处理；因此回调不能永不返回，否则这些分区在进程退出前不会被其他消费者接管。
// onMessage 应取消 PollLoop context，由调用 PollLoop 的外层 goroutine 执行 Close。
func (c *Consumer) Close() {
	c.actor.Close()
}

// IsReady 如果消费者处于 Ready 状态且有分配的分区，返回true
func (c *Consumer) IsReady() bool {
	return c.actor.IsReady()
}

// ID 返回消费者唯一ID
func (c *Consumer) ID() string {
	return c.actor.ID()
}

// State 返回消费者当前的状态
func (c *Consumer) State() ConsumerState {
	return c.actor.State()
}

// IsAutoCommitEnabled 返回是否启用了自动提交
func (c *Consumer) IsAutoCommitEnabled() bool {
	return c.config.EnableAutoCommit
}

// GetLastAutoCommitTime 返回最后一次自动提交的时间
// 注意: Actor 模型下不再单独跟踪此时间，返回当前时间
func (c *Consumer) GetLastAutoCommitTime() time.Time {
	return time.Now()
}

// Acknowledge 确认一批消息，以及各分区在它们之前的消息，都已经成功处理。
// 处理失败的消息会随未确认的消息重新投递，但前提是没有确认同分区其后的消息：跳过失败的、继续确认后面的，失败的就不会再投递。
//
// 这会将这批消息中最大的 Seq 标记为准备提交
// 在自动提交模式下，后台循环会提交这些偏移量
// 在手动提交模式下，您仍需调用 CommitSync 来实际提交
func (c *Consumer) Acknowledge(messages ...ConsumerMessage) {
	c.actor.Acknowledge(messages...)
}

// CommitSync 同步提交已由 Acknowledge 确认的消费进度
// 只拉取而未确认的消息不会提交，会再次投递；没有已确认的消息时直接返回 nil
// 确认之后，同分区其后的消息又在事务中提交过的，进度随该事务写入：事务回滚后，本方法返回 nil 而没有写入，这些消息会重新投递
// 有分区的进度被其他事务锁住时，等待最多 5 秒后返回错误，其他分区的进度已写入
// ctx 用于控制超时，因为提交涉及数据库操作
//
// 在事务中应改用 CommitMessages。在事务中调用时，若有确认因分区移走、主库切换等被忽略，返回错误，应回滚该事务
func (c *Consumer) CommitSync(ctx context.Context) error {
	return c.actor.CommitSync(ctx)
}

// CommitMessage 确认并提交单条消息及同分区在它之前的消息，其余同 CommitMessages。
// 在事务中一起处理多次 Poll 返回的消息时，应改用 CommitMessages 并传入全部消息
func (c *Consumer) CommitMessage(ctx context.Context, msg ConsumerMessage) error {
	c.logger().Debug(fmt.Sprintf("🔍 [CommitMessage] Topic: %s, Partition: %d, ID: %d, Seq: %d",
		msg.Topic, msg.Partition, msg.ID, msg.Seq))
	return c.CommitMessages(ctx, msg)
}

// CommitMessages 确认并提交一批消息，以及各分区在它们之前的消息，可以包含多次 Poll 返回的。须由收到这些消息的 Consumer 提交。
// 同一分区的消息应按顺序提交：较晚的提交后，较早的即使处理失败也不会再投递，因此处理失败后不要继续提交同分区其后的消息。
// 在事务中，较晚的先提交后，较早的若不是同一次 Poll 返回的，或分区在其间移走，提交可能返回错误，而它们不会再投递，即永久丢失。
// 因此并行处理时应按分区拆分：每个分区的消息只由一个 goroutine 按顺序处理
//
// 分区已在重新均衡中移走时忽略并返回 nil：其消息会由新的持有者再次处理
// 所在的数据库实例变化（主库切换）或进度回退后的首次提交返回错误：最近的事务可能已丢失，尚未写入进度的消息会重新投递；
// 在重新投递之前再次提交这些消息，则忽略并返回 nil
//
// 其他情况下，返回 nil 表示这批消息的进度已写入。此前由 Acknowledge 确认的通常会一并写入，但不保证，需要时调用 CommitSync
//
// ctx 用于控制超时。ConsumerConfig.DB 按 ctx 返回事务时，进度随该事务提交；事务回滚后，消息会重新投递。
// 普通的 *gorm.DB 不会如此：即使在 db.Transaction 的回调中调用，进度也由另一个连接立即提交，此后业务事务若没有提交成功
// （如进程崩溃、连接断开），这些消息不会再投递，即永久丢失。写法见示例；否则应在业务事务提交之后再调用，此时业务可能重复执行，但不会丢失
//
// 事务结束之前，这些分区不再投递任何消息，因此不要在事务中等待 Poll 凑满一定数量的消息。
// 在事务中，上述忽略的情况，其中有消息已由其他投递处理的（重新均衡，或处理过慢而重新投递），以及同一次 Poll 返回的同分区较早的一批提交后没有生效的（如事务已回滚），
// 都返回错误，应回滚该事务，否则业务会重复执行或遗漏。数据库只能核对传入的消息，因此应传入该事务处理的全部消息，而不只是最后一条。
// 要跳过一直处理失败的消息，须单独成功提交它的进度，否则其后的消息不能提交。
// 事务中的业务语句报错时，也应回滚该事务，不能忽略后继续提交：死锁等错误已使 MySQL 回滚整个事务，其后的语句各自立即生效，
// 于是业务丢失，进度却已提交
// 尚未调用本方法、业务语句就报错的（如死锁），回滚后可以重试整个事务；本方法返回错误的，
// 不要重试同一批，应继续 Poll：同一次 Poll 返回的、这批消息所在分区的消息不能再提交，其中尚未处理的会立即重新投递；
// 只有其后的消息已提交、因而不会再投递的，仍可以提交
// 事务的 COMMIT 报错时（如连接断开）同样应继续 Poll：它可能已生效，只是没有收到应答。此时原样重试同一批，本方法会返回错误，
// 而同一次 Poll 返回的其余消息仍可以提交；但拆成几批、与其他消息合并，或其后的消息已提交时，无法识别，业务会重复执行
// 在事务中应使用本方法或 CommitMessage，不要用 Acknowledge 加 CommitSync：
// 自动提交模式下，消息确认后不会再次投递；手动提交模式下，无论调用 CommitSync 之前还是之后回滚，其后的一批仍能提交成功，回滚的消息会被越过
func (c *Consumer) CommitMessages(ctx context.Context, messages ...ConsumerMessage) error {
	for _, msg := range messages {
		if msg.Seq <= 0 {
			// 只有手工构造的消息才会没有 Seq。忽略并返回成功会使该消息反复投递而无从察觉
			return fmt.Errorf("commit message %d of %s-%d: Seq is required, pass the message returned by Poll", msg.ID, msg.Topic, msg.Partition)
		}
	}
	if len(messages) == 0 {
		return nil
	}
	return c.actor.commitMessages(ctx, messages)
}

func (c *Consumer) logger() *slog.Logger {
	return logger.GetLogger().With("component", "consumer")
}
