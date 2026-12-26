package dbmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.28.0"
	"go.opentelemetry.io/otel/trace"
)

type contextKey string

const (
	// contextKeyLogEnabled 用于在 context 中标记是否启用日志
	contextKeyLogEnabled contextKey = "dbmq.log_enabled"

	// producerNotifyScript 实现"智能通知合并"逻辑的Lua脚本
	// 只有当分区的通知状态键不存在时才返回需要发送通知，避免惊群效应
	//
	// 脚本只负责原子的"去重"判断，且只访问单个 key（KEYS[1]），规避 Redis Cluster 的 CROSSSLOT 限制。
	// PUBLISH 由 Go 侧在脚本返回 1 后调用；Cluster 会将其广播到所有节点。
	//
	// KEYS[1]: 状态键 (例如: "mq_notify_state:{topic:partition}")
	// ARGV[1]: 状态键的过期时间（毫秒）
	//
	// 返回值: 1表示获得通知权（需要 PUBLISH），0表示通知被合并（已有其他通知在处理中）
	producerNotifyScript = `
if redis.call("SET", KEYS[1], "notified", "NX", "PX", ARGV[1]) then
  return 1
else
  return 0
end
`
	maxKeyLength = 255 // 与 message_key 列一致。非严格 sql_mode 下，数据库会截断过长的 Key 而不报错

	defaultNotificationStateTTL = 60 * time.Second // 默认通知状态TTL
)

var (
	notifyScript = redis.NewScript(producerNotifyScript) // 预编译的Lua脚本
)

// WithLogEnabled 返回一个启用日志记录的 context
// 当使用此 context 调用 Send/SendBatch 时，会记录每条消息的调试日志；对消费不起作用
func WithLogEnabled(ctx context.Context) context.Context {
	return context.WithValue(ctx, contextKeyLogEnabled, true)
}

// IsLogEnabled 检查 context 中是否启用了日志
func IsLogEnabled(ctx context.Context) bool {
	if val := ctx.Value(contextKeyLogEnabled); val != nil {
		if enabled, ok := val.(bool); ok {
			return enabled
		}
	}
	return false
}

// Producer 消息生产者，线程安全，可以并发使用
// 负责将消息发送到指定的Topic和分区
type Producer struct {
	config             ProducerConfig        // 生产者配置
	redis              redis.UniversalClient // Redis连接（可选）
	topicMetadataCache sync.Map              // Topic元数据缓存，带TTL自动失效
	roundRobinCounters sync.Map              // 轮询分区计数器，map[string]*atomic.Uint32，用于线程安全的分区轮询
	topicRepo          topic.Repo            // Topic 仓储
	messageRepo        message.Repo          // 消息仓储
	notifying          sync.Map              // notifyTarget -> *atomic.Int64，请求发送通知的次数，0 表示没有在发送
}

// notifyTarget 通知的对象。uncommitted 表示消息在使用方的事务中写入，尚未提交
type notifyTarget struct {
	types.PartitionInfo
	uncommitted bool
}

type cachedTopicMetadata struct {
	topic     *topic.Topic
	expiresAt time.Time
}

// NewProducer 创建生产者。连接的是只读实例时返回 ErrReadOnly
func NewProducer(config ProducerConfig) (*Producer, error) {
	config.DB = interfaces.Plain(config.DB)
	if config.DB == nil {
		return nil, errors.New("ProducerConfig.DB is required")
	}
	if lo.IsNil(config.Redis) { // 可能是没有赋值的 *redis.Client 变量
		config.Redis = nil
	}
	if err := interfaces.CheckWritable(config.DB); err != nil {
		return nil, err
	}
	return &Producer{
		config:             config,
		redis:              config.Redis,
		topicMetadataCache: sync.Map{},
		roundRobinCounters: sync.Map{},
		topicRepo:          topicrepo.New(config.DB),
		messageRepo:        messagerepo.New(config.DB),
	}, nil
}

// MustNewProducer 同 NewProducer，出错时 panic
func MustNewProducer(config ProducerConfig) *Producer {
	p, err := NewProducer(config)
	if err != nil {
		panic(err)
	}
	return p
}

func (p *Producer) Send(ctx context.Context, msg ProducerMessage) (*SendResult, error) {
	results, err := p.SendBatch(ctx, msg)
	if err != nil {
		return nil, err
	}
	return &results[0], nil
}

func (p *Producer) SendBatch(ctx context.Context, messages ...ProducerMessage) ([]SendResult, error) {
	// 创建 OTEL span，使用标准语义约定
	tracer := otel.Tracer("dbmq.producer")

	// 收集所有涉及的 topic，用于 span 属性
	topics := lo.Uniq(lo.Map(messages, func(m ProducerMessage, _ int) string {
		return m.Topic
	}))

	ctx, span := tracer.Start(ctx, "send",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("dbmq"),
			semconv.MessagingOperationName("publish"),
			semconv.MessagingBatchMessageCount(len(messages)),
		),
	)
	defer span.End()

	// 如果只有一个 topic，添加到 span 属性
	if len(topics) == 1 {
		span.SetAttributes(semconv.MessagingDestinationName(topics[0]))
	}

	if len(messages) == 0 {
		return nil, nil
	}

	for i, msg := range messages {
		if msg.Topic == "" {
			err := fmt.Errorf("message at index %d: producer message and topic cannot be empty", i)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return nil, err
		}
		if !utf8.ValidString(msg.Key) || utf8.RuneCountInString(msg.Key) > maxKeyLength {
			err := fmt.Errorf("message at index %d: key must be valid UTF-8 of at most %d characters", i, maxKeyLength)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return nil, err
		}
		// 消息体原样存储，数据库不再校验 JSON；非 JSON 的消息体会导致无法回滚到旧版（JSON 列），仍予以拒绝
		if len(msg.Value) > 0 && !json.Valid(msg.Value) {
			err := fmt.Errorf("message at index %d: value must be empty or valid JSON", i)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return nil, err
		}
	}

	domainMessages, err := p.routeMessages(ctx, messages)
	if err == nil {
		err = p.messageRepo.CreateBatch(ctx, domainMessages)
	}
	if errors.Is(err, message.ErrTopicChanged) {
		// Topic 在缓存期内被删除或重建，按最新的元数据重试；已删除时返回 ErrUnknownTopicOrPartition
		for _, topicName := range topics {
			p.topicMetadataCache.Delete(topicName)
		}
		if domainMessages, err = p.routeMessages(ctx, messages); err == nil {
			err = p.messageRepo.CreateBatch(ctx, domainMessages)
		}
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, fmt.Errorf("failed to send messages: %w", err)
	}

	// 如果启用了日志记录，打印消息详情
	if IsLogEnabled(ctx) {
		for _, domainMsg := range domainMessages {
			p.logger().DebugContext(ctx, "producer.send",
				"topic", domainMsg.Topic,
				"partition", domainMsg.Partition,
				"key", domainMsg.MessageKey,
				"message_id", domainMsg.ID,
				"headers", domainMsg.Headers,
			)
		}
	}

	inTx := interfaces.InTransaction(p.config.DB.WithContext(ctx))
	p.sendBatchNotifications(context.Background(), lo.Map(domainMessages, func(m *message.Message, _ int) notifyTarget {
		return notifyTarget{PartitionInfo: m.PartitionInfo(), uncommitted: inTx}
	}))

	span.SetStatus(codes.Ok, "")

	return lo.Map(domainMessages, func(domainMsg *message.Message, index int) SendResult {
		return SendResult{
			Topic:     messages[index].Topic,
			Partition: domainMsg.Partition,
			Offset:    domainMsg.ID, // 使用数据库自动生成的ID作为offset
		}
	}), nil
}

// routeMessages 为每条消息选择分区并注入追踪上下文
func (p *Producer) routeMessages(ctx context.Context, messages []ProducerMessage) ([]*message.Message, error) {
	topicMetadataMap := make(map[string]*topic.Topic)
	for _, msg := range messages {
		if _, ok := topicMetadataMap[msg.Topic]; ok {
			continue
		}
		topicMeta, err := p.getTopicMetadata(ctx, msg.Topic)
		if err != nil {
			return nil, fmt.Errorf("failed to get metadata for topic %s: %w", msg.Topic, err)
		}
		topicMetadataMap[msg.Topic] = topicMeta
	}

	domainMessages := make([]*message.Message, 0, len(messages))
	currentTime := time.Now()
	propagator := propagation.TraceContext{} // 用于注入追踪上下文

	for _, msg := range messages {
		topicMeta := topicMetadataMap[msg.Topic]
		partitionCount := topicMeta.PartitionCount
		var partition uint
		if len(msg.Key) > 0 {
			partition = hashPartition(msg.Key, partitionCount)
		} else {
			partition = p.nextRoundRobinPartition(msg.Topic, partitionCount)
		}

		// 将追踪上下文注入到消息 Headers 的副本中：调用方可能在多个 goroutine 间共享该 map
		headers := make(map[string]string, len(msg.Headers)+len(propagator.Fields()))
		maps.Copy(headers, msg.Headers)
		propagator.Inject(ctx, propagation.MapCarrier(headers))

		domainMessages = append(domainMessages, &message.Message{
			Topic:      topicMeta.Name, // 数据库匹配 Topic 时不区分大小写，但通知的频道名区分，须与消费者一致
			Partition:  partition,
			MessageKey: msg.Key,
			Headers:    headers,
			Body:       msg.Value,
			CreatedAt:  currentTime,

			PartitionCount: partitionCount,
		})
	}
	return domainMessages, nil
}

// sendBatchNotifications 批量发送通知，去重相同的topic-partition组合。
// 每个分区同时只有一个 goroutine 在发送，避免 Redis 响应缓慢或挂起时随消息数量堆积
func (p *Producer) sendBatchNotifications(ctx context.Context, targets []notifyTarget) {
	if p.redis == nil || !p.config.NotificationEnabled {
		return
	}
	for _, target := range lo.Uniq(targets) {
		v, _ := p.notifying.LoadOrStore(target, new(atomic.Int64))
		requested := v.(*atomic.Int64)
		if requested.Add(1) > 1 {
			continue // 正在发送，完成后会再发送一次
		}
		go func() {
			for {
				n := requested.Load()
				p.sendNotification(ctx, target)
				if requested.CompareAndSwap(n, 0) {
					return
				}
			}
		}()
	}
}

// Flush 等待后台的通知发送完毕，用于发送后立即退出的进程（命令行工具、定时任务）。
// 消息在 Send 返回时已经写入，不调用 Flush 也不会丢失；但通知可能来不及发出，空闲的消费者最多晚 5 秒才能收到。
// 须在停止发送之后调用。通知发送失败时只记录日志，不返回错误
func (p *Producer) Flush(ctx context.Context) error {
	for {
		pending := false
		p.notifying.Range(func(_, requested any) bool {
			pending = requested.(*atomic.Int64).Load() > 0
			return !pending
		})
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// notifyFailedLogInterval 通知持续失败时，记录警告的最短间隔
const notifyFailedLogInterval = 10 * time.Second

// notifyFailedAt 上次记录警告的时间（Unix 纳秒）。各 Producer 共用：使用方可能为每个业务事务新建一个
var notifyFailedAt atomic.Int64

// notifyFailed 记录通知发送失败。消息已写入，只是送达较晚；Redis 失联期间每次发送都会失败，因此限制频率
func (p *Producer) notifyFailed(channel string, err error) {
	now := time.Now().UnixNano()
	if last := notifyFailedAt.Load(); now-last < int64(notifyFailedLogInterval) || !notifyFailedAt.CompareAndSwap(last, now) {
		return
	}
	p.logger().Warn("Redis 通知发送失败，空闲的消费者最多晚 5 秒收到新消息", "channel", channel, "error", err)
}

// sendNotification 发送智能通知到Redis
// 使用Lua脚本确保原子性，实现"智能通知合并"逻辑
func (p *Producer) sendNotification(ctx context.Context, target notifyTarget) {
	// 构造Redis键名。状态键使用 hash tag {topic:partition}，
	// 与通知频道 hash 到同一 slot，保证 Redis Cluster 下行为可控。
	stateKey := notifyStateKey(target.Topic, target.Partition)  // 状态键，用于防止重复通知
	channelKey := notifyChannel(target.Topic, target.Partition) // 通知频道

	if target.uncommitted {
		// 不参与合并：消费者此时查不到消息，会以为通知已处理完并继续等待；收到该内容后则会反复检查一段时间
		if err := p.redis.Publish(ctx, channelKey, notifyUncommitted).Err(); err != nil {
			p.notifyFailed(channelKey, err)
		}
		return
	}

	// 执行Lua脚本：仅做原子去重判断，只访问单个 key，规避 CROSSSLOT 限制
	res, err := notifyScript.Run(ctx, p.redis, []string{stateKey}, max(1, p.config.GetNotificationStateTTL().Milliseconds())).Result()
	if err != nil {
		// 记录错误但不影响消息发送操作
		// 通知失败不应该影响消息的可靠性
		p.notifyFailed(channelKey, err)
		return
	}

	// 脚本返回 1 表示获得通知权，由客户端正确路由 PUBLISH（集群下也能广播到订阅节点）
	if val, ok := res.(int64); ok && val == 1 {
		if err := p.redis.Publish(ctx, channelKey, notifyCommitted).Err(); err != nil {
			// PUBLISH 失败时主动删除状态键，避免 TTL 内后续生产者被"合并"掉，
			// 导致该分区实时通知在 TTL 窗口内静默丢失（正确性仍由 MySQL 轮询兜底）。
			if delErr := p.redis.Del(ctx, stateKey).Err(); delErr != nil {
				p.logger().Debug("[生产者通知] 回滚通知状态键失败", "stateKey", stateKey, "error", delErr)
			}
			p.notifyFailed(channelKey, err)
			return
		}
		p.logger().Debug("📢 [生产者通知] 成功发送通知到", "channel", channelKey)
	} else {
		p.logger().Debug("🔄 [生产者通知] 通知被合并（已有通知在处理中）", "channel", channelKey)
	}
}

// getTopicMetadata 获取Topic元数据，带内存缓存优化
// 缓存可以显著减少数据库查询，提高性能
func (p *Producer) getTopicMetadata(ctx context.Context, topicName string) (*topic.Topic, error) {
	// 首先检查缓存
	if entry, ok := p.topicMetadataCache.Load(topicName); ok {
		cached := entry.(*cachedTopicMetadata)
		if time.Now().Before(cached.expiresAt) {
			return cached.topic, nil
		}
		// 条目已过期，删除后重建
		p.topicMetadataCache.Delete(topicName)
	}

	// 缓存未命中，从数据库查询
	topics, err := p.topicRepo.FindByNames(ctx, []string{topicName})
	if err != nil {
		return nil, fmt.Errorf("failed to find topic '%s': %w", topicName, err)
	}
	if len(topics) == 0 {
		return nil, &ErrUnknownTopicOrPartition{Topic: topicName}
	}

	t := topics[0]
	if !strings.EqualFold(t.Name, topicName) {
		// 数据库比较名称时还会忽略尾部空格、重音等，而分配分区时只忽略大小写：订阅时也这样写的消费者收不到消息
		p.logger().Warn("Topic 名称与实际名称不一致，请改正", "topic", topicName, "actual", t.Name)
	}

	// 缓存查询结果并设置TTL
	p.topicMetadataCache.Store(topicName, &cachedTopicMetadata{
		topic:     t,
		expiresAt: time.Now().Add(p.config.GetTopicMetadataTTL()),
	})
	return t, nil
}

// nextRoundRobinPartition 使用轮询策略选择下一个分区
// 使用原子操作确保线程安全，每个Topic独立维护计数器
func (p *Producer) nextRoundRobinPartition(topic string, partitionCount uint) uint {
	if partitionCount <= 1 {
		return 0
	}
	// 获取或创建该Topic的计数器
	counter, ok := p.roundRobinCounters.Load(topic)
	if !ok {
		// 从随机的分区开始：在事务中发送时，使用方通常为每个事务创建一个 Producer，都从 0 开始会使消息集中到分区 0
		first := new(atomic.Uint32)
		first.Store(rand.Uint32N(uint32(partitionCount)))
		counter, _ = p.roundRobinCounters.LoadOrStore(topic, first)
	}
	// 原子性递增并取模，实现轮询
	newVal := counter.(*atomic.Uint32).Add(1)
	return uint(newVal-1) % partitionCount
}

// hashPartition 使用哈希算法选择分区
// 使用FNV-1a哈希算法，确保相同Key总是路由到同一分区，保证消息顺序
func hashPartition(key string, partitionCount uint) uint {
	if partitionCount == 0 {
		return 0
	}
	hasher := fnv.New64a() // FNV-1a哈希算法，速度快且分布均匀
	_, _ = hasher.Write([]byte(key))
	return uint(hasher.Sum64() % uint64(partitionCount))
}

func (p *Producer) logger() *slog.Logger {
	return logger.GetLogger().With("component", "producer")
}
