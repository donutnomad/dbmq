package dbmq

import (
	"context"
	"slices"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.28.0"
	"go.opentelemetry.io/otel/trace"
)

// TopicConfig Topic配置结构，模仿Kafka的TopicConfig
type TopicConfig struct {
	RetentionMs    *int64 `json:"retention_ms,omitempty"`    // 消息保留时间（毫秒），优先于 RetentionHours。-1 表示永久保留；0 表示使用协调器的 DefaultRetentionAge
	RetentionHours *int   `json:"retention_hours,omitempty"` // 消息保留时间（小时），-1 与 0 的含义同上
	CleanupPolicy  string `json:"cleanup_policy,omitempty"`  // 清理策略，只支持 delete（默认）
}

// NewTopicRequest 创建Topic的请求结构
type NewTopicRequest struct {
	Name          string       // Topic名称
	NumPartitions int          // 分区数量，最多 100000
	Config        *TopicConfig // Topic配置（可选）
	ValidateOnly  bool         // 是否仅验证而不实际创建
}

// TopicResult Topic操作的结果
type TopicResult struct {
	Name  string // Topic名称
	Error error  // 操作错误（如果有）
}

// CreateTopicsResult 批量创建Topic的结果
type CreateTopicsResult struct {
	Results []TopicResult // 每个Topic的创建结果
}

// ProducerConfig 生产者配置结构
// 包含数据库连接、Redis连接和通知相关配置
type ProducerConfig struct {
	NotificationEnabled  bool          // 启用Redis实时通知优化. 这是一个"即发即忘"的操作，失败不影响消息发送
	NotificationStateTTL time.Duration // 设置Redis中通知状态键的过期时间, 默认60秒, 精度为毫秒
	TopicMetadataTTL     time.Duration // Topic 元数据缓存存活时间，默认30秒
	// DB 数据库连接，用于消息持久化。可以传入已开启的事务，使消息与业务数据一起提交；
	// 也可以传入按 ctx 返回事务的 DB（写法见 example_test.go 的 txDB），不必为每个事务新建 Producer。
	// 此时若主机在提交前断电，该事务及其锁会保留到会话的 wait_timeout（默认 8 小时），期间对消息表执行 DDL 会使所有收发排队，
	// 须限制 DDL 的 lock_wait_timeout，也可缩短这些会话的 wait_timeout。
	// 发送后不要只回滚到保存点（如 gorm 的嵌套事务返回错误）而继续执行该事务：REPEATABLE READ 下，MySQL 会锁住消息表的末尾，
	// 使所有生产者的发送停顿，直到该事务结束。无法避免时，该事务应使用 READ COMMITTED
	// 事务中有语句报错时须回滚该事务，不能忽略后继续发送：死锁已使 MySQL 回滚整个事务，其后的消息会各自立即写入。
	// DSN 的 readTimeout 与连接池的 SetConnMaxIdleTime 见 ConsumerConfig.DB
	DB repo.DB
	// Redis 用于实时通知（可选）的连接，支持单机、Sentinel、Cluster。不要使用 redis.Ring：分片全部宕机时它会 panic。
	// 不要关闭读超时（ReadTimeout 设为 -1）：Redis 主机挂起而连接没有断开时，发送通知会一直阻塞，恢复后该分区仍不再有通知，
	// 消息最多晚约 5 秒收到。
	// 频道名只含 Topic 与分区：多套部署共用一个 Redis（包括只是 db 编号不同）且 Topic 同名时，会互相唤醒对方的消费者，
	// 不影响收发，但会增加数据库的负载，应使用不同的 Redis 或 Topic 名称
	Redis redis.UniversalClient
}

func (c ProducerConfig) GetNotificationStateTTL() time.Duration {
	if c.NotificationStateTTL <= 0 {
		return defaultNotificationStateTTL
	}
	return c.NotificationStateTTL
}

func (c ProducerConfig) GetTopicMetadataTTL() time.Duration {
	if c.TopicMetadataTTL <= 0 {
		return 30 * time.Second
	}
	return c.TopicMetadataTTL
}

// ProducerMessage 生产者发送的消息结构（重复定义，为了保持兼容性）
type ProducerMessage struct {
	Topic   string            // 目标Topic名称
	Key     string            // 消息Key，用于分区路由，最长255个字符，必须是合法的 UTF-8
	Value   []byte            // 消息内容，必须是合法的 JSON 或为空；原样投递给消费者
	Headers map[string]string // 消息头，键值对格式，非法的 UTF-8 字节会被替换；发送时不会被修改
}

// SendResult 消息发送后返回的结果（重复定义，为了保持兼容性）
type SendResult struct {
	Topic     string // 消息所在的Topic
	Partition uint   // 消息所在的分区
	Offset    int64  // 消息的全局ID，与 ConsumerMessage.ID 一致，不要用来去重（见其说明）；不是消费位置（见 ConsumerMessage.Seq）
}

// ConsumeStrategy 消费策略枚举
type ConsumeStrategy int

const (
	// ConsumeFromEarliest 从最早的消息开始消费（偏移量0）
	ConsumeFromEarliest ConsumeStrategy = iota
	// ConsumeFromLatest 从最新的消息开始消费（跳过历史消息）
	// 起点是消费组首次分到该分区时的最新位置，订阅之后、分到分区之前（默认配置下最长约 13 秒）的消息也会跳过，
	// 包括订阅之后才创建的 Topic；不能接受时使用 ConsumeFromEarliest
	ConsumeFromLatest
)

// String 返回消费策略的字符串表示
func (s ConsumeStrategy) String() string {
	switch s {
	case ConsumeFromEarliest:
		return "earliest"
	case ConsumeFromLatest:
		return "latest"
	default:
		return "unknown"
	}
}

// ConsumerConfig 消费者配置结构
// 包含数据库连接、Redis连接、消费组设置和性能参数
type ConsumerConfig struct {
	// DB 数据库连接，用于消息拉取和偏移量提交。DSN 须设置 parseTime=true，否则消费者一直不会就绪。
	// 要使进度随业务事务一起提交，它的 WithContext 须返回 ctx 中的事务，见 Consumer.CommitMessages 及其示例；普通的 *gorm.DB 不会加入使用方的事务。
	// 在业务事务中提交进度时，连接池的上限须大于同时进行的业务事务数：全部连接都被事务占用时，
	// 事务等待消费者处理提交，消费者的心跳又在等待空闲连接，每次最长停顿 HeartbeatOperationTimeout。
	// 还应在 DSN 中设置 readTimeout（须长于最慢的语句）：事务的 COMMIT 不受 ctx 限制，数据库主机挂起时会一直等待，
	// 而心跳照常进行，分区不会移交，消费随之停住。同样应设置 wait_timeout（如 60，须长于业务事务中两条语句的间隔）：
	// 连接在事务中途静默断开时，数据库会把该事务及其行锁保留到 wait_timeout（默认 8 小时），重新投递的消息若写入相同的行，就一直等待锁而失败。
	// 连接池还应设置 SetConnMaxIdleTime（如 30 秒，须短于 wait_timeout）：切换主库或防火墙丢弃会话后，池中的旧连接可能全部没有应答，
	// 每条连接要等到超时才会丢弃，空闲连接越多恢复越慢，30 条约需 2 分钟。
	// 数据库 CPU 紧张时，可在 DSN 中设置 interpolateParams=true：每条语句少一次预处理的往返
	DB repo.DB
	// Redis 用于实时通知（可选）的连接，支持单机、Sentinel、Cluster。不要使用 redis.Ring，也不要关闭读超时（ReadTimeout 设为 -1），见 ProducerConfig.Redis
	Redis                     redis.UniversalClient
	GroupID                   string          // 消费组ID，同一消费组内的消费者共同消费Topic。各组的名称不能只有大小写、重音、尾部空格或表情不同：数据库会视为同一个
	ClientID                  string          // 用户自定义的稳定标识，组内必须唯一：相同的 ClientID 会被视为同一个消费者，各自消费全部分区。为空则自动生成
	NotificationEnabled       bool            // 是否启用Redis实时通知优化
	HeartbeatInterval         time.Duration   // 心跳间隔，用于向协调器报告存活状态，默认 3 秒。须明显小于协调器的 HeartbeatTimeout（如三分之一），否则成员会反复被判为离线，消费停摆
	HeartbeatOperationTimeout time.Duration   // 单次心跳数据库操作的超时时间
	Topics                    []string        // 不会自动订阅，须调用 SubscribeTopics
	PollFetchLimit            int             // 每次Poll操作从单个分区最多拉取的消息数，一次拉取的总字节数另有上限（见 message.Repo.FetchBatch）
	PollFetchTimeout          time.Duration   // Poll操作中数据库查询的超时时间，默认5秒；须足以传输最大的单条消息
	ConsumeStrategy           ConsumeStrategy // 消费策略，决定消费者首次注册时从哪里开始消费
	// 启用通知且没有积压时，两次投递的最小间隔，默认 50ms，负数表示不限制。每次投递都需要数条查询，消费组较多而每秒只有几十条消息时，
	// 它决定了数据库的负载。消息持续到达时，延迟最多增加这么多；两条消息的间隔比它长时没有影响。
	// 不超过 Poll 的 timeout：需要更长的间隔时，timeout 也须相应加长
	MinPollInterval time.Duration

	// 自动提交相关配置
	EnableAutoCommit   bool          // 是否在后台自动提交已 Acknowledge 的位置。与 Kafka 不同，只拉取而未 Acknowledge 的不会提交，见 Consumer.Acknowledge
	AutoCommitInterval time.Duration // 自动提交间隔，仅在EnableAutoCommit为true时有效
}

func (c ConsumerConfig) GetMinPollInterval() time.Duration {
	if c.MinPollInterval == 0 {
		return 50 * time.Millisecond
	}
	return c.MinPollInterval
}

func (c ConsumerConfig) GetHeartbeatInterval() time.Duration {
	if c.HeartbeatInterval <= 0 {
		return 3 * time.Second
	}
	return c.HeartbeatInterval
}

func (c ConsumerConfig) GetAutoCommitInterval() time.Duration {
	if c.AutoCommitInterval <= 0 {
		return 5 * time.Second
	}
	return c.AutoCommitInterval
}

func (c ConsumerConfig) GetHeartbeatOperationTimeout() time.Duration {
	if c.HeartbeatOperationTimeout <= 0 {
		return 5 * time.Second
	}
	return c.HeartbeatOperationTimeout
}

func (c ConsumerConfig) GetPollFetchTimeout() time.Duration {
	if c.PollFetchTimeout <= 0 {
		return 5 * time.Second
	}
	return c.PollFetchTimeout
}

func (c ConsumerConfig) GetPollFetchLimit() int {
	if c.PollFetchLimit <= 0 {
		return 100
	}
	return c.PollFetchLimit
}

// ConsumerMessage 消费者接收到的消息（重复定义，为了保持兼容性）
type ConsumerMessage struct {
	Topic     string // 消息所属的Topic
	Partition uint   // 消息所属的分区
	// ID 消息的 ID。异步复制的故障切换丢失了最近的消息时，它们的 ID 会分配给之后的消息，
	// 因此不要在库外按 ID 去重，否则可能误跳过新消息，应使用业务自己的主键
	ID int64
	// Seq 消费序号，决定消费顺序和提交位置；手工构造消息用于确认时必须填写。
	// 应尽量用 Poll 返回的消息确认：重新构造的（如经 JSON 传给其他进程再传回）无法得知属于哪次投递，
	// 消息已由其他投递处理过、或故障切换后才迟到的提交不会被识别，可能使业务重复执行，或越过需要重新投递的消息
	Seq       int64
	Key       string            // 消息Key
	Value     []byte            // 消息内容
	Headers   map[string]string // 消息头
	Timestamp time.Time         // 消息时间戳

	delivery *delivery // 手工构造的消息为 nil
}

func (c ConsumerMessage) PartitionInfo() types.PartitionInfo {
	return types.PartitionInfo{
		Topic:     c.Topic,
		Partition: c.Partition,
	}
}

// ExtractTracingContext 从消息 Headers 中提取追踪上下文并创建新的 context
// parentCtx: 父级 context（通常是当前请求的 context）
// 返回: 包含从消息中提取的追踪信息的新 context
func (c ConsumerMessage) ExtractTracingContext(parentCtx context.Context) context.Context {
	propagator := propagation.TraceContext{}
	return propagator.Extract(parentCtx, propagation.MapCarrier(c.Headers))
}

// StartConsumerSpan 创建一个消费者 span，并从消息 Headers 中提取追踪上下文作为链接
// 这是推荐的方式，符合 OpenTelemetry 消息消费的语义约定
// parentCtx: 父级 context
// spanName: span 名称，如果为空则使用 "process"
// 返回: 新的 context 和 span（调用者负责调用 span.End()）
func (c ConsumerMessage) StartConsumerSpan(parentCtx context.Context, spanName string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	if spanName == "" {
		spanName = "process"
	}

	tracer := otel.Tracer("dbmq.consumer")
	propagator := propagation.TraceContext{}

	// 从消息头提取生产者的 span context，作为 consumer span 的父级。
	// 以 parentCtx 为基底进行 Extract：若消息携带有效 traceparent，则 carrierCtx
	// 会带上生产者的 SpanContext，从而让 consumer span 与 producer span 处于同一条
	// trace（SigNoz 等 UI 默认按 trace-id 聚合展示父子树，这样才能看到串联）。
	carrierCtx := propagator.Extract(parentCtx, propagation.MapCarrier(c.Headers))
	parentSpanContext := trace.SpanContextFromContext(carrierCtx)

	// 同时保留一条 Span Link 指向生产者，符合 OpenTelemetry 消息消费语义约定，
	// 也便于多消费组 / 重复消费场景下追溯到同一条原始消息。
	var links []trace.Link
	if parentSpanContext.IsValid() {
		links = append(links, trace.Link{
			SpanContext: parentSpanContext,
		})
	}

	attributes = append(slices.Clone(attributes), // 调用方可能在多个 goroutine 间共用
		semconv.MessagingSystemKey.String("dbmq"),
		semconv.MessagingOperationName(spanName),
		semconv.MessagingDestinationName(c.Topic),
		attribute.Int64("messaging.message.id", c.ID),
		attribute.Int("messaging.destination.partition.id", int(c.Partition)),
	)

	// 以 carrierCtx 作为父级：consumer span 继承 producer 的 trace-id，
	// 在 SigNoz 中表现为 producer→consumer 的父子串联。
	ctx, span := tracer.Start(carrierCtx, spanName,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(links...),
		trace.WithAttributes(attributes...),
	)

	if c.Key != "" {
		span.SetAttributes(attribute.String("messaging.message.conversation_id", c.Key))
	}

	return ctx, span
}

type ConsumerMessages []ConsumerMessage

// StartBatchConsumerSpan 为批量消息创建一个消费者 span，使用 Span Links 链接所有消息的追踪上下文。
//
// 与单条消息的 StartConsumerSpan 不同，批量 span 刻意使用 Span Link 而非父子关系：
// 一个批次可能聚合来自多个生产者 / 多条不同 trace 的消息，无法同时成为多个 producer 的子 span。
// 因此这里 span 挂在调用方的 parentCtx 上（消费者自己的 trace），并对批内每条消息各建一条
// Link 指回其原始 producer span。这符合 OpenTelemetry 对批量消费的语义约定。
//
// 注意：SigNoz 等 UI 默认按 trace-id 展示父子树，批量 span 与各 producer 的关联通过 Link 体现，
// 需在支持 Span Link 的视图中查看。若需要严格的父子串联，请改用单条消息的 StartConsumerSpan。
//
// parentCtx: 父级 context（消费者侧）
// spanName: span 名称，如果为空则使用 "process_batch"
// 返回: 新的 context 和 span（调用者负责调用 span.End()）
func (messages ConsumerMessages) StartBatchConsumerSpan(parentCtx context.Context, spanName string) (context.Context, trace.Span) {
	if spanName == "" {
		spanName = "process_batch"
	}

	tracer := otel.Tracer("dbmq.consumer")
	propagator := propagation.TraceContext{}

	// 从所有消息头提取 span context 并创建 links
	var links []trace.Link
	topicSet := make(map[string]bool)

	for _, msg := range messages {
		carrierCtx := propagator.Extract(context.Background(), propagation.MapCarrier(msg.Headers))
		parentSpanContext := trace.SpanContextFromContext(carrierCtx)

		if parentSpanContext.IsValid() {
			links = append(links, trace.Link{
				SpanContext: parentSpanContext,
			})
		}

		topicSet[msg.Topic] = true
	}

	// 创建 span 属性
	attrs := []attribute.KeyValue{
		semconv.MessagingSystemKey.String("dbmq"),
		semconv.MessagingOperationName("process"),
		semconv.MessagingBatchMessageCount(len(messages)),
	}

	// 如果只有一个 topic，添加 destination name
	if len(topicSet) == 1 {
		for topic := range topicSet {
			attrs = append(attrs, semconv.MessagingDestinationName(topic))
		}
	}

	ctx, span := tracer.Start(parentCtx, spanName,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(links...),
		trace.WithAttributes(attrs...),
	)

	return ctx, span
}

func (*ConsumerMessages) FromDomainMessages(messages []*message.Message) ConsumerMessages {
	return lo.Map(messages, func(m *message.Message, index int) ConsumerMessage {
		return ConsumerMessage{
			Topic:     m.Topic,
			Partition: m.Partition,
			ID:        m.ID,
			Seq:       m.Seq,
			Value:     m.Body,
			Timestamp: m.CreatedAt,
			Headers:   m.Headers,
			Key:       m.MessageKey,
		}
	})
}
