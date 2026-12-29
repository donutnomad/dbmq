package dbmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
	"unicode/utf8"

	"github.com/donutnomad/dbmq/internal/domain/inbox"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/logger"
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

	maxKeyLength = 255 // 与 message_key 列一致。非严格 sql_mode 下，数据库会截断过长的 Key 而不报错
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

// Send 把消息写入收件箱（mq_inbox），由协调器转发到分区；没有协调器运行时仍可发送，协调器恢复后再转发。
// 要么全部发送，要么全部不发送。有 Topic 不存在时返回 ErrUnknownTopicOrPartition。
//
// db 为业务事务时，消息与业务数据一起提交或回滚；不需要事务时传入普通的连接。
// 返回 nil（在事务中发送的，还须该事务提交成功）后，消息不会丢失。
//
// 同一个 Key 的消息按发送的先后顺序消费。在不同事务中并发发送的，按执行 Send 而不是提交的先后：
// 需要与业务数据的修改顺序一致时，应先修改业务数据再发送，使后一个事务等待前一个提交。
//
// 在事务中发送时：
//   - 有语句报错时须回滚该事务，不能忽略后继续发送：死锁已使 MySQL 回滚整个事务，其后的消息会各自立即写入
//   - 发送后不要只回滚到保存点（如 gorm 的嵌套事务返回错误）而继续执行该事务：REPEATABLE READ 下，MySQL 会锁住收件箱的末尾，
//     使所有的发送停顿，直到该事务结束。无法避免时，该事务应使用 READ COMMITTED
//   - 若主机在提交前断电，该事务及其锁会保留到会话的 wait_timeout（默认 8 小时），期间对收件箱执行 DDL 会使所有发送排队，
//     须限制 DDL 的 lock_wait_timeout，也可缩短这些会话的 wait_timeout
func Send(ctx context.Context, db repo.DB, messages ...ProducerMessage) error {
	db = interfaces.Plain(db)
	if db == nil {
		return errors.New("db is required")
	}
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
		return nil
	}

	for i, msg := range messages {
		if msg.Topic == "" {
			err := fmt.Errorf("message at index %d: producer message and topic cannot be empty", i)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		if !utf8.ValidString(msg.Key) || utf8.RuneCountInString(msg.Key) > maxKeyLength {
			err := fmt.Errorf("message at index %d: key must be valid UTF-8 of at most %d characters", i, maxKeyLength)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		// 消息体原样存储，数据库不再校验 JSON；非 JSON 的消息体会导致无法回滚到旧版（JSON 列），仍予以拒绝
		if len(msg.Value) > 0 && !json.Valid(msg.Value) {
			err := fmt.Errorf("message at index %d: value must be empty or valid JSON", i)
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			return err
		}
	}

	now := time.Now()
	propagator := propagation.TraceContext{}
	err := inboxrepo.New(db).Add(ctx, lo.Map(messages, func(msg ProducerMessage, _ int) *message.Message {
		// 将追踪上下文注入到消息 Headers 的副本中：调用方可能在多个 goroutine 间共享该 map
		headers := make(map[string]string, len(msg.Headers)+len(propagator.Fields()))
		maps.Copy(headers, msg.Headers)
		propagator.Inject(ctx, propagation.MapCarrier(headers))
		return &message.Message{Topic: msg.Topic, MessageKey: msg.Key, Headers: headers, Body: msg.Value, CreatedAt: now}
	}))
	if errors.Is(err, inbox.ErrUnknownTopic) {
		err = unknownTopic(ctx, db, topics)
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("failed to send messages: %w", err)
	}

	// 如果启用了日志记录，打印消息详情
	if IsLogEnabled(ctx) {
		for _, msg := range messages {
			logger.GetLogger().With("component", "producer").DebugContext(ctx, "producer.send", "topic", msg.Topic, "key", msg.Key, "headers", msg.Headers)
		}
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

// unknownTopic 返回指明哪个 Topic 不存在的错误
func unknownTopic(ctx context.Context, db repo.DB, topics []string) error {
	for _, name := range topics {
		if found, err := topicrepo.New(db).Get(ctx, name); err == nil && found == nil {
			return &ErrUnknownTopicOrPartition{Topic: name}
		}
	}
	return &ErrUnknownTopicOrPartition{Topic: topics[0]}
}

// Producer 固定使用一个 DB 的 Send，可以并发使用
type Producer struct{ db repo.DB }

// NewProducer 创建生产者。连接的是只读实例时返回 ErrReadOnly
func NewProducer(config ProducerConfig) (*Producer, error) {
	db := interfaces.Plain(config.DB)
	if db == nil {
		return nil, errors.New("ProducerConfig.DB is required")
	}
	if err := interfaces.CheckWritable(db); err != nil {
		return nil, err
	}
	return &Producer{db: db}, nil
}

// MustNewProducer 同 NewProducer，出错时 panic
func MustNewProducer(config ProducerConfig) *Producer {
	p, err := NewProducer(config)
	if err != nil {
		panic(err)
	}
	return p
}

// Send 发送一条消息，见函数 Send
func (p *Producer) Send(ctx context.Context, msg ProducerMessage) (*SendResult, error) {
	if err := Send(ctx, p.db, msg); err != nil {
		return nil, err
	}
	return &SendResult{Topic: msg.Topic}, nil
}

// SendBatch 发送消息，见函数 Send
func (p *Producer) SendBatch(ctx context.Context, messages ...ProducerMessage) ([]SendResult, error) {
	if err := Send(ctx, p.db, messages...); err != nil || len(messages) == 0 {
		return nil, err
	}
	return lo.Map(messages, func(msg ProducerMessage, _ int) SendResult { return SendResult{Topic: msg.Topic} }), nil
}
