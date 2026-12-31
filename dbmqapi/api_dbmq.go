package dbmqapi

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/samber/lo"
)

// DBMQAPI DBMQ 专用 API
// @TAG(DBMQ)
type DBMQAPI interface {
	// GetStats 获取统计信息
	// @GET(/stats)
	GetStats(ctx context.Context) (DBMQStatsResp, error)
	// GetTopicMessages 获取 Topic 消息列表
	// @GET(/topics/{topicName}/messages)
	GetTopicMessages(ctx context.Context, topicName string, req GetTopicMessagesReq) (TopicMessagesResp, error)
	// GetPartitionStats 获取分区统计信息
	// @GET(/topics/{topicName}/partitions/{partitionId}/stats)
	GetPartitionStats(ctx context.Context, topicName string, partitionId string) (PartitionStats, error)
	// GetConsumerGroupExtended 获取单个消费组，与 /consumer-groups/{groupId} 相同
	// @GET(/consumer-groups/{groupId}/extended)
	GetConsumerGroupExtended(ctx context.Context, groupId string) (ConsumerGroupResp, error)
	// ResendMessages 重发消息
	// @POST(/messages/resend)
	ResendMessages(ctx context.Context, req ResendMessagesReq) (ResendMessagesResp, error)
}

type dbmqAPI struct {
	deps *Deps
}

func NewDBMQAPI(deps *Deps) DBMQAPI {
	return &dbmqAPI{deps: deps}
}

func (a *dbmqAPI) GetStats(ctx context.Context) (DBMQStatsResp, error) {
	metrics, err := a.deps.ClusterQuery.GetClusterMetrics(ctx)
	if err != nil {
		return DBMQStatsResp{}, err
	}
	return buildStats(metrics, a.deps.uptime()), nil
}

// parseTime 解析可选的 RFC3339 时间参数
func parseTime(name, value string) (*time.Time, error) {
	if value == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil || t.Year() <= 1 || t.Year() >= 9999 { // 转换时区后可能超出数据库支持的年份
		return nil, badRequest("%s must be an RFC3339 time: %q", name, value)
	}
	return &t, nil
}

func (a *dbmqAPI) GetTopicMessages(ctx context.Context, topicName string, req GetTopicMessagesReq) (TopicMessagesResp, error) {
	limit := req.Limit
	if limit <= 0 || limit > 500 {
		limit = 50
	}

	from, err := parseTime("from_time", req.FromTime)
	if err != nil {
		return TopicMessagesResp{}, err
	}
	to, err := parseTime("to_time", req.ToTime)
	if err != nil {
		return TopicMessagesResp{}, err
	}

	var partition *uint
	if req.Partition != "" {
		n, err := strconv.ParseUint(req.Partition, 10, 0)
		if err != nil {
			return TopicMessagesResp{}, badRequest("invalid partition: %q", req.Partition)
		}
		partition = lo.ToPtr(uint(n))
	}

	// 使用查询层搜索消息
	searchReq := query.MessageSearchRequest{
		Topic:     topicName,
		Partition: partition,
		Offset:    req.Offset,
		Limit:     limit,
		Search:    req.Search,
		FromTime:  from,
		ToTime:    to,
	}

	if err := a.deps.checkTopic(ctx, topicName, partition); err != nil {
		return TopicMessagesResp{}, err
	}
	result, err := a.deps.MessageQuery.Search(ctx, searchReq)
	if err != nil {
		return TopicMessagesResp{}, err
	}

	// 转换为 API 响应格式
	messageDTOs := make([]MessageDTO, len(result.Messages))
	for i, msg := range result.Messages {
		messageDTOs[i] = MessageDTO{
			ID:        msg.ID,
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.ID,
			Key:       msg.MessageKey,
			Value:     string(msg.Body),
			Timestamp: msg.CreatedAt.Format(time.RFC3339),
			Size:      len(msg.Body),
			Headers:   msg.Headers,
		}
	}

	return TopicMessagesResp{
		Topic:     topicName,
		Partition: req.Partition,
		Offset:    req.Offset,
		Limit:     limit,
		Search:    req.Search,
		Messages:  messageDTOs,
		Total:     result.Total,
	}, nil
}

func (a *dbmqAPI) GetPartitionStats(ctx context.Context, topicName string, partitionId string) (PartitionStats, error) {
	partition, err := strconv.ParseUint(partitionId, 10, 32)
	if err != nil {
		return PartitionStats{}, badRequest("invalid partition: %q", partitionId)
	}
	if err := a.deps.checkTopic(ctx, topicName, lo.ToPtr(uint(partition))); err != nil {
		return PartitionStats{}, err
	}
	stats, err := a.deps.TopicQuery.GetPartitionStats(ctx, topicName, uint(partition))
	if err != nil {
		return PartitionStats{}, err
	}
	return PartitionStats(*stats), nil
}

func (a *dbmqAPI) GetConsumerGroupExtended(ctx context.Context, groupId string) (ConsumerGroupResp, error) {
	return NewConsumerGroupAPI(a.deps).Get(ctx, groupId)
}

func (a *dbmqAPI) ResendMessages(ctx context.Context, req ResendMessagesReq) (ResendMessagesResp, error) {
	if len(req.Messages) == 0 {
		return ResendMessagesResp{}, badRequest("messages cannot be empty")
	}

	producer := a.deps.Producer
	if producer == nil { // 启动时连接的是只读实例，此后可能已经恢复
		var err error
		if producer, err = dbmq.NewProducer(dbmq.ProducerConfig{DB: a.deps.DB}); err != nil {
			return ResendMessagesResp{}, err
		}
	}

	resp := ResendMessagesResp{Results: make([]ResendResult, len(req.Messages))}
	for i, item := range req.Messages {
		resp.Results[i] = ResendResult{OriginalMessageID: item.MessageID, Success: true}
		if err := a.resend(ctx, producer, req, item); err != nil {
			resp.Results[i].Success, resp.Results[i].Error = false, lo.ToPtr(err.Error())
			resp.FailedCount++
			continue
		}
		resp.SuccessCount++
	}
	return resp, nil
}

// resend 重发一条消息
func (a *dbmqAPI) resend(ctx context.Context, producer *dbmq.Producer, req ResendMessagesReq, item ResendMessageItem) error {
	msg, err := a.deps.MessageQuery.GetByID(ctx, item.MessageID)
	if err != nil {
		return fmt.Errorf("failed to query message: %w", err)
	}
	if msg == nil || item.Topic != "" && !strings.EqualFold(item.Topic, msg.Topic) {
		return errors.New("message not found")
	}
	_, err = producer.Send(ctx, dbmq.ProducerMessage{
		Topic:   cmp.Or(lo.FromPtr(req.TargetTopic), msg.Topic),
		Key:     lo.FromPtrOr(item.Key, msg.MessageKey),
		Value:   msg.Body,
		Headers: lo.Assign(msg.Headers, req.OverrideHeaders),
	})
	return err
}
