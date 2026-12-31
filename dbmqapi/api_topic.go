package dbmqapi

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/samber/lo"
)

// TopicAPI Topic 管理 API
// @TAG(Topic)
// @PREFIX(/topics)
type TopicAPI interface {
	// List 获取 Topic 列表
	// @GET(/)
	List(ctx context.Context, req GetTopicsReq) ([]TopicResp, error)
	// Get 获取单个 Topic
	// @GET(/{topicName})
	Get(ctx context.Context, topicName string) (TopicResp, error)
	// Create 创建 Topic
	// @POST(/)
	Create(ctx context.Context, req CreateTopicReq) (MessageResp, error)
	// Delete 删除 Topic
	// @DELETE(/{topicName})
	Delete(ctx context.Context, topicName string) (MessageResp, error)
	// GetMetrics 获取 Topic 指标
	// @GET(/{topicName}/metrics)
	GetMetrics(ctx context.Context, topicName string) (TopicResp, error)
	// ListConsumerGroups 获取消费此 Topic 的消费组列表
	// @GET(/{topicName}/consumer-groups)
	ListConsumerGroups(ctx context.Context, topicName string) ([]ConsumerGroupResp, error)
}

func NewTopicAPI(deps *Deps) TopicAPI {
	return &topicAPI{deps: deps}
}

type topicAPI struct {
	deps *Deps
}

func buildTopic(t query.TopicMetrics) TopicResp {
	return TopicResp{
		Name:           t.TopicName,
		PartitionCount: uint(t.PartitionCount),
		PartitionStats: lo.Map(t.Partitions, func(p query.PartitionStats, _ int) PartitionStats { return PartitionStats(p) }),
		MessageCount:   t.MessageCount,
		SizeBytes:      t.SizeBytes,
		CreatedAt:      t.CreatedAt.Format(time.RFC3339),
	}
}

func buildTopics(topics []query.TopicMetrics) []TopicResp {
	return lo.Map(topics, func(t query.TopicMetrics, _ int) TopicResp { return buildTopic(t) })
}

func (a *topicAPI) List(ctx context.Context, req GetTopicsReq) ([]TopicResp, error) {
	topics, err := a.deps.TopicQuery.GetAllTopicsMetrics(ctx, req.IncludePartitionStats)
	if err != nil {
		return nil, err
	}
	return buildTopics(topics), nil
}

func (a *topicAPI) Get(ctx context.Context, topicName string) (TopicResp, error) {
	topic, err := a.deps.TopicQuery.GetTopicMetrics(ctx, topicName)
	if err != nil {
		return TopicResp{}, err
	}
	return buildTopic(*topic), nil
}

func (a *topicAPI) Create(ctx context.Context, req CreateTopicReq) (MessageResp, error) {
	topicReq := dbmq.NewTopicRequest{
		Name:          req.Name,
		NumPartitions: int(req.NumPartitions),
	}
	if c := req.Config; c != nil && (c.RetentionMs != nil || c.RetentionHours != nil) {
		topicReq.Config = &dbmq.TopicConfig{RetentionMs: c.RetentionMs, RetentionHours: c.RetentionHours}
	}

	if err := a.deps.AdminClient.CreateTopic(ctx, topicReq); err != nil {
		return MessageResp{}, err
	}

	return MessageResp{
		Message: fmt.Sprintf("Topic %s created successfully", req.Name),
	}, nil
}

func (a *topicAPI) Delete(ctx context.Context, topicName string) (MessageResp, error) {
	groups, err := a.deps.ConsumerQuery.GetTopicSubscribers(ctx, topicName)
	if err != nil {
		return MessageResp{}, err
	}
	if len(groups) > 0 {
		return MessageResp{}, conflict("topic %s is used by consumer group %s (subscribed by online members, or offline with saved progress)", topicName, strings.Join(groups, ", "))
	}

	if err := a.deps.AdminClient.DeleteTopics(ctx, []string{topicName}); err != nil {
		return MessageResp{}, err
	}

	return MessageResp{
		Message: fmt.Sprintf("Topic %s deleted successfully", topicName),
	}, nil
}

func (a *topicAPI) GetMetrics(ctx context.Context, topicName string) (TopicResp, error) {
	return a.Get(ctx, topicName)
}

func (a *topicAPI) ListConsumerGroups(ctx context.Context, topicName string) ([]ConsumerGroupResp, error) {
	if err := a.deps.checkTopic(ctx, topicName, nil); err != nil {
		return nil, err
	}
	groups, err := a.deps.ConsumerQuery.GetConsumerGroupsByTopic(ctx, topicName)
	if err != nil {
		return nil, err
	}

	return buildConsumerGroups(groups, true), nil
}
