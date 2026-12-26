package dbmqapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/samber/lo"
)

// defaultHeartbeatTimeout 心跳超时时间，用于判断消费者在线状态。
const defaultHeartbeatTimeout = 30 * time.Second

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
	// GetConsumerGroupExtended 获取消费组扩展信息
	// @GET(/consumer-groups/{groupId}/extended)
	GetConsumerGroupExtended(ctx context.Context, groupId string) (ConsumerGroupExtendedResp, error)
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

func buildStatsFromSummary(topicStats *query.TopicSummaryStats, consumerGroupCount int, messageTableStats *query.TableStats, uptime int64) DBMQStatsResp {
	var topicCount int
	var partitionCount int
	if topicStats != nil {
		topicCount = topicStats.TopicCount
		partitionCount = topicStats.PartitionCount
	}

	var totalMessages int64
	var totalSizeBytes int64
	if messageTableStats != nil {
		totalMessages = messageTableStats.EstimatedRows
		totalSizeBytes = messageTableStats.TotalBytes
	}

	return DBMQStatsResp{
		Cluster: ClusterMetricsResp{
			TopicCount:         topicCount,
			PartitionCount:     partitionCount,
			ConsumerGroupCount: consumerGroupCount,
			TotalMessages:      totalMessages,
			TotalSizeBytes:     totalSizeBytes,
		},
		Broker: BrokerResp{
			BrokerID: 0,
			Host:     "localhost",
			Port:     9092,
			Version:  dbmq.Version(),
			Uptime:   fmt.Sprintf("%ds", uptime),
		},
		System: SystemInfoResp{
			Uptime:  float64(uptime),
			Version: dbmq.Version(),
		},
	}
}

func (a *dbmqAPI) GetStats(ctx context.Context) (DBMQStatsResp, error) {
	topicStats, err := a.deps.ClusterQuery.GetTopicSummaryStats(ctx)
	if err != nil {
		return DBMQStatsResp{}, err
	}

	consumerGroupCount, err := a.deps.ClusterQuery.GetConsumerGroupCount(ctx)
	if err != nil {
		return DBMQStatsResp{}, err
	}

	messageTableStats, err := a.deps.ClusterQuery.GetMessageTableStats(ctx)
	if err != nil {
		return DBMQStatsResp{}, err
	}

	var uptime int64
	if a.deps.StartTime != nil {
		uptime = time.Now().Unix() - a.deps.StartTime()
	}

	return buildStatsFromSummary(topicStats, consumerGroupCount, messageTableStats, uptime), nil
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
	return PartitionStats{
		Partition:      stats.Partition,
		FirstMessageID: stats.FirstMessageID,
		LastMessageID:  stats.LastMessageID,
		MessageCount:   stats.MessageCount,
		SizeBytes:      stats.SizeBytes,
		CreatedAt:      stats.CreatedAt,
		UpdatedAt:      stats.UpdatedAt,
	}, nil
}

func (a *dbmqAPI) GetConsumerGroupExtended(ctx context.Context, groupId string) (ConsumerGroupExtendedResp, error) {
	if err := a.deps.checkGroup(ctx, groupId); err != nil {
		return ConsumerGroupExtendedResp{}, err
	}
	group, err := a.deps.ConsumerQuery.GetConsumerGroupMetrics(ctx, groupId)
	if err != nil {
		return ConsumerGroupExtendedResp{}, err
	}

	// 使用查询层获取消费组扩展信息
	extended, err := a.deps.ConsumerQuery.GetConsumerGroupExtended(ctx, groupId)
	if err != nil {
		return ConsumerGroupExtendedResp{}, err
	}

	enhancedMembers := make([]ConsumerMemberDTO, 0, len(extended.Members))

	for _, detail := range extended.Members {
		memberDTO := ConsumerMemberDTO{
			MemberID:      detail.ConsumerID,
			ClientID:      detail.ConsumerID,
			Host:          "unknown",
			GenerationID:  detail.GenerationID,
			Offline:       detail.Offline,
			LastHeartbeat: detail.LastHeartbeat.Format(time.RFC3339),
			Assignment:    make(map[string][]int),
		}

		if detail.OfflineAt != nil {
			offlineAt := detail.OfflineAt.Format(time.RFC3339)
			memberDTO.OfflineAt = &offlineAt
		}

		if detail.SubscribedTopics != "" {
			var subscribedTopics []string
			if err := json.Unmarshal([]byte(detail.SubscribedTopics), &subscribedTopics); err == nil {
				memberDTO.SubscribedTopics = subscribedTopics
			}
		}

		if detail.AssignedPartitions != "" {
			var partitionInfoArray []map[string]any
			if err := json.Unmarshal([]byte(detail.AssignedPartitions), &partitionInfoArray); err == nil {
				for _, partitionInfo := range partitionInfoArray {
					if topic, ok := partitionInfo["Topic"].(string); ok {
						if partition, ok := partitionInfo["Partition"].(float64); ok {
							memberDTO.Assignment[topic] = append(memberDTO.Assignment[topic], int(partition))
						}
					}
				}
			}
		}

		isTimeout := time.Since(detail.LastHeartbeat) > defaultHeartbeatTimeout
		if detail.Offline {
			memberDTO.Status = "offline"
		} else if isTimeout {
			memberDTO.Status = "timeout"
		} else {
			memberDTO.Status = "online"
		}

		enhancedMembers = append(enhancedMembers, memberDTO)
	}

	enhancedLags := make([]PartitionLagExt, 0, len(group.PartitionLags))
	for _, lag := range group.PartitionLags {
		lagExt := PartitionLagExt{
			Topic:              lag.Topic,
			Partition:          lag.Partition,
			CurrentOffset:      lag.CurrentOffset,
			LatestOffset:       lag.LatestOffset,
			Lag:                lag.Lag,
			FirstMessageID:     lag.FirstMessageID,
			LastMessageID:      lag.LastMessageId,
			TotalMessageCount:  lag.TotalMessageCount,
			PartitionSizeBytes: lag.SizeBytes,
			ConsumedMessages:   lag.ConsumedMessages,
			RemainingMessages:  lag.RemainingMessages,
			ConsumedPercentage: lag.ConsumedPercentage,
		}

		// 从查询层获取的 progress 中查找对应的元数据
		for _, progress := range extended.SubscribedProgress {
			if progress.Topic == lag.Topic && progress.Partition == lag.Partition {
				lagExt.Metadata = progress.Metadata
				lagExt.UpdatedAt = progress.UpdatedAt.Format(time.RFC3339)
				lagExt.GenerationID = progress.GenerationID
				if progress.SubscriptionStartWatermark != nil {
					lagExt.InitialTopicWatermark = progress.SubscriptionStartWatermark
				}
				break
			}
		}

		enhancedLags = append(enhancedLags, lagExt)
	}

	return ConsumerGroupExtendedResp{
		Members:       enhancedMembers,
		PartitionLags: enhancedLags,
		GenerationID:  extended.GenerationID,
		LastActivity:  extended.UpdatedAt.Format(time.RFC3339),
		Coordinator:   "coordinator",
	}, nil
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

	results := make([]ResendResult, 0, len(req.Messages))
	successCount := 0
	failedCount := 0

	// 逐个获取并重发消息
	for _, msgItem := range req.Messages {
		result := ResendResult{
			OriginalMessageID: msgItem.MessageID,
			Success:           false,
		}

		// 通过查询层按消息 ID 查找单条消息
		originalMsg, err := a.deps.MessageQuery.GetByID(ctx, msgItem.MessageID)
		if err != nil {
			errMsg := fmt.Sprintf("failed to query message: %v", err)
			result.Error = &errMsg
			results = append(results, result)
			failedCount++
			continue
		}

		if originalMsg == nil || msgItem.Topic != "" && !strings.EqualFold(msgItem.Topic, originalMsg.Topic) {
			errMsg := "message not found"
			result.Error = &errMsg
			results = append(results, result)
			failedCount++
			continue
		}

		// 构建重发消息
		targetTopic := originalMsg.Topic
		if req.TargetTopic != nil && *req.TargetTopic != "" {
			targetTopic = *req.TargetTopic
		}

		key := originalMsg.MessageKey
		if msgItem.Key != nil {
			key = *msgItem.Key
		}

		// 合并 Headers
		headers := make(map[string]string)
		for k, v := range originalMsg.Headers {
			headers[k] = v
		}
		for k, v := range req.OverrideHeaders {
			headers[k] = v
		}

		// 发送消息
		sendResult, err := producer.Send(ctx, dbmq.ProducerMessage{
			Topic:   targetTopic,
			Key:     key,
			Value:   originalMsg.Body,
			Headers: headers,
		})

		if err != nil {
			errMsg := err.Error()
			result.Error = &errMsg
			results = append(results, result)
			failedCount++
			continue
		}

		// 成功
		result.Success = true
		newOffset := sendResult.Offset
		result.NewMessageID = &newOffset
		result.NewOffset = &newOffset
		results = append(results, result)
		successCount++
	}

	return ResendMessagesResp{
		SuccessCount: successCount,
		FailedCount:  failedCount,
		Results:      results,
	}, nil
}
