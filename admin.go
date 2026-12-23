package dbmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/db/migration"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

// AdminClient 管理客户端，用于Topic和分区的管理操作
type AdminClient struct {
	db repo.DB
}

// NewAdminClient 创建新的管理客户端实例
func NewAdminClient(db repo.DB) *AdminClient {
	return &AdminClient{
		db: interfaces.Plain(db),
	}
}

func (ac *AdminClient) InitDB() error {
	return migration.ApplySchemas(ac.db)
}

// InitLeaderLock 创建名为 lockTable 的选主锁表及其成员表（lockTable + "_members"），已存在时不做任何事。
// InitDB 已创建默认的 mq_coordinator_leader_lock；仅当 CoordinatorConfig.LockTable 使用其他表名时才需要调用
func (ac *AdminClient) InitLeaderLock(lockTable string) error {
	return migration.CreateLeaderLockTables(ac.db, lockTable)
}

// MigrateToSeq 将旧版（按消息 ID 消费）的数据库迁移为按 seq 消费。
// 必须在停止所有生产者、消费者和协调器后执行；force 跳过在线消费者检查。
func (ac *AdminClient) MigrateToSeq(ctx context.Context, force bool) error {
	return migration.MigrateToSeq(ctx, ac.db, force)
}

// RollbackFromSeq 回滚 MigrateToSeq，供退回旧版程序使用，同样必须停机执行。
func (ac *AdminClient) RollbackFromSeq(ctx context.Context, force bool) error {
	return migration.RollbackFromSeq(ctx, ac.db, force)
}

// CreateTopicIfNotExist 创建 Topic，已存在时视为成功。可由多个实例并发调用
func (ac *AdminClient) CreateTopicIfNotExist(ctx context.Context, req NewTopicRequest) error {
	err := ac.CreateTopic(ctx, req)
	if err != nil {
		var topicExistsErr *ErrTopicAlreadyExists
		if errors.As(err, &topicExistsErr) {
			return nil
		}
		return err
	}
	return nil
}

// CreateTopic 创建单个Topic
// 模仿Kafka AdminClient.CreateTopics的单Topic版本
func (ac *AdminClient) CreateTopic(ctx context.Context, req NewTopicRequest) error {
	result := ac.CreateTopics(ctx, []NewTopicRequest{req})
	if len(result.Results) > 0 && result.Results[0].Error != nil {
		return result.Results[0].Error
	}
	return nil
}

// CreateTopics 批量创建Topic
// 模仿Kafka AdminClient.CreateTopics的API设计
func (ac *AdminClient) CreateTopics(ctx context.Context, requests []NewTopicRequest) *CreateTopicsResult {
	result := &CreateTopicsResult{
		Results: make([]TopicResult, len(requests)),
	}

	for i, req := range requests {
		result.Results[i] = TopicResult{Name: req.Name}

		// 验证请求参数
		if err := ac.validateTopicRequest(ctx, req); err != nil {
			result.Results[i].Error = err
			continue
		}

		// 如果只是验证，跳过实际创建
		if req.ValidateOnly {
			continue
		}

		// 执行Topic创建
		if err := ac.createTopicInDB(ctx, req); err != nil {
			result.Results[i].Error = err
		}
	}

	return result
}

// ListTopics 列出所有Topic
func (ac *AdminClient) ListTopics(ctx context.Context) ([]string, error) {
	var topicNames []string
	err := ac.db.WithContext(ctx).Model(&topicrepo.TopicPO{}).Select("topic_name").Scan(&topicNames).Error
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}
	return topicNames, nil
}

// DescribeTopics 获取Topic详细信息
// 模仿Kafka AdminClient.DescribeTopics
func (ac *AdminClient) DescribeTopics(ctx context.Context, topicNames []string) (map[string]*TopicDescription, error) {
	if len(topicNames) == 0 {
		return make(map[string]*TopicDescription), nil
	}

	var topics []topicrepo.TopicPO
	err := ac.db.WithContext(ctx).Where("topic_name IN ?", topicNames).Find(&topics).Error
	if err != nil {
		return nil, fmt.Errorf("failed to describe topics: %w", err)
	}

	result := make(map[string]*TopicDescription)
	for _, topic := range topics {
		desc := &TopicDescription{
			Name:          topic.TopicName,
			NumPartitions: int(topic.PartitionCount),
			CreatedAt:     topic.CreatedAt,
		}
		// 解析配置
		var config TopicConfig
		if err := json.Unmarshal(topic.Configs, &config); err == nil {
			desc.Config = &config
		}
		result[topic.TopicName] = desc
	}

	// 检查是否有Topic不存在
	for _, name := range topicNames {
		if _, exists := result[name]; !exists {
			return nil, &ErrUnknownTopicOrPartition{
				Topic: name,
			}
		}
	}

	return result, nil
}

// DeleteTopics 删除Topic及其消息
// 模仿Kafka AdminClient.DeleteTopics
//
// 在线且仍订阅该 Topic 的消费组会保留消费进度：之后以相同名称重建时，它们从重建后的第一条消息开始消费；
// 若一并删除，latest 策略的消费组会跳过重建后、下次重新均衡之前的消息。其他消费组的进度随 Topic 删除。
//
// 不要用已开启事务的 DB 调用：会残留事务开始之后写入的消息
func (ac *AdminClient) DeleteTopics(ctx context.Context, topicNames []string) error {
	if len(topicNames) == 0 {
		return nil
	}

	for _, topicName := range topicNames {
		found, err := topicrepo.New(ac.db).FindByNames(ctx, []string{topicName})
		if err != nil {
			return fmt.Errorf("failed to find topic %s: %w", topicName, err)
		}
		if len(found) == 0 {
			return &ErrUnknownTopicOrPartition{Topic: topicName}
		}
	}
	// 消息先在多个小事务中删除；中途失败时 Topic 仍存在，可重新执行
	for _, topicName := range topicNames {
		if err := messagerepo.DeleteTopicMessages(ctx, ac.db, topicName); err != nil {
			return fmt.Errorf("failed to delete messages for topic %s: %w", topicName, err)
		}
	}

	// 按固定顺序加锁，避免同时删除同一批 Topic 时死锁
	topicNames = slices.Sorted(slices.Values(topicNames))
	deleteAll := func(tx *gorm.DB) error {
		// 先锁住 Topic，等待正在写入它的事务结束，并阻止新的写入，否则删除之后仍会有消息提交
		for _, topicName := range topicNames {
			var locked []string
			if err := tx.Raw("SELECT `topic_name` FROM "+topicrepo.TopicPO{}.TableName()+" WHERE `topic_name` = ? FOR UPDATE", topicName).Scan(&locked).Error; err != nil {
				return fmt.Errorf("failed to lock topic %s: %w", topicName, err)
			}
		}
		var online []heartbeatrepo.HeartbeatPO
		if err := tx.Where("`offline` = FALSE").Select("group_id", "subscribed_topics").Find(&online).Error; err != nil {
			return fmt.Errorf("failed to find subscribers: %w", err)
		}
		for _, topicName := range topicNames {
			// 1. 删除上一步之后新写入的消息
			if err := messagerepo.DeleteTopicRemainder(tx, topicName); err != nil {
				return fmt.Errorf("failed to delete messages for topic %s: %w", topicName, err)
			}

			// 2. 删除消费组偏移量，在线且仍订阅的除外。topic 没有索引，sql_safe_updates 会拒绝执行
			stmt, args := "DELETE /*+ SET_VAR(sql_safe_updates = 0) */ FROM "+consumerprogressrepo.ProgressPO{}.TableName()+" WHERE topic = ?", []any{topicName}
			if subscribers := lo.FilterMap(online, func(m heartbeatrepo.HeartbeatPO, _ int) (string, bool) {
				return m.GroupID, slices.ContainsFunc(m.SubscribedTopics, func(name string) bool { return strings.EqualFold(name, topicName) })
			}); len(subscribers) > 0 {
				stmt, args = stmt+" AND group_id NOT IN ?", append(args, lo.Uniq(subscribers))
			}
			if err := tx.Exec(stmt, args...).Error; err != nil {
				return fmt.Errorf("failed to delete offsets for topic %s: %w", topicName, err)
			}

			// 3. 删除Topic本身
			result := tx.Where("topic_name = ?", topicName).Delete(&topicrepo.TopicPO{})
			if result.Error != nil {
				return fmt.Errorf("failed to delete topic %s: %w", topicName, result.Error)
			}
			if result.RowsAffected == 0 {
				return &ErrUnknownTopicOrPartition{Topic: topicName}
			}
		}
		return nil
	}
	// 与正在写入的事务加锁顺序不同，可能死锁
	return interfaces.RetryDeadlock(func() error {
		return ac.db.WithContext(ctx).Transaction(deleteAll)
	})
}

// TopicDescription Topic描述信息
type TopicDescription struct {
	Name          string       `json:"name"`          // Topic名称
	NumPartitions int          `json:"numPartitions"` // 分区数量
	Config        *TopicConfig `json:"config"`        // Topic配置
	CreatedAt     time.Time    `json:"createdAt"`     // 创建时间
}

// validateTopicRequest 验证Topic创建请求
func (ac *AdminClient) validateTopicRequest(ctx context.Context, req NewTopicRequest) error {
	if req.Name == "" {
		return &ErrInvalidTopic{"topic name cannot be empty"}
	}

	if req.NumPartitions <= 0 {
		return &ErrInvalidTopic{fmt.Sprintf("number of partitions must be positive, got %d", req.NumPartitions)}
	}

	// 验证Topic名称格式（模仿Kafka的验证规则）
	if len(req.Name) > 255 {
		return &ErrInvalidTopic{"topic name is too long, max length is 255 bytes"}
	}

	if req.Config != nil && req.Config.CleanupPolicy != "" && req.Config.CleanupPolicy != "delete" {
		return &ErrInvalidTopic{fmt.Sprintf("unsupported cleanup policy %q, only \"delete\" is supported", req.Config.CleanupPolicy)}
	}

	// 检查Topic是否已存在
	var existing []string
	err := ac.db.WithContext(ctx).Model(&topicrepo.TopicPO{}).Where("topic_name = ?", req.Name).Pluck("topic_name", &existing).Error
	if err != nil {
		return fmt.Errorf("failed to check topic existence: %w", err)
	}
	if len(existing) > 0 {
		if !strings.EqualFold(existing[0], req.Name) { // 见 topicrepo.FindByNames
			return &ErrInvalidTopic{fmt.Sprintf("topic name %q conflicts with existing topic %q: the database treats them as equal", req.Name, existing[0])}
		}
		return &ErrTopicAlreadyExists{TopicName: req.Name}
	}
	if strings.TrimSpace(req.Name) != req.Name {
		return &ErrInvalidTopic{fmt.Sprintf("topic name %q must not start or end with spaces", req.Name)}
	}
	return nil
}

// createTopicInDB 在数据库中创建Topic
func (ac *AdminClient) createTopicInDB(ctx context.Context, req NewTopicRequest) error {
	topic := &topicrepo.TopicPO{
		TopicName:      req.Name,
		PartitionCount: uint(req.NumPartitions),
		Configs:        []byte("{}"),
		CreatedAt:      time.Now(),
	}
	if req.Config != nil {
		configBytes, err := json.Marshal(req.Config)
		if err != nil {
			return fmt.Errorf("failed to marshal topic config: %w", err)
		}
		topic.Configs = configBytes
	}
	if err := ac.db.WithContext(ctx).Create(topic).Error; err != nil {
		// 存在性检查之后，可能已有其他实例抢先创建
		if interfaces.IsDuplicateKey(err) {
			return &ErrTopicAlreadyExists{TopicName: req.Name}
		}
		return fmt.Errorf("failed to create topic '%s': %w", req.Name, err)
	}
	return nil
}
