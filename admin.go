package dbmq

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/db/migration"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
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

// InitDB 创建缺少的表、列与索引。连接的是只读实例时返回 ErrReadOnly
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
	for _, name := range topicNames {
		// 名称的比较与数据库一致，不区分大小写；区分大小写的库中可能同时有仅大小写不同的 Topic，优先取完全相同的
		topic, exists := lo.Find(topics, func(t topicrepo.TopicPO) bool { return t.TopicName == name })
		if !exists {
			topic, exists = lo.Find(topics, func(t topicrepo.TopicPO) bool { return strings.EqualFold(t.TopicName, name) })
		}
		if !exists {
			return nil, &ErrUnknownTopicOrPartition{Topic: name}
		}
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
		result[name] = desc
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

	names := make([]string, 0, len(topicNames)) // 实际的名称
	for _, topicName := range topicNames {
		found, err := topicrepo.New(ac.db).Get(ctx, topicName)
		if err != nil {
			return fmt.Errorf("failed to find topic %s: %w", topicName, err)
		}
		if found == nil || !strings.EqualFold(found.Name, topicName) { // 数据库视为相同的其他名称，不能误删
			return &ErrUnknownTopicOrPartition{Topic: topicName}
		}
		names = append(names, found.Name)
	}
	// 去重，并按固定顺序加锁，避免同时删除同一批 Topic 时死锁
	slices.Sort(names)
	topicNames = slices.Compact(names)
	// 消息先在多个小事务中删除；中途失败时 Topic 仍存在，可重新执行
	// 期间可能仍有写入，因此重复几遍，使留给最后一个事务的消息很少：它持有锁，会阻塞这些 Topic 的写入。
	// 写入比删除快时，每遍都比上一遍多，继续重复只会使剩余更多
	for previous := int64(math.MaxInt64); ; {
		var deleted int64
		for _, topicName := range topicNames {
			pending, err := inboxrepo.DeleteTopic(ac.db.WithContext(ctx), topicName)
			if err != nil {
				return fmt.Errorf("failed to delete inbox messages for topic %s: %w", topicName, err)
			}
			n, err := messagerepo.DeleteTopicMessages(ctx, ac.db, topicName)
			if err != nil {
				return fmt.Errorf("failed to delete messages for topic %s: %w", topicName, err)
			}
			deleted += pending + n
		}
		if deleted < 1000 || deleted >= previous {
			break
		}
		previous = deleted
	}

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
			// 1. 删除上一步之后新写入的消息。先删收件箱，见 inboxrepo.DeleteTopic
			if _, err := inboxrepo.DeleteTopic(tx, topicName); err != nil {
				return fmt.Errorf("failed to delete inbox messages for topic %s: %w", topicName, err)
			}
			if err := messagerepo.DeleteTopicRemainder(tx, topicName); err != nil {
				return fmt.Errorf("failed to delete messages for topic %s: %w", topicName, err)
			}

			// 2. 删除消费组偏移量，在线且仍订阅的除外
			subscribers := lo.FilterMap(online, func(m heartbeatrepo.HeartbeatPO, _ int) (string, bool) {
				return m.GroupID, slices.ContainsFunc(m.SubscribedTopics, func(name string) bool { return strings.EqualFold(name, topicName) })
			})
			if err := consumerprogressrepo.DeleteTopic(tx, topicName, lo.Uniq(subscribers)); err != nil {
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
	db := ac.db.WithContext(ctx)
	return interfaces.RetryDeadlock(db, func() error {
		return db.Transaction(deleteAll, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	})
}

// TopicDescription Topic描述信息
type TopicDescription struct {
	Name          string       `json:"name"`          // Topic名称
	NumPartitions int          `json:"numPartitions"` // 分区数量
	Config        *TopicConfig `json:"config"`        // Topic配置
	CreatedAt     time.Time    `json:"createdAt"`     // 创建时间
}

// maxPartitions 防止误填：协调器清理消息、管理接口统计时，占用的内存与分区数成正比，误填一个极大的数字会使所有协调器内存耗尽
const maxPartitions = 100_000

// validateTopicRequest 验证Topic创建请求
func (ac *AdminClient) validateTopicRequest(ctx context.Context, req NewTopicRequest) error {
	if req.Name == "" {
		return &ErrInvalidTopic{"topic name cannot be empty"}
	}

	if req.NumPartitions <= 0 {
		return &ErrInvalidTopic{fmt.Sprintf("number of partitions must be positive, got %d", req.NumPartitions)}
	}
	if req.NumPartitions > maxPartitions {
		return &ErrInvalidTopic{fmt.Sprintf("too many partitions: %d, at most %d are allowed", req.NumPartitions, maxPartitions)}
	}

	// 验证Topic名称格式（模仿Kafka的验证规则）
	if len(req.Name) > 255 {
		return &ErrInvalidTopic{"topic name is too long, max length is 255 bytes"}
	}

	if req.Config != nil && req.Config.CleanupPolicy != "" && req.Config.CleanupPolicy != "delete" {
		return &ErrInvalidTopic{fmt.Sprintf("unsupported cleanup policy %q, only \"delete\" is supported", req.Config.CleanupPolicy)}
	}

	// 检查Topic是否已存在
	var similar []struct {
		TopicName string
		Same      bool // 数据库是否视为同一个
	}
	err := ac.db.WithContext(ctx).Raw("SELECT topic_name, topic_name = ? AS same FROM "+topicrepo.TopicPO{}.TableName()+
		" WHERE topic_name = ? OR LOWER(topic_name) = LOWER(?)", req.Name, req.Name, req.Name).Scan(&similar).Error
	if err != nil {
		return fmt.Errorf("failed to check topic existence: %w", err)
	}
	for _, t := range similar {
		if !t.Same || !strings.EqualFold(t.TopicName, req.Name) {
			continue
		}
		if db := ac.db.WithContext(ctx); interfaces.InTransaction(db) {
			// 事务的快照可能较旧，Topic 在此之后已被删除
			var current []string
			if err := db.Raw("SELECT topic_name FROM "+topicrepo.TopicPO{}.TableName()+" WHERE topic_name = ? FOR SHARE", req.Name).Scan(&current).Error; err != nil {
				return fmt.Errorf("failed to check topic existence: %w", err)
			}
			if len(current) == 0 {
				return nil
			}
		}
		return &ErrTopicAlreadyExists{TopicName: req.Name}
	}
	if len(similar) > 0 {
		// 分配分区时只忽略大小写，数据库则取决于排序规则。两者对名称是否相同的判断不一致时，消息会无人消费，或投递给另一个 Topic 的消费者
		return &ErrInvalidTopic{fmt.Sprintf("topic name %q is too similar to existing topic %q", req.Name, similar[0].TopicName)}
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
	db := ac.db.WithContext(ctx)
	create := func() error {
		// 先于 Topic 写入，否则消费者可能在此之前分到新增的分区。不用事务：中途失败只会多出几行进度，没有影响
		if err := consumerprogressrepo.FillPartitions(db, topic.TopicName, topic.PartitionCount); err != nil {
			return err
		}
		return db.Create(topic).Error
	}
	if err := interfaces.RetryDeadlock(db, create); err != nil {
		// 存在性检查之后，可能已有其他实例抢先创建
		if interfaces.IsDuplicateKey(err) {
			return &ErrTopicAlreadyExists{TopicName: req.Name}
		}
		return fmt.Errorf("failed to create topic '%s': %w", req.Name, err)
	}
	return nil
}
