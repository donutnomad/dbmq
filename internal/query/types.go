package query

import "time"

// =============================================================================
// Cluster DTOs
// =============================================================================

// ClusterStats 集群统计数据
type ClusterStats struct {
	TopicCount      int       // Topic 总数
	PartitionCount  int       // 分区总数
	MessageCount    int64     // 消息总数
	ConsumerGroups  int       // 消费组数量
	ActiveConsumers int       // 活跃消费者数量
	Timestamp       time.Time // 统计时间戳
}

// BrokerStats Broker 统计数据
type BrokerStats struct {
	TopicCount     int   // Topic 数量
	PartitionCount int   // 分区数量
	MessageCount   int64 // 消息总数
}

type TableStats struct {
	EstimatedRows int64 `gorm:"column:estimated_rows"` // 估算行数
	TotalBytes    int64 `gorm:"column:total_bytes"`    // 数据和索引总大小
}

type TopicSummaryStats struct {
	TopicCount     int `gorm:"column:topic_count"`
	PartitionCount int `gorm:"column:partition_count"`
}

// =============================================================================
// Topic DTOs
// =============================================================================

// TopicStats Topic 统计数据
type TopicStats struct {
	TotalMessages int64            // 消息总数
	TotalSize     int64            // 存储总大小
	LatestOffset  int64            // 最新偏移量
	Partitions    []PartitionStats // 分区详情
}

// PartitionStats 分区统计数据
type PartitionStats struct {
	Partition      uint   // 分区号
	FirstMessageID int64  // 最早消息的 seq（与消费进度同一坐标系）
	LastMessageID  int64  // 最新消息的 seq
	MessageCount   int64  // 消息数量
	SizeBytes      int64  // 存储大小
	CreatedAt      string // 最早消息时间
	UpdatedAt      string // 最新消息时间
}

// =============================================================================
// Consumer Group DTOs
// =============================================================================

// PartitionLag 分区延迟信息
type PartitionLag struct {
	Topic                      string  // Topic 名称
	Partition                  uint    // 分区号
	CurrentOffset              int64   // 当前已提交偏移量
	LatestOffset               int64   // 最新消息偏移量
	Lag                        int64   // 延迟数量
	SubscriptionStartWatermark int64   // 订阅时的水位线
	TotalMessageCount          int64   // 分区总消息数
	ConsumedMessages           int64   // 已消费消息数
	RemainingMessages          int64   // 剩余消息数
	ConsumedPercentage         float64 // 消费进度百分比
	UpdatedAt                  int64   // 更新时间戳 (毫秒)
}

// ConsumerGroupExtended 消费组扩展信息
type ConsumerGroupExtended struct {
	GenerationID       int                      // 代际 ID
	LeaderID           string                   // Leader ID
	UpdatedAt          time.Time                // 更新时间
	Members            []ConsumerMemberExtended // 成员列表
	SubscribedProgress []SubscribedProgress     // 消费进度列表
}

// ConsumerMemberExtended 消费者成员扩展信息
type ConsumerMemberExtended struct {
	ConsumerID         string     `gorm:"column:consumer_id"`         // 消费者 ID
	GenerationID       int        `gorm:"column:generation_id"`       // 代际 ID
	SubscribedTopics   string     `gorm:"column:subscribed_topics"`   // 订阅的 Topic 列表 (JSON)
	AssignedPartitions string     `gorm:"column:assigned_partitions"` // 分配的分区 (JSON)
	Offline            bool       `gorm:"column:offline"`             // 是否离线
	LastHeartbeat      time.Time  `gorm:"column:last_heartbeat"`      // 最后心跳时间
	OfflineAt          *time.Time `gorm:"column:offline_at"`          // 离线时间
}

// SubscribedProgress 订阅的消费进度
type SubscribedProgress struct {
	Topic                      string    // Topic 名称
	Partition                  int       // 分区号
	CommittedOffset            int64     // 已提交偏移量
	GenerationID               int       // 代际 ID
	Metadata                   string    // 元数据
	UpdatedAt                  time.Time // 更新时间
	SubscriptionStartWatermark *int64    // 订阅时的水位线
}

// StaleProgressDTO 消费严重滞后的进度。
// 判定：进度行已消费过消息（last_consumed_seq >= 0），且分区有更新的消息，
// 已消费消息的 created_at 与分区最新消息 created_at 差 >= staleDays 天。
type StaleProgressDTO struct {
	GroupID           string    `json:"groupId"`
	Topic             string    `json:"topic"`
	Partition         uint      `json:"partition"`
	LastConsumedSeq   int64     `json:"lastConsumedMessageId"`
	ConsumedMsgAt     time.Time `json:"consumedMsgAt"`
	LatestMsgID       int64     `json:"latestMsgId"` // 最新消息的 seq
	LatestMsgAt       time.Time `json:"latestMsgAt"`
	StaleDays         int       `json:"staleDays"`
	LagCount          int64     `json:"lagCount"`
	ProgressUpdatedAt time.Time `json:"progressUpdatedAt"`
}

// DetachedProgressDTO 孤立残留进度。
// 判定：progress.group_id 在 mq_consumer_group_generations 中已不存在。
type DetachedProgressDTO struct {
	GroupID              string    `json:"groupId"`
	Topic                string    `json:"topic"`
	Partition            uint      `json:"partition"`
	LastConsumedSeq      int64     `json:"lastConsumedMessageId"`
	ProgressGenerationID uint      `json:"progressGenerationId"`
	ProgressUpdatedAt    time.Time `json:"progressUpdatedAt"`
	DetachedDays         int       `json:"detachedDays"`
}

// =============================================================================
// Message DTOs
// =============================================================================

// MessageSearchRequest 消息搜索请求
type MessageSearchRequest struct {
	Topic     string     // Topic 名称
	Partition *uint      // 分区号 (可选)
	FromTime  *time.Time // 开始时间 (可选)
	ToTime    *time.Time // 结束时间 (可选)
	Search    string     // 搜索关键字 (可选)
	Offset    int64      // 偏移量
	Limit     int        // 每页数量
}

// MessageSearchResult 消息搜索结果
type MessageSearchResult struct {
	Messages []MessageRecord // 消息列表
	Total    int64           // 总数
}

// MessageRecord 消息记录
type MessageRecord struct {
	ID         int64             // 消息 ID
	Topic      string            // Topic 名称
	Partition  uint              // 分区号
	MessageKey string            // 消息 Key
	Body       []byte            // 消息体
	Headers    map[string]string // 消息头
	CreatedAt  time.Time         // 创建时间
}

// =============================================================================
// Metrics DTOs (用于 MetricsClient 和 API 层)
// =============================================================================

// TopicMetrics Topic 监控指标 DTO
type TopicMetrics struct {
	TopicName      string                `json:"topicName"`
	PartitionCount int                   `json:"partitionCount"`
	MessageCount   int64                 `json:"messageCount"`
	LatestOffset   int64                 `json:"latestOffset"`
	SizeBytes      int64                 `json:"sizeBytes"`
	Partitions     []PartitionMetricsDTO `json:"partitions"`
	Config         map[string]string     `json:"config"`
	CreatedAt      time.Time             `json:"createdAt"`
}

// PartitionMetricsDTO 分区监控指标 DTO
type PartitionMetricsDTO struct {
	Partition      int   `json:"partition"`
	FirstMessageID int64 `json:"firstMessageId"`
	LatestOffset   int64 `json:"latestOffset"`
	MessageCount   int64 `json:"messageCount"`
	SizeBytes      int64 `json:"sizeBytes"`
}

// ConsumerGroupMetrics 消费组监控指标 DTO
type ConsumerGroupMetrics struct {
	GroupID        string                  `json:"groupId"`
	State          string                  `json:"state"`
	Members        []ConsumerMemberMetrics `json:"members"`
	Lag            int64                   `json:"lag"`
	PartitionLags  []PartitionLagMetrics   `json:"partitionLags"`
	LastHeartbeat  time.Time               `json:"lastHeartbeat"`
	GenerationID   int64                   `json:"generationId"`
	ProtocolType   string                  `json:"protocolType"`
	AssignedTopics []string                `json:"assignedTopics"`
}

// ConsumerMemberMetrics 消费者成员 DTO
type ConsumerMemberMetrics struct {
	ConsumerID       string          `json:"consumerId"`
	ClientID         string          `json:"clientId"`
	Host             string          `json:"host"`
	GenerationID     int             `json:"generationId"`
	Status           string          `json:"status"`
	LastHeartbeat    time.Time       `json:"lastHeartbeat"`
	SubscribedTopics []string        `json:"subscribedTopics"`
	Assignment       []PartitionInfo `json:"assignment"`
}

// ConsumerMetrics 所有消费者监控指标 DTO
type ConsumerMetrics struct {
	GroupID          string          `json:"groupId"`
	ConsumerID       string          `json:"consumerId"`
	ClientID         string          `json:"clientId"`
	Host             string          `json:"host"`
	GenerationID     int             `json:"generationId"`
	Offline          bool            `json:"offline"`
	Status           string          `json:"status"`
	LastHeartbeat    time.Time       `json:"lastHeartbeat"`
	OfflineAt        *time.Time      `json:"offlineAt,omitempty"`
	SubscribedTopics []string        `json:"subscribedTopics"`
	Assignment       []PartitionInfo `json:"assignment"`
}

// PartitionInfo 分区信息
type PartitionInfo struct {
	Topic     string `json:"topic"`
	Partition uint   `json:"partition"`
}

// PartitionLagMetrics 分区延迟 DTO
type PartitionLagMetrics struct {
	Topic                      string  `json:"topic"`
	Partition                  int     `json:"partition"`
	CurrentOffset              int64   `json:"currentOffset"`
	LatestOffset               int64   `json:"latestOffset"`
	Lag                        int64   `json:"lag"`
	SubscriptionStartWatermark int64   `json:"initialTopicWatermark"`
	TotalMessageCount          int64   `json:"totalMessageCount"`
	FirstMessageID             int64   `json:"firstMessageId"`
	LastMessageId              int64   `json:"lastMessageId"`
	SizeBytes                  int64   `json:"sizeBytes"`
	ConsumedMessages           int64   `json:"consumedMessages"`
	RemainingMessages          int64   `json:"remainingMessages"`
	ConsumedPercentage         float64 `json:"consumedPercentage"`
	UpdatedAt                  int64   `json:"updatedAt"`
}

// ProgressRecord 消费进度记录 DTO (替代返回 PO)
type ProgressRecord struct {
	Topic                      string
	Partition                  uint
	CommittedOffset            int64
	GenerationID               int
	Metadata                   string
	SubscriptionStartWatermark int64
	UpdatedAt                  time.Time
}

// ClusterMetrics 集群级别监控指标 DTO
type ClusterMetrics struct {
	ClusterID       string    `json:"clusterId"`
	BrokerCount     int       `json:"brokerCount"`
	TopicCount      int       `json:"topicCount"`
	PartitionCount  int       `json:"partitionCount"`
	MessageCount    int64     `json:"messageCount"`
	SizeBytes       int64     `json:"sizeBytes"` // 消息表的数据与索引大小
	ConsumerGroups  int       `json:"consumerGroups"`
	ActiveConsumers int       `json:"activeConsumers"`
	Timestamp       time.Time `json:"timestamp"`
}

// BrokerMetrics Broker 监控指标 DTO
type BrokerMetrics struct {
	BrokerID       int       `json:"brokerId"`
	Host           string    `json:"host"`
	Port           int       `json:"port"`
	IsController   bool      `json:"isController"`
	TopicCount     int       `json:"topicCount"`
	PartitionCount int       `json:"partitionCount"`
	MessageCount   int64     `json:"messageCount"`
	Uptime         int64     `json:"uptime"`
	Version        string    `json:"version"`
	LastUpdated    time.Time `json:"lastUpdated"`
}
