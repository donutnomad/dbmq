package query

import "time"

// =============================================================================
// Topic DTOs
// =============================================================================

// TopicMetrics Topic 的统计
type TopicMetrics struct {
	TopicName      string
	PartitionCount int
	MessageCount   int64
	SizeBytes      int64
	CreatedAt      time.Time
	Partitions     []PartitionStats // 每个分区的明细，可能没有查询，见 GetAllTopicsMetrics
}

// PartitionStats 分区统计数据，没有消息时 FirstMessageID 与 LastMessageID 为 -1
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

// ConsumerGroupMetrics 消费组的成员与积压
type ConsumerGroupMetrics struct {
	GroupID       string
	State         string // 有在线成员时为 Active，否则为 Dead
	OnlineCount   int    // 在线成员数
	Members       []ConsumerMember
	Lag           int64
	PartitionLags []PartitionLagMetrics // 各分区的明细，可能没有查询，见 GetAllConsumerGroupsSummary
	GenerationID  int64
	UpdatedAt     time.Time // 最近一次重新均衡的时间
}

const (
	StatusOnline  = "online"
	StatusOffline = "offline" // 已主动下线
	StatusTimeout = "timeout" // 没有下线，但心跳已超时
)

// ConsumerMember 消费者
type ConsumerMember struct {
	GroupID          string
	ConsumerID       string
	GenerationID     int
	Status           string
	LastHeartbeat    time.Time
	OfflineAt        *time.Time
	SubscribedTopics []string
	Assignment       map[string][]int // 各 Topic 分配到的分区
}

// PartitionLagMetrics 消费组在一个分区的进度与积压
type PartitionLagMetrics struct {
	Topic                      string
	Partition                  int
	CurrentOffset              int64 // 没有进度时为 -1
	LatestOffset               int64
	Lag                        int64
	SubscriptionStartWatermark int64
	TotalMessageCount          int64
	FirstMessageID             int64
	LastMessageID              int64
	SizeBytes                  int64
	ConsumedMessages           int64
	ConsumedPercentage         float64
	Metadata                   string
	GenerationID               int       // 最后提交进度时的代际
	UpdatedAt                  time.Time // 没有进度时为零值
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
// Cluster DTOs
// =============================================================================

// ClusterMetrics 集群级别的统计
type ClusterMetrics struct {
	TopicCount     int
	PartitionCount int
	MessageCount   int64
	SizeBytes      int64 // 消息表的数据与索引大小
	ConsumerGroups int
	Pending        int64 // 收件箱中待转发的消息数，持续增长说明没有协调器在运行
}
