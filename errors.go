package dbmq

import (
	"fmt"

	"github.com/donutnomad/dbmq/internal/interfaces"
)

// ErrReadOnly 启动时发现连接的是只读实例，如误用了从库或读写分离的地址。计划内切换主库期间也会短暂如此，稍后重试即可
var ErrReadOnly = interfaces.ErrReadOnly

// ErrRebalanceInProgress 尚未分到分区或正在重新均衡时，由 Poll 返回。每次启动后、协调器分配分区之前都会如此。
// 继续调用 Poll 即可，不要关闭后重建消费者：重建后须重新等待分配，反复重建会一直分不到分区
type ErrRebalanceInProgress struct {
	GroupID string // 正在进行重新均衡的消费组ID
}

func (e *ErrRebalanceInProgress) Error() string {
	return fmt.Sprintf("rebalance in progress for group %s: waiting for partition assignment (SubscribeTopics must be called first), keep calling Poll", e.GroupID)
}

// ErrUnknownTopicOrPartition 当操作针对不存在的Topic或分区时返回此错误
// 这通常表示配置错误或Topic尚未创建
type ErrUnknownTopicOrPartition struct {
	Topic     string // Topic名称
	Partition uint   // 分区号
}

// ErrTopicAlreadyExists 当尝试创建已存在的Topic时返回此错误
// 这模仿了Kafka的TopicExistsException行为
// 客户端可以根据需要决定是否忽略此错误或采取其他行动
type ErrTopicAlreadyExists struct {
	TopicName string // 已存在的Topic名称
}

func (e *ErrTopicAlreadyExists) Error() string {
	return fmt.Sprintf("topic '%s' already exists", e.TopicName)
}

func (e *ErrUnknownTopicOrPartition) Error() string {
	if e.Partition == 0 { // 目前只用于 Topic 不存在
		return fmt.Sprintf("unknown topic or partition: %s", e.Topic)
	}
	return fmt.Sprintf("unknown topic or partition: %s-%d", e.Topic, e.Partition)
}

// ErrInvalidTopic 创建 Topic 的参数不合法
type ErrInvalidTopic struct {
	Reason string
}

func (e *ErrInvalidTopic) Error() string { return e.Reason }
