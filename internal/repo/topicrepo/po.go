package topicrepo

import (
	"time"

	"gorm.io/datatypes"
)

// TopicPO Topic 元数据表
// 系统中最重要的表，存储所有消息数据
// 使用复合索引优化消费查询性能
type TopicPO struct {
	TopicName      string         `gorm:"primaryKey;type:varchar(255);column:topic_name;not null;"` // Topic名称
	PartitionCount uint           `gorm:"type:int unsigned;column:partition_count;not null;"`       // 分区数量，创建后不可修改
	Configs        datatypes.JSON `gorm:"type:json;column:configs;not null;"`                       // comment:'Topic级别配置, e.g. {"retention_ms": 604800000}'
	CreatedAt      time.Time      `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3)"`
}

func (TopicPO) TableName() string {
	return "mq_topics"
}
