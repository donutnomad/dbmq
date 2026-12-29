package messagerepo

import (
	"time"

	"gorm.io/datatypes"
)

// MessagePO 消息持久化日志表
//
// 由 inboxrepo 从收件箱转发写入，此后不再修改。只能经由收件箱写入：直接 INSERT 的消息没有批次，不会被消费，也不会被清理。
//
// 每个二级索引都会增加写入成本，新增前请先确认现有索引无法满足：
//   - idx_topic_partition_created (topic, partition, created_at): 分区消息列表
//   - idx_topic_created (topic, created_at): Topic 消息列表
type MessagePO struct {
	CreatedAt  time.Time                             `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3);index:idx_topic_created,priority:2;index:idx_topic_partition_created,priority:3"`
	ID         int64                                 `gorm:"primaryKey;column:id;autoIncrement"` // 全局唯一ID，转发时分配
	Topic      string                                `gorm:"type:varchar(255);column:topic;not null;index:idx_topic_created,priority:1;index:idx_topic_partition_created,priority:1"`
	Partition  uint                                  `gorm:"type:int unsigned;column:partition;not null;index:idx_topic_partition_created,priority:2"`
	MessageKey string                                `gorm:"type:varchar(255);column:message_key;not null"` // 消息的业务Key, 用于分区策略
	Headers    datatypes.JSONType[map[string]string] `gorm:"type:json;column:headers;not null"`
	Body       []byte                                `gorm:"type:longblob;column:payload;not null"` // 旧版列名为 body，现为只用于拒绝旧版写入的生成列，见 migration.addRejectColumn。不使用 JSON 列：它会把大整数和高精度小数转为 double，并重排键、丢弃重复键
}

func (MessagePO) TableName() string {
	return "mq_messages"
}
