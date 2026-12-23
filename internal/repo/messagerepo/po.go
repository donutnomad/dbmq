package messagerepo

import (
	"time"

	"gorm.io/datatypes"
)

// MessagePO 消息持久化日志表
//
// 消息写入后不再修改，消费顺序由 BatchPO 决定。
//
// 每个二级索引都会增加写入成本，新增前请先确认现有索引无法满足：
//   - idx_topic_partition_created (topic, partition, created_at): 分区消息列表
//   - idx_topic_created (topic, created_at): Topic 消息列表
type MessagePO struct {
	CreatedAt  time.Time                             `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3);index:idx_topic_created,priority:2;index:idx_topic_partition_created,priority:3"`
	ID         int64                                 `gorm:"primaryKey;column:id;autoIncrement"` // 全局唯一ID。写入时分配，与提交顺序无关，不能作为消费位置
	Topic      string                                `gorm:"type:varchar(255);column:topic;not null;index:idx_topic_created,priority:1;index:idx_topic_partition_created,priority:1"`
	Partition  uint                                  `gorm:"type:int unsigned;column:partition;not null;index:idx_topic_partition_created,priority:2"`
	MessageKey string                                `gorm:"type:varchar(255);column:message_key;not null"` // 消息的业务Key, 用于分区策略
	Headers    datatypes.JSONType[map[string]string] `gorm:"type:json;column:headers;not null"`
	Body       []byte                                `gorm:"type:longblob;column:payload;not null"` // 旧版列名为 body，现为只用于拒绝旧版写入的生成列，见 migration.addRejectColumn。不使用 JSON 列：它会把大整数和高精度小数转为 double，并重排键、丢弃重复键
}

func NewMessagePO(topic string, partition uint, messageKey string, headers map[string]string, body []byte, createdAt time.Time) MessagePO {
	return MessagePO{
		CreatedAt:  createdAt,
		Topic:      topic,
		Partition:  partition,
		MessageKey: messageKey,
		Headers:    datatypes.NewJSONType(headers),
		Body:       body,
	}
}

func (m *MessagePO) Fix() {
	if m.Body == nil {
		m.Body = []byte{} // nil 会写成 NULL，空消息体应存为空串
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now()
	}
}

func (MessagePO) TableName() string {
	return "mq_messages"
}
