package inboxrepo

import (
	"time"

	"gorm.io/datatypes"
)

// InboxPO 收件箱：生产者写入、尚待转发到消息表的消息。转发后由独立的任务定时删除
type InboxPO struct {
	ID         int64                                 `gorm:"primaryKey;column:id;autoIncrement"`
	Topic      string                                `gorm:"type:varchar(255);column:topic;not null"`
	MessageKey string                                `gorm:"type:varchar(255);column:message_key;not null"`
	Headers    datatypes.JSONType[map[string]string] `gorm:"type:json;column:headers;not null"`
	Body       []byte                                `gorm:"type:longblob;column:payload;not null"`
	SizeBytes  int64                                 `gorm:"column:size_bytes;not null"` // 消息体的字节数，使转发时无需读取消息体
	CreatedAt  time.Time                             `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3)"`
	Pending    *int8                                 `gorm:"type:tinyint;column:pending;default:1;index:idx_pending"` // 1 表示待转发，NULL 表示已转发
}

const table = "mq_inbox"

func (InboxPO) TableName() string { return table }
