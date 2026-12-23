package messagerepo

import "time"

// BatchPO 消息批次：一次写入中同一分区的一段连续消息 [FirstID, LastID]
//
// 与消息在同一事务中写入，提交后由编号器分配 LastSeq。
// 批次内消息的 seq = LastSeq - (LastID - id)，因此只需更新批次，无需更新消息。
type BatchPO struct {
	ID        int64     `gorm:"primaryKey;column:id;autoIncrement"`
	Topic     string    `gorm:"type:varchar(255);column:topic;not null;index:idx_consume,priority:1"`
	Partition uint      `gorm:"type:int unsigned;column:partition;not null;index:idx_consume,priority:2"`
	FirstID   int64     `gorm:"column:first_id;not null"`                                                  // 首条消息ID
	LastID    int64     `gorm:"column:last_id;not null"`                                                   // 末条消息ID
	SizeBytes int64     `gorm:"column:size_bytes;not null;default:0"`                                      // 消息体总字节数，使统计无需读取消息体
	LastSeq   *int64    `gorm:"column:last_seq;index:idx_last_seq;index:idx_consume,priority:3"`           // 末条消息的消费序号；NULL 表示尚未编号
	CreatedAt time.Time `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3)"` // 用于按保留时间清理
}

func (BatchPO) TableName() string {
	return "mq_message_batches"
}
