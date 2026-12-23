package messagerepo

import "time"

// BatchPO 消息批次：一次写入中同一分区的一段连续消息 [FirstID, LastID]
//
// 与消息在同一事务中写入，提交后由编号器分配 LastSeq。
// 批次内消息的 seq = LastSeq - (LastID - id)，因此只需更新批次，无需更新消息。
//
// 索引用途：
//   - idx_consume：消费拉取、积压与分区统计，前三列定位，后三列使这些查询无需回表（拉取约快 3 倍，写入吞吐无可测差异）
//   - idx_last_seq：查找未编号的批次
type BatchPO struct {
	ID        int64     `gorm:"primaryKey;column:id;autoIncrement"`
	Topic     string    `gorm:"type:varchar(255);column:topic;not null;index:idx_consume,priority:1"`
	Partition uint      `gorm:"type:int unsigned;column:partition;not null;index:idx_consume,priority:2"`
	FirstID   int64     `gorm:"column:first_id;not null;index:idx_consume,priority:5"`                     // 首条消息ID
	LastID    int64     `gorm:"column:last_id;not null;index:idx_consume,priority:4"`                      // 末条消息ID
	SizeBytes int64     `gorm:"column:size_bytes;not null;default:0;index:idx_consume,priority:6"`         // 消息体总字节数，使统计无需读取消息体
	LastSeq   *int64    `gorm:"column:last_seq;index:idx_last_seq;index:idx_consume,priority:3"`           // 末条消息的消费序号；NULL 表示尚未编号
	CreatedAt time.Time `gorm:"type:timestamp(3);column:created_at;not null;default:CURRENT_TIMESTAMP(3)"` // 用于按保留时间清理
}

const batchTable = "mq_message_batches"

func (BatchPO) TableName() string {
	return batchTable
}
