package messagerepo

// SequencePO 消费序号计数器，仅有 id = 1 一行
type SequencePO struct {
	ID      uint  `gorm:"primaryKey;autoIncrement:false;type:int unsigned;column:id"`
	NextSeq int64 `gorm:"column:next_seq;not null"` // 下一个可分配的 seq
}

func (SequencePO) TableName() string {
	return "mq_message_sequence"
}
