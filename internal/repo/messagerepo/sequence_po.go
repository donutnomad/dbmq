package messagerepo

// NowUs 数据库当前时间（Unix 微秒）。不用 UNIX_TIMESTAMP(NOW(6))：会话时区实行夏令时的话，回拨后的一小时内结果会少一小时
const NowUs = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6))"

// SequencePO 消费序号计数器，仅有 id = 1 一行
type SequencePO struct {
	ID      uint  `gorm:"primaryKey;autoIncrement:false;type:int unsigned;column:id"`
	NextSeq int64 `gorm:"column:next_seq;not null"` // 下一个可分配的 seq
}

func (SequencePO) TableName() string {
	return "mq_message_sequence"
}
