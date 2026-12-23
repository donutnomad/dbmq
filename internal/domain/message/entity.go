package message

import (
	"time"

	"github.com/donutnomad/dbmq/internal/types"
)

// Message 消息领域实体
type Message struct {
	ID         int64             // 全局唯一ID（自增主键，写入时分配）
	Seq        int64             // 消费序号（提交后由编号器分配），0 表示尚未编号
	Topic      string            // Topic名称
	Partition  uint              // 分区号
	MessageKey string            // 消息的业务Key
	Headers    map[string]string // 消息头
	Body       []byte            // 消息体，原样保存与返回
	CreatedAt  time.Time         // 创建时间

	PartitionCount uint // 写入时：选择分区所依据的 Topic 分区数，与实际不符时不写入；0 表示只校验分区号有效
}

// PartitionInfo 返回分区信息
func (m *Message) PartitionInfo() types.PartitionInfo {
	return types.PartitionInfo{
		Topic:     m.Topic,
		Partition: m.Partition,
	}
}

// FetchRequest 表示单个分区的获取请求
type FetchRequest struct {
	Topic     string // Topic名称
	Partition uint   // 分区号
	AfterSeq  int64  // 获取此序号之后的消息
	Limit     int    // 获取限制
}
