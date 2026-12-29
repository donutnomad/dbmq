package messagerepo

import "github.com/donutnomad/dbmq/internal/domain/message"

// ToDomain 从数据库模型转换为领域实体（Seq 由批次决定，需调用方填充）
func ToDomain(msg *MessagePO) *message.Message {
	if msg == nil {
		return nil
	}
	return &message.Message{
		ID:         msg.ID,
		Topic:      msg.Topic,
		Partition:  msg.Partition,
		MessageKey: msg.MessageKey,
		Headers:    msg.Headers.Data(),
		Body:       msg.Body,
		CreatedAt:  msg.CreatedAt,
	}
}

// ToDomainSlice 从数据库模型切片转换为领域实体切片
func ToDomainSlice(msgs []MessagePO) []*message.Message {
	result := make([]*message.Message, len(msgs))
	for i := range msgs {
		result[i] = ToDomain(&msgs[i])
	}
	return result
}
