package rpc

import (
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
)

func ToPartition(p types.PartitionInfo) *Partition {
	return &Partition{Topic: p.Topic, Partition: uint32(p.Partition)}
}

func ToPartitions(partitions []types.PartitionInfo) []*Partition {
	return lo.Map(partitions, func(p types.PartitionInfo, _ int) *Partition { return ToPartition(p) })
}

func FromPartition(p *Partition) types.PartitionInfo {
	return types.PartitionInfo{Topic: p.GetTopic(), Partition: uint(p.GetPartition())}
}

func FromPartitions(partitions []*Partition) []types.PartitionInfo {
	return lo.Map(partitions, func(p *Partition, _ int) types.PartitionInfo { return FromPartition(p) })
}

func ToMessage(m *message.Message) *Message {
	return &Message{
		Id: m.ID, Seq: m.Seq, Partition: ToPartition(m.PartitionInfo()), Key: m.MessageKey,
		Headers: m.Headers, Body: m.Body, CreatedAtUs: m.CreatedAt.UnixMicro(),
	}
}

func FromMessage(m *Message) *message.Message {
	p := FromPartition(m.GetPartition())
	return &message.Message{
		ID: m.GetId(), Seq: m.GetSeq(), Topic: p.Topic, Partition: p.Partition, MessageKey: m.GetKey(),
		Headers: m.GetHeaders(), Body: m.GetBody(), CreatedAt: time.UnixMicro(m.GetCreatedAtUs()),
	}
}
