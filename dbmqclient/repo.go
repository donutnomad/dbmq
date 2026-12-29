package dbmqclient

import (
	"context"
	"fmt"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 消费者所需的仓储，由 dbmqserver 访问数据库

// heartbeatRepo 每个消费者一个，由其主循环依次调用
type heartbeatRepo struct {
	broker rpc.BrokerClient
	last   *heartbeat.Heartbeat // 最近一次心跳的结果
}

func (r *heartbeatRepo) Register(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	return r.beat(ctx, &rpc.HeartbeatRequest{GroupId: groupID, ConsumerId: consumerID, Topics: subscribedTopics, Register: true})
}

func (r *heartbeatRepo) Upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	return r.beat(ctx, &rpc.HeartbeatRequest{GroupId: groupID, ConsumerId: consumerID, Topics: subscribedTopics})
}

func (r *heartbeatRepo) beat(ctx context.Context, req *rpc.HeartbeatRequest) error {
	r.last = nil
	resp, err := r.broker.Heartbeat(ctx, req)
	if err == nil && resp.GetFound() {
		r.last = &heartbeat.Heartbeat{
			GroupID: req.GetGroupId(), ConsumerID: req.GetConsumerId(), SubscribedTopics: req.GetTopics(),
			GenerationID: uint(resp.GetGenerationId()), AssignedPartitions: rpc.FromPartitions(resp.GetAssigned()), ServerID: resp.GetServerId(),
		}
	}
	return err
}

// Get 总是紧接着 Register 或 Upsert 调用，它们的响应中已包含结果
func (r *heartbeatRepo) Get(context.Context, string, string) (*heartbeat.Heartbeat, error) {
	return r.last, nil
}

func (r *heartbeatRepo) MarkOffline(ctx context.Context, groupID, consumerID string) error {
	_, err := r.broker.Leave(ctx, &rpc.LeaveRequest{GroupId: groupID, ConsumerId: consumerID})
	return err
}

type progressRepo struct{ broker rpc.BrokerClient }

func (r progressRepo) GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*consumerprogress.Progress, string, error) {
	resp, err := r.broker.GetProgress(ctx, &rpc.GetProgressRequest{GroupId: groupID, Partitions: rpc.ToPartitions(partitions)})
	if err != nil {
		return nil, "", err
	}
	return lo.Map(resp.GetProgress(), func(p *rpc.Progress, _ int) *consumerprogress.Progress {
		partition := rpc.FromPartition(p.GetPartition())
		return &consumerprogress.Progress{GroupID: groupID, Topic: partition.Topic, Partition: partition.Partition, LastConsumedSeq: p.GetSeq(), SubscriptionStartWatermark: p.GetStartSeq()}
	}), resp.GetServerId(), nil
}

func (r progressRepo) Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset) ([]types.PartitionInfo, error) {
	resp, err := r.broker.Commit(ctx, &rpc.CommitRequest{
		GroupId: groupID, GenerationId: uint32(generationID), ServerId: serverID,
		Offsets: lo.MapToSlice(offsets, func(p types.PartitionInfo, o consumerprogress.Offset) *rpc.CommitRequest_Offset {
			return &rpc.CommitRequest_Offset{Partition: rpc.ToPartition(p), Seq: o.Seq, Known: o.Known}
		}),
	})
	if status.Code(err) == codes.Aborted {
		err = fmt.Errorf("%w: %w", consumerprogress.ErrLost, err)
	}
	return rpc.FromPartitions(resp.GetStale()), err
}

func (r progressRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progress map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	_, err := r.broker.RegisterProgress(ctx, &rpc.RegisterProgressRequest{
		GroupId: groupID, GenerationId: uint32(generationID),
		Progress: lo.MapToSlice(progress, func(p types.PartitionInfo, v consumerprogress.ProgressWithWatermark) *rpc.Progress {
			return &rpc.Progress{Partition: rpc.ToPartition(p), Seq: v.LastConsumedSeq, StartSeq: v.SubscriptionStartWatermark}
		}),
	})
	return err
}

type messageRepo struct{ broker rpc.BrokerClient }

func (r messageRepo) FetchBatch(ctx context.Context, serverID string, requests []message.FetchRequest) ([]*message.Message, bool, error) {
	resp, err := r.broker.Fetch(ctx, &rpc.FetchRequest{
		ServerId: serverID,
		Positions: lo.Map(requests, func(req message.FetchRequest, _ int) *rpc.FetchRequest_Position {
			return &rpc.FetchRequest_Position{
				Partition: &rpc.Partition{Topic: req.Topic, Partition: uint32(req.Partition)}, AfterSeq: req.AfterSeq, Limit: uint32(req.Limit),
			}
		}),
	})
	if status.Code(err) == codes.Aborted {
		err = fmt.Errorf("%w: %w", message.ErrServerChanged, err)
	}
	return lo.Map(resp.GetMessages(), func(m *rpc.Message, _ int) *message.Message { return rpc.FromMessage(m) }), resp.GetUnread(), err
}

func (r messageRepo) GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	resp, err := r.broker.GetLatestSeqs(ctx, &rpc.GetLatestSeqsRequest{Partitions: rpc.ToPartitions(partitions)})
	return lo.SliceToMap(resp.GetLatest(), func(l *rpc.GetLatestSeqsResponse_Latest) (types.PartitionInfo, int64) {
		return rpc.FromPartition(l.GetPartition()), l.GetSeq()
	}), err
}
