package dbmqclient

import (
	"context"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
)

// 消费者所需的仓储，由 dbmqserver 访问数据库

// heartbeatRepo 每个消费者一个，由其主循环依次调用
type heartbeatRepo struct {
	broker *broker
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
	result, err := r.broker.call(ctx, &rpc.Request{Heartbeat: req})
	if resp := result.GetHeartbeat(); resp.GetFound() {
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
	_, err := r.broker.call(ctx, &rpc.Request{Leave: &rpc.LeaveRequest{GroupId: groupID, ConsumerId: consumerID}})
	return err
}

type progressRepo struct{ broker *broker }

func (r progressRepo) GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*consumerprogress.Progress, string, error) {
	resp, err := r.broker.call(ctx, &rpc.Request{Progress: &rpc.GetProgressRequest{GroupId: groupID, Partitions: rpc.ToPartitions(partitions)}})
	if err != nil {
		return nil, "", err
	}
	return lo.Map(resp.GetProgress().GetProgress(), func(p *rpc.Progress, _ int) *consumerprogress.Progress {
		partition := rpc.FromPartition(p.GetPartition())
		return &consumerprogress.Progress{GroupID: groupID, Topic: partition.Topic, Partition: partition.Partition, LastConsumedSeq: p.GetSeq(), SubscriptionStartWatermark: p.GetStartSeq()}
	}), resp.GetProgress().GetServerId(), nil
}

func (r progressRepo) Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset) ([]types.PartitionInfo, error) {
	resp, err := r.broker.call(ctx, &rpc.Request{Commit: &rpc.CommitRequest{
		GroupId: groupID, GenerationId: uint32(generationID), ServerId: serverID,
		Offsets: lo.MapToSlice(offsets, func(p types.PartitionInfo, o consumerprogress.Offset) *rpc.CommitRequest_Offset {
			return &rpc.CommitRequest_Offset{Partition: rpc.ToPartition(p), Seq: o.Seq, Known: o.Known}
		}),
	}})
	return rpc.FromPartitions(resp.GetCommit().GetStale()), err
}

func (r progressRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progress map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	_, err := r.broker.call(ctx, &rpc.Request{Register: &rpc.RegisterProgressRequest{
		GroupId: groupID, GenerationId: uint32(generationID),
		Progress: lo.MapToSlice(progress, func(p types.PartitionInfo, v consumerprogress.ProgressWithWatermark) *rpc.Progress {
			return &rpc.Progress{Partition: rpc.ToPartition(p), Seq: v.LastConsumedSeq, StartSeq: v.SubscriptionStartWatermark}
		}),
	}})
	return err
}

type messageRepo struct{ broker *broker }

func (r messageRepo) FetchBatch(ctx context.Context, serverID string, requests []message.FetchRequest) ([]*message.Message, bool, error) {
	resp, err := r.broker.call(ctx, &rpc.Request{Fetch: &rpc.FetchRequest{
		ServerId: serverID,
		Known:    r.broker.known.Load(),
		Positions: lo.Map(requests, func(req message.FetchRequest, _ int) *rpc.FetchRequest_Position {
			return &rpc.FetchRequest_Position{
				Partition: &rpc.Partition{Topic: req.Topic, Partition: uint32(req.Partition)}, AfterSeq: req.AfterSeq, Limit: uint32(req.Limit),
			}
		}),
	}})
	return lo.Map(resp.GetFetch().GetMessages(), func(m *rpc.Message, _ int) *message.Message { return rpc.FromMessage(m) }), resp.GetFetch().GetUnread(), err
}

func (r messageRepo) GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	resp, err := r.broker.call(ctx, &rpc.Request{Latest: &rpc.GetLatestSeqsRequest{Partitions: rpc.ToPartitions(partitions)}})
	return lo.SliceToMap(resp.GetLatest().GetLatest(), func(l *rpc.GetLatestSeqsResponse_Latest) (types.PartitionInfo, int64) {
		return rpc.FromPartition(l.GetPartition()), l.GetSeq()
	}), err
}
