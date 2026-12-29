package dbmqserver

import (
	"context"
	"unicode/utf8"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) Heartbeat(ctx context.Context, req *rpc.HeartbeatRequest) (*rpc.HeartbeatResponse, error) {
	upsert := s.heartbeats.Upsert
	if req.GetRegister() {
		upsert = s.heartbeats.Register
	}
	if err := upsert(ctx, req.GetGroupId(), req.GetConsumerId(), req.GetTopics()); err != nil {
		return nil, err
	}
	hb, err := s.heartbeats.Get(ctx, req.GetGroupId(), req.GetConsumerId())
	if err != nil || hb == nil {
		return &rpc.HeartbeatResponse{}, err
	}
	return &rpc.HeartbeatResponse{
		Found:        true,
		GenerationId: uint32(hb.GenerationID),
		Assigned:     rpc.ToPartitions(hb.AssignedPartitions),
		ServerId:     hb.ServerID,
	}, nil
}

func (s *Server) Leave(ctx context.Context, req *rpc.LeaveRequest) (*rpc.LeaveResponse, error) {
	return &rpc.LeaveResponse{}, s.heartbeats.MarkOffline(ctx, req.GetGroupId(), req.GetConsumerId())
}

func (s *Server) GetProgress(ctx context.Context, req *rpc.GetProgressRequest) (*rpc.GetProgressResponse, error) {
	progress, serverID, err := s.progress.GetCommittedOffsets(ctx, req.GetGroupId(), rpc.FromPartitions(req.GetPartitions()))
	return &rpc.GetProgressResponse{
		ServerId: serverID,
		Progress: lo.Map(progress, func(p *consumerprogress.Progress, _ int) *rpc.Progress {
			return &rpc.Progress{Partition: rpc.ToPartition(p.PartitionInfo()), Seq: p.LastConsumedSeq, StartSeq: p.SubscriptionStartWatermark}
		}),
	}, err
}

func (s *Server) RegisterProgress(ctx context.Context, req *rpc.RegisterProgressRequest) (*rpc.RegisterProgressResponse, error) {
	progress := lo.SliceToMap(req.GetProgress(), func(p *rpc.Progress) (types.PartitionInfo, consumerprogress.ProgressWithWatermark) {
		return rpc.FromPartition(p.GetPartition()), consumerprogress.ProgressWithWatermark{LastConsumedSeq: p.GetSeq(), SubscriptionStartWatermark: p.GetStartSeq()}
	})
	return &rpc.RegisterProgressResponse{}, s.progress.BatchCommitOffsetsWithWatermark(ctx, req.GetGroupId(), uint(req.GetGenerationId()), progress)
}

func (s *Server) Commit(ctx context.Context, req *rpc.CommitRequest) (*rpc.CommitResponse, error) {
	// 各消费组的提交合并写入，不能让无法写入的使其他的一起失败
	const maxName = 255
	if utf8.RuneCountInString(req.GetGroupId()) > maxName || lo.SomeBy(req.GetOffsets(), func(o *rpc.CommitRequest_Offset) bool {
		return utf8.RuneCountInString(o.GetPartition().GetTopic()) > maxName
	}) {
		return nil, status.Error(codes.InvalidArgument, "group or topic name is too long")
	}
	offsets := lo.SliceToMap(req.GetOffsets(), func(o *rpc.CommitRequest_Offset) (types.PartitionInfo, consumerprogress.Offset) {
		return rpc.FromPartition(o.GetPartition()), consumerprogress.Offset{Seq: o.GetSeq(), Known: o.GetKnown()}
	})
	stale, err := s.committer.commit(ctx, req.GetServerId(), &consumerprogress.GroupCommit{
		GroupID: req.GetGroupId(), GenerationID: uint(req.GetGenerationId()), Offsets: offsets,
	})
	return &rpc.CommitResponse{Stale: rpc.ToPartitions(stale)}, err
}

func (s *Server) GetLatestSeqs(ctx context.Context, req *rpc.GetLatestSeqsRequest) (*rpc.GetLatestSeqsResponse, error) {
	seqs, err := s.messages.GetLatestSeqs(ctx, rpc.FromPartitions(req.GetPartitions()))
	return &rpc.GetLatestSeqsResponse{Latest: lo.MapToSlice(seqs, func(p types.PartitionInfo, seq int64) *rpc.GetLatestSeqsResponse_Latest {
		return &rpc.GetLatestSeqsResponse_Latest{Partition: rpc.ToPartition(p), Seq: seq}
	})}, err
}

func (s *Server) Fetch(ctx context.Context, req *rpc.FetchRequest) (*rpc.FetchResponse, error) {
	messages, unread, err := s.messages.FetchBatch(ctx, req.GetServerId(), lo.Map(req.GetPositions(), func(p *rpc.FetchRequest_Position, _ int) message.FetchRequest {
		return message.FetchRequest{Topic: p.GetPartition().GetTopic(), Partition: uint(p.GetPartition().GetPartition()), AfterSeq: p.GetAfterSeq(), Limit: int(p.GetLimit())}
	}))
	return &rpc.FetchResponse{
		Unread:   unread,
		Messages: lo.Map(messages, func(m *message.Message, _ int) *rpc.Message { return rpc.ToMessage(m) }),
	}, err
}

func (s *Server) Watch(req *rpc.WatchRequest, stream grpc.ServerStreamingServer[rpc.WatchResponse]) error {
	watcher := s.messages.Watch(rpc.FromPartitions(req.GetPartitions()))
	defer watcher.Close()
	if err := stream.Send(&rpc.WatchResponse{}); err != nil {
		return err
	}
	for {
		select {
		case <-watcher.C():
			if err := stream.Send(&rpc.WatchResponse{Partitions: rpc.ToPartitions(watcher.Take())}); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-s.stopping:
			return status.Error(codes.Unavailable, "server is stopping")
		}
	}
}
