package dbmqserver

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"
)

// Handle 处理 dbmqclient 的一个请求，返回须原样交给它的响应。出错时错误也在响应中
func (s *Server) Handle(ctx context.Context, request []byte) (response []byte) {
	ctx, cancel := context.WithTimeout(ctx, handleTimeout)
	defer cancel()
	req, resp := new(rpc.Request), &rpc.Response{Status: rpc.Response_OK}
	err := proto.Unmarshal(request, req)
	if err == nil {
		err = s.handle(ctx, req, resp)
	}
	if err == nil {
		response, err = proto.Marshal(resp)
	}
	if err != nil {
		resp = &rpc.Response{Status: rpc.Response_FAILED, Error: strings.ToValidUTF8(err.Error(), "?")}
		if errors.Is(err, message.ErrServerChanged) || errors.Is(err, consumerprogress.ErrLost) {
			resp.Status = rpc.Response_LOST
		}
		response, _ = proto.Marshal(resp)
	}
	return response
}

func (s *Server) handle(ctx context.Context, req *rpc.Request, resp *rpc.Response) (err error) {
	switch {
	case req.Heartbeat != nil:
		resp.Heartbeat, err = s.heartbeat(ctx, req.Heartbeat)
	case req.Leave != nil:
		err = s.heartbeats.MarkOffline(ctx, req.Leave.GetGroupId(), req.Leave.GetConsumerId())
	case req.Progress != nil:
		resp.Progress, err = s.getProgress(ctx, req.Progress)
	case req.Register != nil:
		err = s.registerProgress(ctx, req.Register)
	case req.Commit != nil:
		resp.Commit, err = s.commit(ctx, req.Commit)
	case req.Latest != nil:
		resp.Latest, err = s.getLatestSeqs(ctx, req.Latest)
	case req.Fetch != nil:
		resp.Fetch, err = s.fetch(ctx, req.Fetch)
	case req.Wait != nil:
		resp.Wait, err = s.wait(ctx, req.Wait)
	default:
		err = errors.New("dbmqserver: unknown request")
	}
	return err
}

func (s *Server) heartbeat(ctx context.Context, req *rpc.HeartbeatRequest) (*rpc.HeartbeatResponse, error) {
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

func (s *Server) getProgress(ctx context.Context, req *rpc.GetProgressRequest) (*rpc.GetProgressResponse, error) {
	progress, serverID, err := s.progress.GetCommittedOffsets(ctx, req.GetGroupId(), rpc.FromPartitions(req.GetPartitions()))
	return &rpc.GetProgressResponse{
		ServerId: serverID,
		Progress: lo.Map(progress, func(p *consumerprogress.Progress, _ int) *rpc.Progress {
			return &rpc.Progress{Partition: rpc.ToPartition(p.PartitionInfo()), Seq: p.LastConsumedSeq, StartSeq: p.SubscriptionStartWatermark}
		}),
	}, err
}

func (s *Server) registerProgress(ctx context.Context, req *rpc.RegisterProgressRequest) error {
	progress := lo.SliceToMap(req.GetProgress(), func(p *rpc.Progress) (types.PartitionInfo, consumerprogress.ProgressWithWatermark) {
		return rpc.FromPartition(p.GetPartition()), consumerprogress.ProgressWithWatermark{LastConsumedSeq: p.GetSeq(), SubscriptionStartWatermark: p.GetStartSeq()}
	})
	return s.progress.BatchCommitOffsetsWithWatermark(ctx, req.GetGroupId(), uint(req.GetGenerationId()), progress)
}

func (s *Server) commit(ctx context.Context, req *rpc.CommitRequest) (*rpc.CommitResponse, error) {
	// 各消费组的提交合并写入，不能让无法写入的使其他的一起失败
	const maxName = 255
	if utf8.RuneCountInString(req.GetGroupId()) > maxName || lo.SomeBy(req.GetOffsets(), func(o *rpc.CommitRequest_Offset) bool {
		return utf8.RuneCountInString(o.GetPartition().GetTopic()) > maxName
	}) {
		return nil, errors.New("group or topic name is too long")
	}
	offsets := lo.SliceToMap(req.GetOffsets(), func(o *rpc.CommitRequest_Offset) (types.PartitionInfo, consumerprogress.Offset) {
		return rpc.FromPartition(o.GetPartition()), consumerprogress.Offset{Seq: o.GetSeq(), Known: o.GetKnown()}
	})
	stale, err := s.committer.commit(ctx, req.GetServerId(), &consumerprogress.GroupCommit{
		GroupID: req.GetGroupId(), GenerationID: uint(req.GetGenerationId()), Offsets: offsets,
	})
	return &rpc.CommitResponse{Stale: rpc.ToPartitions(stale)}, err
}

func (s *Server) getLatestSeqs(ctx context.Context, req *rpc.GetLatestSeqsRequest) (*rpc.GetLatestSeqsResponse, error) {
	seqs, err := s.messages.GetLatestSeqs(ctx, rpc.FromPartitions(req.GetPartitions()))
	return &rpc.GetLatestSeqsResponse{Latest: lo.MapToSlice(seqs, func(p types.PartitionInfo, seq int64) *rpc.GetLatestSeqsResponse_Latest {
		return &rpc.GetLatestSeqsResponse_Latest{Partition: rpc.ToPartition(p), Seq: seq}
	})}, err
}

func (s *Server) fetch(ctx context.Context, req *rpc.FetchRequest) (*rpc.FetchResponse, error) {
	messages, unread, err := s.messages.FetchBatch(ctx, req.GetServerId(), fromCursor(req.GetKnown()), lo.Map(req.GetPositions(), func(p *rpc.FetchRequest_Position, _ int) message.FetchRequest {
		return message.FetchRequest{Topic: p.GetPartition().GetTopic(), Partition: uint(p.GetPartition().GetPartition()), AfterSeq: p.GetAfterSeq(), Limit: int(p.GetLimit())}
	}))
	return &rpc.FetchResponse{
		Unread:   unread,
		Messages: lo.Map(messages, func(m *message.Message, _ int) *rpc.Message { return rpc.ToMessage(m) }),
	}, err
}

func (s *Server) wait(ctx context.Context, req *rpc.WaitRequest) (*rpc.WaitResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, waitTime)
	defer cancel()
	next, changed, all, err := s.messages.Wait(ctx, fromCursor(req.GetAfter()), rpc.FromPartitions(req.GetPartitions()))
	return &rpc.WaitResponse{Next: &rpc.Cursor{ServerId: next.ServerID, BatchId: next.ID}, All: all, Changed: rpc.ToPartitions(changed)}, err
}

func fromCursor(c *rpc.Cursor) messagerepo.Cursor {
	return messagerepo.Cursor{ServerID: c.GetServerId(), ID: c.GetBatchId()}
}
