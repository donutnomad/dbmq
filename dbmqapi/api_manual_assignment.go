package dbmqapi

import (
	"context"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
)

// ManualAssignmentAPI 手动分区分配 API
// @TAG(Manual-Assignment)
// @PREFIX(/manual-assignments)
type ManualAssignmentAPI interface {
	// Create 创建手动分区分配
	// @POST(/)
	Create(ctx context.Context, req CreateManualAssignmentReq) (ManualAssignmentResp, error)
	// List 查询手动分区分配列表
	// @GET(/)
	List(ctx context.Context, req ListManualAssignmentsReq) ([]ManualAssignmentResp, error)
	// Delete 删除手动分区分配
	// @DELETE(/{id})
	Delete(ctx context.Context, id string) (MessageResp, error)
}

type manualAssignmentAPI struct {
	repo   manualassignment.Repo
	topics topic.Repo
}

func NewManualAssignmentAPI(deps *Deps) ManualAssignmentAPI {
	return &manualAssignmentAPI{repo: deps.ManualAssignmentRepo, topics: topicrepo.New(deps.DB)}
}

func (a *manualAssignmentAPI) Create(ctx context.Context, req CreateManualAssignmentReq) (ManualAssignmentResp, error) {
	if utf8.RuneCountInString(req.GroupID) > 255 || utf8.RuneCountInString(req.ConsumerIDPattern) > 255 {
		return ManualAssignmentResp{}, badRequest("group_id and consumer_id_pattern must not exceed 255 characters")
	}
	// 名称或分区写错的规则不会生效，也没有任何提示
	t, err := a.topics.Get(ctx, req.Topic)
	if err != nil {
		return ManualAssignmentResp{}, err
	}
	if t == nil || !strings.EqualFold(t.Name, req.Topic) { // 数据库还会忽略重音等，而分配时只忽略大小写
		return ManualAssignmentResp{}, notFound("unknown topic: %s", req.Topic)
	}
	if *req.Partition >= t.PartitionCount {
		return ManualAssignmentResp{}, badRequest("partition %d out of range: topic %s has %d partitions", *req.Partition, t.Name, t.PartitionCount)
	}

	assignment := &manualassignment.Assignment{
		GroupID:           req.GroupID,
		ConsumerIDPattern: req.ConsumerIDPattern,
		Topic:             req.Topic,
		Partition:         *req.Partition,
	}

	if err := a.repo.Create(ctx, assignment); err != nil {
		return ManualAssignmentResp{}, err
	}

	return ManualAssignmentResp{
		ID:                assignment.ID,
		GroupID:           assignment.GroupID,
		ConsumerIDPattern: assignment.ConsumerIDPattern,
		Topic:             assignment.Topic,
		Partition:         assignment.Partition,
		CreatedAt:         assignment.CreatedAt,
		UpdatedAt:         assignment.UpdatedAt,
	}, nil
}

func (a *manualAssignmentAPI) List(ctx context.Context, req ListManualAssignmentsReq) ([]ManualAssignmentResp, error) {
	var assignments []*manualassignment.Assignment
	var err error
	if req.GroupID == "" {
		assignments, err = a.repo.GetAll(ctx)
	} else {
		assignments, err = a.repo.GetByGroup(ctx, req.GroupID)
	}
	if err != nil {
		return nil, err
	}

	return buildManualAssignmentResponses(assignments), nil
}

func (a *manualAssignmentAPI) Delete(ctx context.Context, id string) (MessageResp, error) {
	assignmentID, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return MessageResp{}, badRequest("invalid manual assignment id: %q", id)
	}
	if err := a.repo.Delete(ctx, assignmentID); err != nil {
		return MessageResp{}, err
	}

	return MessageResp{
		Message: "Manual assignment deleted successfully",
	}, nil
}
