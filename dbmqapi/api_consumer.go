package dbmqapi

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/query"
	"github.com/samber/lo"
)

// ConsumerAPI 消费者 API
// @TAG(Consumer)
// @PREFIX(/consumers)
type ConsumerAPI interface {
	// List 获取所有消费者
	// @GET(/)
	List(ctx context.Context) ([]ConsumerResp, error)
}

type consumerAPI struct {
	deps *Deps
}

func NewConsumerAPI(deps *Deps) ConsumerAPI {
	return &consumerAPI{deps: deps}
}

func buildConsumerMember(m query.ConsumerMember) ConsumerMemberDTO {
	resp := ConsumerMemberDTO{
		MemberID:         m.ConsumerID,
		ClientID:         m.ConsumerID,
		GenerationID:     m.GenerationID,
		Offline:          m.Status == query.StatusOffline,
		LastHeartbeat:    m.LastHeartbeat.Format(time.RFC3339),
		SubscribedTopics: m.SubscribedTopics,
		Assignment:       m.Assignment,
		Status:           m.Status,
	}
	if m.OfflineAt != nil {
		resp.OfflineAt = lo.ToPtr(m.OfflineAt.Format(time.RFC3339))
	}
	return resp
}

func (a *consumerAPI) List(ctx context.Context) ([]ConsumerResp, error) {
	consumers, err := a.deps.ConsumerQuery.GetAllConsumers(ctx)
	if err != nil {
		return nil, err
	}
	return lo.Map(consumers, func(m query.ConsumerMember, _ int) ConsumerResp {
		return ConsumerResp{GroupID: m.GroupID, ConsumerMemberDTO: buildConsumerMember(m)}
	}), nil
}
