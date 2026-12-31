package dbmqapi

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/stretchr/testify/require"
)

type stubConsumerGroupRepoForRebalance struct {
	consumergroup.Repo
	generation    uint
	calledGroupID string
}

func (s *stubConsumerGroupRepoForRebalance) IncrementGenerationID(_ context.Context, groupID string) (uint, error) {
	s.calledGroupID = groupID
	return s.generation, nil
}

func (s *stubConsumerGroupRepoForRebalance) GetGeneration(_ context.Context, groupID string) (*consumergroup.Generation, error) {
	if groupID != "orders-group" {
		return nil, nil
	}
	return &consumergroup.Generation{}, nil
}

func TestTriggerRebalanceIncrementsGeneration(t *testing.T) {
	repo := &stubConsumerGroupRepoForRebalance{generation: 8}
	api := NewConsumerGroupAPI(&Deps{ConsumerGroupRepo: repo})

	resp, err := api.TriggerRebalance(context.Background(), "orders-group")
	require.NoError(t, err)
	require.Equal(t, "orders-group", repo.calledGroupID)
	require.Contains(t, resp.Message, "重新均衡已触发")

	repo.calledGroupID = ""
	_, err = api.TriggerRebalance(context.Background(), "missing")
	require.Error(t, err)
	require.Empty(t, repo.calledGroupID, "不存在的消费组不能被新建")
}

// stubConsumerQueryForCleanup 仅实现 cleanup 测试需要的两个方法，其他方法 panic 防止误用。
type stubConsumerQueryForCleanup struct {
	query.ConsumerQuery
	stale    []query.StaleProgressDTO
	detached []query.DetachedProgressDTO
	staleErr error
	detErr   error
}

func (s *stubConsumerQueryForCleanup) GetStaleProgress(_ context.Context, _ uint) ([]query.StaleProgressDTO, error) {
	return s.stale, s.staleErr
}

func (s *stubConsumerQueryForCleanup) GetDetachedProgress(_ context.Context) ([]query.DetachedProgressDTO, error) {
	return s.detached, s.detErr
}

// stubProgressRepoForCleanup 记录 DeleteByGroupTopicPartition 是否被调用。
type stubProgressRepoForCleanup struct {
	consumerprogress.Repo
	called bool
}

func (s *stubProgressRepoForCleanup) DeleteByGroupTopicPartition(_ context.Context, _ string, _ string, _ uint) error {
	s.called = true
	return nil
}

// stubHeartbeatRepo 返回固定的在线消费者
type stubHeartbeatRepo struct {
	heartbeat.Repo
	active []*heartbeat.Heartbeat
}

func (s stubHeartbeatRepo) FindActive(context.Context, string, time.Duration) ([]*heartbeat.Heartbeat, error) {
	return s.active, nil
}

func TestDeleteProgressRejectsActiveGroup(t *testing.T) {
	repo := &stubProgressRepoForCleanup{}
	api := &consumerGroupAPI{deps: &Deps{
		ConsumerQuery: &stubConsumerQueryForCleanup{
			stale:    []query.StaleProgressDTO{{GroupID: "g1", Topic: "t1"}},
			detached: []query.DetachedProgressDTO{{GroupID: "g1", Topic: "t1"}},
		},
		ProgressRepo:  repo,
		HeartbeatRepo: stubHeartbeatRepo{active: []*heartbeat.Heartbeat{{SubscribedTopics: []string{"T1"}}}},
	}}

	_, err := api.DeleteStaleProgress(context.Background(), "g1", DeleteStaleProgressReq{Topic: "t1"})
	require.ErrorContains(t, err, "active consumers")
	_, err = api.DeleteDetachedProgress(context.Background(), "g1", DeleteDetachedProgressReq{Topic: "t1"})
	require.ErrorContains(t, err, "active consumers")
	require.False(t, repo.called)
}

func TestDefaultStaleDaysMatchesDocumented(t *testing.T) {
	// 计划文档约定：默认 stale 判定阈值为 10 天。
	// 任何变更都应该在文档/前端 UI 同步更新。
	require.Equal(t, uint(10), defaultStaleDays)
}

func TestDeleteStaleProgressRequiresMatch(t *testing.T) {
	cq := &stubConsumerQueryForCleanup{stale: nil}
	repo := &stubProgressRepoForCleanup{}
	api := &consumerGroupAPI{deps: &Deps{ConsumerQuery: cq, ProgressRepo: repo, HeartbeatRepo: stubHeartbeatRepo{}}}

	_, err := api.DeleteStaleProgress(context.Background(), "g1", DeleteStaleProgressReq{
		Topic: "t1", Partition: new(uint), StaleDays: 10,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "no longer stale")
	require.False(t, repo.called, "repo Delete must not be called when match check fails")
}

func TestDeleteStaleProgressDeletesOnMatch(t *testing.T) {
	cq := &stubConsumerQueryForCleanup{stale: []query.StaleProgressDTO{
		{GroupID: "g1", Topic: "t1", Partition: 0},
	}}
	repo := &stubProgressRepoForCleanup{}
	api := &consumerGroupAPI{deps: &Deps{ConsumerQuery: cq, ProgressRepo: repo, HeartbeatRepo: stubHeartbeatRepo{}}}

	resp, err := api.DeleteStaleProgress(context.Background(), "g1", DeleteStaleProgressReq{
		Topic: "t1", Partition: new(uint), StaleDays: 10,
	})
	require.NoError(t, err)
	require.True(t, repo.called)
	require.NotEmpty(t, resp.Message)
}

func TestDeleteDetachedProgressRequiresMatch(t *testing.T) {
	cq := &stubConsumerQueryForCleanup{detached: nil}
	repo := &stubProgressRepoForCleanup{}
	api := &consumerGroupAPI{deps: &Deps{ConsumerQuery: cq, ProgressRepo: repo, HeartbeatRepo: stubHeartbeatRepo{}}}

	_, err := api.DeleteDetachedProgress(context.Background(), "g1", DeleteDetachedProgressReq{
		Topic: "t1", Partition: new(uint),
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "not detached")
	require.False(t, repo.called, "repo Delete must not be called when match check fails")
}

func TestDeleteDetachedProgressDeletesOnMatch(t *testing.T) {
	cq := &stubConsumerQueryForCleanup{detached: []query.DetachedProgressDTO{
		{GroupID: "g1", Topic: "t1", Partition: 0},
	}}
	repo := &stubProgressRepoForCleanup{}
	api := &consumerGroupAPI{deps: &Deps{ConsumerQuery: cq, ProgressRepo: repo, HeartbeatRepo: stubHeartbeatRepo{}}}

	resp, err := api.DeleteDetachedProgress(context.Background(), "g1", DeleteDetachedProgressReq{
		Topic: "t1", Partition: new(uint),
	})
	require.NoError(t, err)
	require.True(t, repo.called)
	require.NotEmpty(t, resp.Message)
}
