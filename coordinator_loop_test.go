package dbmq

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type manyGroupsRepo struct {
	consumergroup.Repo
	groups []string
}

func (r *manyGroupsRepo) FindAllActiveGroups(context.Context, time.Duration) ([]string, error) {
	return r.groups, nil
}

type deadlineHeartbeatRepo struct {
	heartbeat.Repo
	remaining map[string]time.Duration
}

func (r *deadlineHeartbeatRepo) FindActive(ctx context.Context, groupID string, _ time.Duration) ([]*heartbeat.Heartbeat, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, fmt.Errorf("没有时限")
	}
	r.remaining[groupID] = time.Until(deadline)
	return nil, context.DeadlineExceeded
}

type noTopicRepo struct{ topic.Repo }

// 每个消费组都须有完整的时限：若限制整轮的时间，消费组很多时排在后面的永远得不到分配。
func TestCoordinator_EveryGroupGetsFullTimeout(t *testing.T) {
	groups := &manyGroupsRepo{}
	for i := range 500 {
		groups.groups = append(groups.groups, fmt.Sprint(i))
	}
	heartbeats := &deadlineHeartbeatRepo{remaining: map[string]time.Duration{}}
	task := newCoordinatorTask(&CoordinatorConfig{RebalanceTimeout: time.Hour}, repos{groupRepo: groups, heartbeatRepo: heartbeats, topicRepo: noTopicRepo{}})
	task.tryRebalanceGroups(context.Background())
	require.Len(t, heartbeats.remaining, 500)
	for id, remaining := range heartbeats.remaining {
		assert.Greater(t, remaining, 59*time.Minute, id)
	}

	clear(heartbeats.remaining)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	task.tryRebalanceGroups(ctx)
	assert.Empty(t, heartbeats.remaining, "停止后不应继续检查")
}

type stalledSequenceRepo struct {
	message.Repo
	stall time.Duration
	calls chan time.Time
	first bool
}

func (r *stalledSequenceRepo) AssignSeqs(context.Context, int) (int, error) {
	r.calls <- time.Now()
	if !r.first {
		r.first = true
		time.Sleep(r.stall)
	}
	return 0, nil
}

type hungSequenceRepo struct {
	message.Repo
	hung bool
}

func (r *hungSequenceRepo) AssignSeqs(ctx context.Context, _ int) (int, error) {
	if r.hung {
		<-ctx.Done()
	}
	return 0, ctx.Err()
}

// 编号超时后逐次放宽时限，成功后恢复。
func TestSequencer_Timeout(t *testing.T) {
	repo := &hungSequenceRepo{hung: true}
	s := newSequencer(repo, time.Second, func() bool { return true })
	require.Equal(t, minSequenceTimeout, s.timeout)
	s.timeout = 20 * time.Millisecond
	for _, want := range []time.Duration{40 * time.Millisecond, 80 * time.Millisecond} {
		_, err := s.assign(context.Background())
		require.Error(t, err)
		require.Equal(t, want, s.timeout)
	}
	repo.hung = false
	_, err := s.assign(context.Background())
	require.NoError(t, err)
	require.Equal(t, minSequenceTimeout, s.timeout)
}

// 数据库卡顿恢复后，编号须很快继续，不得再等待与卡顿同样长的时间。
func TestSequencer_ResumesSoonAfterStall(t *testing.T) {
	const stall = 4 * time.Second
	repo := &stalledSequenceRepo{stall: stall, calls: make(chan time.Time, 1000)}
	s := newSequencer(repo, 100*time.Millisecond, func() bool { return true })
	s.start()
	defer s.stop()
	first, second := <-repo.calls, <-repo.calls
	assert.Less(t, second.Sub(first), stall+1500*time.Millisecond)
}
