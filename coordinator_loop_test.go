package dbmq

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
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

type slowSequenceRepo struct {
	message.Repo
	took  []time.Duration // 各次编号的耗时
	waits []time.Duration // 各次编号之后，过多久再次编号
	last  time.Time
}

func (r *slowSequenceRepo) AssignSeqs(context.Context, int) (int, error) {
	if !r.last.IsZero() {
		r.waits = append(r.waits, time.Since(r.last))
	}
	if len(r.took) > 0 {
		time.Sleep(r.took[0])
		r.took = r.took[1:]
	}
	r.last = time.Now()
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

// 数据库偶尔卡顿后，编号须立即按正常间隔继续，不得再等待与卡顿同样长的时间；持续很慢时则降低频率。
func TestSequencer_Backoff(t *testing.T) {
	const ms = time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		repo := &slowSequenceRepo{took: []time.Duration{0, 400 * ms, 0, 4 * time.Second, 0, 300 * ms, 200 * ms, 200 * ms, 3 * time.Second, 3 * time.Second, 0, 0}}
		s := newSequencer(repo, 20*ms, func() bool { return true })
		s.start()
		time.Sleep(time.Minute)
		s.stop()
		require.Greater(t, len(repo.waits), 11)
		assert.Equal(t, []time.Duration{20 * ms, 20 * ms, 20 * ms, 20 * ms, 20 * ms, 20 * ms, 200 * ms, 200 * ms, 200 * ms, time.Second, 20 * ms}, repo.waits[:11])
	})
}
