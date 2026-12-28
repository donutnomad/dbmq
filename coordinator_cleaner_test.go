package dbmq

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cleanerTopicRepo struct {
	topic.Repo
	topics []*topic.Topic
}

func (r *cleanerTopicRepo) GetAll(context.Context) ([]*topic.Topic, error) {
	return r.topics, nil
}

type cleanerProgressRepo struct {
	consumerprogress.Repo
	loads int
}

func (r *cleanerProgressRepo) GetLowWatermarks(context.Context, []*topic.Topic) (map[types.PartitionInfo]int64, string, error) {
	r.loads++
	return map[types.PartitionInfo]int64{{Topic: "hot"}: int64(r.loads)}, "a", nil
}

type cleanerMessageRepo struct {
	message.Repo
	remaining map[types.PartitionInfo]int64
	next      map[types.PartitionInfo]int64
	calls     []types.PartitionInfo
	maxSeqs   []int64
	onDelete  func()
}

func (r *cleanerMessageRepo) DeleteExpired(_ context.Context, _, topic string, partition uint, after, maxSeq int64, _ time.Time, limit int) (deleted, next int64, err error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	r.calls = append(r.calls, p)
	if topic == "hot" {
		r.maxSeqs = append(r.maxSeqs, maxSeq)
	}
	if after != r.next[p] {
		return 0, 0, fmt.Errorf("从 %d 继续，应为 %d", after, r.next[p])
	}
	n := min(r.remaining[p], int64(limit))
	r.remaining[p] -= n
	if r.onDelete != nil {
		r.onDelete()
	}
	if n == int64(limit) {
		next = after + n
	}
	r.next[p] = next
	return n, next, nil
}

// 重新读取低水位线时须从停下的分区继续：分区很多时若每次都从头开始，后面的分区永远得不到清理，积压多的分区也清理不完。
func TestCleaner_ResumesAfterReload(t *testing.T) {
	const idle = 50
	topics := &cleanerTopicRepo{topics: []*topic.Topic{{Name: "hot", PartitionCount: 1}, {Name: "idle", PartitionCount: idle}, {Name: "last", PartitionCount: 1}}}
	progress := &cleanerProgressRepo{}
	hot, last := types.PartitionInfo{Topic: "hot"}, types.PartitionInfo{Topic: "last"}
	cfg := &CoordinatorConfig{DefaultRetentionAge: time.Hour, RetentionCheckInterval: time.Hour}
	messages := &cleanerMessageRepo{next: map[types.PartitionInfo]int64{}, remaining: map[types.PartitionInfo]int64{hot: 5500, last: 10}}
	task := newCleanerTask(cfg, repos{topicRepo: topics, progressRepo: progress, messageRepo: messages, heartbeatRepo: &cleanerHeartbeatRepo{}})
	task.reloadInterval = 0 // 每次删除前都重新读取

	deleted, err := task.cleanMessages(context.Background(), task.logger())
	require.NoError(t, err)
	assert.EqualValues(t, 5510, deleted)
	visits := map[types.PartitionInfo]int{}
	for _, p := range messages.calls {
		visits[p]++
	}
	assert.Equal(t, 6, visits[hot])
	assert.Len(t, visits, idle+2)
	assert.Len(t, messages.calls, idle+1+6, "没有积压的分区只检查一次")
	assert.IsIncreasing(t, messages.maxSeqs, "须使用最新的低水位线")
}

// 清理期间 Topic 被删除、协调器停止时须及时结束。
func TestCleaner_TopicDeletedAndStop(t *testing.T) {
	topics := &cleanerTopicRepo{topics: []*topic.Topic{{Name: "hot", PartitionCount: 1}}}
	messages := &cleanerMessageRepo{next: map[types.PartitionInfo]int64{}, remaining: map[types.PartitionInfo]int64{{Topic: "hot"}: 1 << 40}}
	cfg := &CoordinatorConfig{DefaultRetentionAge: time.Hour, RetentionCheckInterval: time.Hour}
	task := newCleanerTask(cfg, repos{topicRepo: topics, progressRepo: &cleanerProgressRepo{}, messageRepo: messages, heartbeatRepo: &cleanerHeartbeatRepo{}})
	task.reloadInterval = 0
	messages.onDelete = func() { topics.topics = nil }
	deleted, err := task.cleanMessages(context.Background(), task.logger())
	require.NoError(t, err)
	assert.EqualValues(t, 1000, deleted)

	topics.topics = []*topic.Topic{{Name: "hot", PartitionCount: 1}}
	ctx, cancel := context.WithCancel(context.Background())
	messages.onDelete = cancel
	clear(messages.next) // 每轮清理都从头开始
	_, err = task.cleanMessages(ctx, task.logger())
	require.ErrorIs(t, err, context.Canceled)
}

// 某个分区长时间清理不完时，其他分区新过期的消息、新建的 Topic 和过期的心跳也须得到清理。
func TestCleaner_OthersNotStarvedByBacklog(t *testing.T) {
	topics := &cleanerTopicRepo{topics: []*topic.Topic{{Name: "hot", PartitionCount: 1}, {Name: "small", PartitionCount: 1}}}
	hot, small, added := types.PartitionInfo{Topic: "hot"}, types.PartitionInfo{Topic: "small"}, types.PartitionInfo{Topic: "added"}
	messages := &cleanerMessageRepo{next: map[types.PartitionInfo]int64{}, remaining: map[types.PartitionInfo]int64{hot: 1 << 40, small: 1}}
	heartbeats := &cleanerHeartbeatRepo{}
	cfg := &CoordinatorConfig{DefaultRetentionAge: time.Hour, RetentionCheckInterval: 50 * time.Millisecond}
	task := newCleanerTask(cfg, repos{topicRepo: topics, progressRepo: &cleanerProgressRepo{}, messageRepo: messages, heartbeatRepo: heartbeats})
	task.reloadInterval = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rounds := 0
	messages.onDelete = func() {
		time.Sleep(time.Millisecond)
		switch {
		case messages.remaining[small]+messages.remaining[added] > 0:
		case rounds < 3: // 又有消息过期
			rounds++
			messages.remaining[small] = 1
			if rounds == 2 {
				topics.topics = append(topics.topics, &topic.Topic{Name: "added", PartitionCount: 1})
				messages.remaining[added] = 1
			}
		default:
			cancel()
		}
	}
	_, err := task.cleanMessages(ctx, task.logger())
	require.ErrorIs(t, err, context.Canceled, "有分区一直未清理")
	assert.NotEmpty(t, heartbeats.deadlines)
}

// 保留时间写错时不得按默认时间清理，删除后无法恢复；其他 Topic 不受影响。
func TestCleaner_InvalidRetention(t *testing.T) {
	topics := &cleanerTopicRepo{topics: []*topic.Topic{
		{Name: "bad", PartitionCount: 1, Configs: map[string]any{"retention_ms": "7d"}},
		{Name: "good", PartitionCount: 1, Configs: map[string]any{"retention_ms": "1000"}},
	}}
	messages := &cleanerMessageRepo{next: map[types.PartitionInfo]int64{}, remaining: map[types.PartitionInfo]int64{{Topic: "bad"}: 1, {Topic: "good"}: 1}}
	task := newCleanerTask(&CoordinatorConfig{DefaultRetentionAge: time.Hour}, repos{topicRepo: topics, progressRepo: &cleanerProgressRepo{}, messageRepo: messages})
	deleted, err := task.cleanMessages(context.Background(), task.logger())
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.Equal(t, []types.PartitionInfo{{Topic: "good"}}, messages.calls)
}

type cleanerHeartbeatRepo struct {
	heartbeat.Repo
	deadlines []time.Duration
	onDelete  func()
	serverID  func() (string, error)
}

func (r *cleanerHeartbeatRepo) ServerID(context.Context) (string, error) {
	if r.serverID != nil {
		return r.serverID()
	}
	return "a", nil
}

func (r *cleanerHeartbeatRepo) DeleteExpired(ctx context.Context, _ string, _ time.Duration, limit int) (int64, error) {
	if r.onDelete != nil {
		r.onDelete()
	}
	deadline, _ := ctx.Deadline()
	r.deadlines = append(r.deadlines, time.Until(deadline))
	if len(r.deadlines) == 1 {
		return int64(limit), nil
	}
	return 0, nil
}

// 清理心跳的每次操作都须有时限，否则连接静默时消息清理也随之停止。
func TestCleaner_HeartbeatStepTimeout(t *testing.T) {
	heartbeats := &cleanerHeartbeatRepo{}
	task := newCleanerTask(&CoordinatorConfig{HeartbeatRetentionAge: time.Hour}, repos{heartbeatRepo: heartbeats})
	task.cleanHeartbeats(context.Background(), task.logger())
	require.Len(t, heartbeats.deadlines, 2)
	for _, remaining := range heartbeats.deadlines {
		assert.InDelta(t, cleanStepTimeout, remaining, float64(5*time.Second))
	}
}

type slowProgressRepo struct {
	consumerprogress.Repo
	read []time.Time // 各次开始读取低水位线的时间
}

func (r *slowProgressRepo) GetLowWatermarks(context.Context, []*topic.Topic) (map[types.PartitionInfo]int64, string, error) {
	r.read = append(r.read, time.Now())
	time.Sleep(20 * time.Millisecond)
	return nil, "a", nil
}

type expiryMessageRepo struct {
	message.Repo
	onDelete func(retentionDate time.Time) (more bool)
}

func (r *expiryMessageRepo) DeleteExpired(_ context.Context, _, _ string, _ uint, _, _ int64, retentionDate time.Time, limit int) (int64, int64, error) {
	time.Sleep(10 * time.Millisecond)
	n := lo.Ternary(r.onDelete(retentionDate), int64(limit), 0)
	return n, n, nil
}

// 过期须按读取低水位线之前的时刻判断，每次重新读取后随之更新：其后上线的消费组不在低水位线中。
func TestCleaner_ExpiryBeforeWatermark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		progress, calls := &slowProgressRepo{}, 0
		messages := &expiryMessageRepo{onDelete: func(retentionDate time.Time) bool {
			calls++
			assert.Equal(t, progress.read[len(progress.read)-1], retentionDate.Add(time.Hour))
			return calls < 20
		}}
		task := newCleanerTask(&CoordinatorConfig{DefaultRetentionAge: time.Hour, RetentionCheckInterval: time.Hour, HeartbeatRetentionAge: time.Hour},
			repos{topicRepo: &cleanerTopicRepo{topics: []*topic.Topic{{Name: "t", PartitionCount: 1}}}, progressRepo: progress, messageRepo: messages, heartbeatRepo: &cleanerHeartbeatRepo{}})
		task.reloadInterval = 100 * time.Millisecond
		_, err := task.cleanMessages(context.Background(), task.logger())
		require.NoError(t, err)
		assert.Equal(t, 20, calls)
		assert.InDelta(t, 6, len(progress.read), 2)
	})
}

// 成为 Leader 后，须先给在线的消费者更新心跳的时间，再清理心跳与消息。
func TestCleaner_WaitsForHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, heartbeats := time.Now(), &cleanerHeartbeatRepo{}
		var cleaned []time.Duration
		heartbeats.onDelete = func() { cleaned = append(cleaned, time.Since(start)) }
		task := newCleanerTask(&CoordinatorConfig{HeartbeatTimeout: 30 * time.Second, RetentionCheckInterval: time.Hour, HeartbeatRetentionAge: time.Hour},
			repos{topicRepo: &cleanerTopicRepo{}, progressRepo: &cleanerProgressRepo{}, heartbeatRepo: heartbeats})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = task.Start(ctx)
		assert.Equal(t, 10*time.Second, time.Since(start), "停止时须立即返回")
		assert.Empty(t, cleaned)
		ctx, cancel = context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = task.Start(ctx)
		require.NotEmpty(t, cleaned)
		assert.Equal(t, 40*time.Second, cleaned[0].Round(time.Second))
	})
}

// 等待期间数据库又中断的，消费者来不及更新心跳，恢复后须重新等待。
func TestCleaner_WaitsAgainAfterOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, heartbeats := time.Now(), &cleanerHeartbeatRepo{}
		var cleaned []time.Duration
		heartbeats.onDelete = func() { cleaned = append(cleaned, time.Since(start)) }
		heartbeats.serverID = func() (string, error) {
			if time.Since(start) > 5*time.Second && time.Since(start) < 50*time.Second {
				return "", errors.New("connection refused")
			}
			return "a", nil
		}
		task := newCleanerTask(&CoordinatorConfig{HeartbeatTimeout: 30 * time.Second, RetentionCheckInterval: time.Hour, HeartbeatRetentionAge: time.Hour},
			repos{topicRepo: &cleanerTopicRepo{}, progressRepo: &cleanerProgressRepo{}, heartbeatRepo: heartbeats})
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_ = task.Start(ctx)
		require.NotEmpty(t, cleaned)
		assert.InDelta(t, 80, cleaned[0].Seconds(), 2)
	})
}

// failoverRepos 主库在 at 时切换，低水位线从 100 退回 10。again 不为空时，在该时刻再次切换
type failoverRepos struct {
	consumerprogress.Repo
	at, again time.Time
	backlog   bool               // 切换之前一直有过期的消息
	onNew     func(maxSeq int64) // 在最后的主库上清理
}

func (r *failoverRepos) serverID() string {
	switch now := time.Now(); {
	case now.Before(r.at):
		return "old"
	case now.Before(r.again):
		return "middle"
	default:
		return "new"
	}
}

func (r *failoverRepos) GetLowWatermarks(context.Context, []*topic.Topic) (map[types.PartitionInfo]int64, string, error) {
	return map[types.PartitionInfo]int64{{Topic: "t"}: lo.Ternary[int64](r.serverID() == "old", 100, 10)}, r.serverID(), nil
}

type failoverMessageRepo struct {
	message.Repo
	*failoverRepos
}

func (r failoverMessageRepo) DeleteExpired(_ context.Context, serverID, _ string, _ uint, _, maxSeq int64, _ time.Time, limit int) (int64, int64, error) {
	time.Sleep(10 * time.Millisecond)
	switch {
	case serverID != r.serverID():
		return 0, 0, message.ErrServerChanged
	case serverID == "old":
		n := lo.Ternary(r.backlog, int64(limit), 0)
		return n, n, nil
	case serverID == "middle":
		return 0, 0, errors.New("cleaned before consumers have sent heartbeats")
	default:
		r.onNew(maxSeq)
		return 0, 0, nil
	}
}

// 主库故障切换后，不得按旧主库上的低水位线清理，且须先等在线的消费者更新心跳。
func TestCleaner_Failover(t *testing.T) {
	for _, tc := range []struct {
		name               string
		at, again, resumed time.Duration // 第 30、60、120 秒开始清理
	}{
		{"清理期间", 40 * time.Second, 0, 70 * time.Second},
		{"两次清理之间", 80 * time.Second, 0, 150 * time.Second},
		{"清理期间，等待时再次切换", 40 * time.Second, 60 * time.Second, 90 * time.Second},
		{"两次清理之间，等待时再次切换", 80 * time.Second, 140 * time.Second, 170 * time.Second},
		{"成为 Leader 后等待时", 20 * time.Second, 0, 50 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var resumed []time.Duration
				db := &failoverRepos{at: start.Add(tc.at), again: start.Add(tc.again), backlog: tc.at < time.Minute, onNew: func(maxSeq int64) {
					assert.EqualValues(t, 10, maxSeq)
					resumed = append(resumed, time.Since(start))
				}}
				task := newCleanerTask(&CoordinatorConfig{HeartbeatTimeout: 30 * time.Second, RetentionCheckInterval: time.Minute, DefaultRetentionAge: time.Hour, HeartbeatRetentionAge: time.Hour},
					repos{topicRepo: &cleanerTopicRepo{topics: []*topic.Topic{{Name: "t", PartitionCount: 1}}}, progressRepo: db, messageRepo: failoverMessageRepo{failoverRepos: db},
						heartbeatRepo: &cleanerHeartbeatRepo{serverID: func() (string, error) { return db.serverID(), nil }}})
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
				defer cancel()
				_ = task.Start(ctx)
				require.NotEmpty(t, resumed)
				assert.InDelta(t, tc.resumed.Seconds(), resumed[0].Seconds(), 2)
			})
		})
	}
}
