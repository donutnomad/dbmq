package dbmq

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cleanerTopicRepo struct {
	topic.Repo
	topics []*topic.Topic
}

func (r *cleanerTopicRepo) GetAll(context.Context) ([]*topic.Topic, error) { return r.topics, nil }

type cleanerProgressRepo struct {
	consumerprogress.Repo
	loads int
}

func (r *cleanerProgressRepo) GetLowWatermarks(context.Context, []*topic.Topic) (map[types.PartitionInfo]int64, error) {
	r.loads++
	return map[types.PartitionInfo]int64{{Topic: "hot"}: int64(r.loads)}, nil
}

type cleanerMessageRepo struct {
	message.Repo
	remaining map[types.PartitionInfo]int64
	calls     []types.PartitionInfo
	maxSeqs   []int64
	onDelete  func()
}

func (r *cleanerMessageRepo) DeleteExpired(_ context.Context, topic string, partition uint, maxSeq int64, _ time.Time, limit int) (int64, error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	r.calls = append(r.calls, p)
	if topic == "hot" {
		r.maxSeqs = append(r.maxSeqs, maxSeq)
	}
	n := min(r.remaining[p], int64(limit))
	r.remaining[p] -= n
	if r.onDelete != nil {
		r.onDelete()
	}
	return n, nil
}

// 重新读取低水位线时须从停下的分区继续：分区很多时若每次都从头开始，后面的分区永远得不到清理，积压多的分区也清理不完。
func TestCleaner_ResumesAfterReload(t *testing.T) {
	const idle = 50
	topics := &cleanerTopicRepo{topics: []*topic.Topic{{Name: "hot", PartitionCount: 1}, {Name: "idle", PartitionCount: idle}, {Name: "last", PartitionCount: 1}}}
	progress := &cleanerProgressRepo{}
	hot, last := types.PartitionInfo{Topic: "hot"}, types.PartitionInfo{Topic: "last"}
	messages := &cleanerMessageRepo{remaining: map[types.PartitionInfo]int64{hot: 5500, last: 10}}
	task := newCleanerTask(&CoordinatorConfig{DefaultRetentionAge: time.Hour}, repos{topicRepo: topics, progressRepo: progress, messageRepo: messages})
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
	messages := &cleanerMessageRepo{remaining: map[types.PartitionInfo]int64{{Topic: "hot"}: 1 << 40}}
	task := newCleanerTask(&CoordinatorConfig{DefaultRetentionAge: time.Hour}, repos{topicRepo: topics, progressRepo: &cleanerProgressRepo{}, messageRepo: messages})
	task.reloadInterval = 0
	messages.onDelete = func() { topics.topics = nil }
	deleted, err := task.cleanMessages(context.Background(), task.logger())
	require.NoError(t, err)
	assert.EqualValues(t, 1000, deleted)

	topics.topics = []*topic.Topic{{Name: "hot", PartitionCount: 1}}
	ctx, cancel := context.WithCancel(context.Background())
	messages.onDelete = cancel
	_, err = task.cleanMessages(ctx, task.logger())
	require.ErrorIs(t, err, context.Canceled)
}
