package dbmqserver

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowRepo 首次写入阻塞到 release 关闭，记录每次写入的行数与消费组
type slowRepo struct {
	consumerprogress.Repo
	started, release chan struct{}
	rows             []int
	groups           map[string]bool
}

func (r *slowRepo) CommitGroups(_ context.Context, _ string, commits []*consumerprogress.GroupCommit) {
	if len(r.rows) == 0 {
		close(r.started)
		<-r.release
	}
	n := 0
	for _, c := range commits {
		n += len(c.Offsets)
		r.groups[c.GroupID] = true
	}
	r.rows = append(r.rows, n)
}

// 大量提交同时到达时须分次写入，并跳过调用者已放弃的：否则在时限内写不完，所有消费组的提交一起失败并重来，一直没有进展。
func TestCommitter_ManyCommits(t *testing.T) {
	repo := &slowRepo{started: make(chan struct{}), release: make(chan struct{}), groups: make(map[string]bool)}
	c := newCommitter(repo)
	ctx, cancel := context.WithCancel(context.Background())
	go c.run(ctx)

	var wg sync.WaitGroup
	commit := func(ctx context.Context, group string) error {
		offsets := make(map[types.PartitionInfo]consumerprogress.Offset)
		for i := range uint(100) {
			offsets[types.PartitionInfo{Topic: "t", Partition: i}] = consumerprogress.Offset{Seq: 1}
		}
		_, err := c.commit(ctx, "", &consumerprogress.GroupCommit{GroupID: group, Offsets: offsets})
		return err
	}
	wg.Go(func() { assert.NoError(t, commit(ctx, "first")) })
	<-repo.started
	expired, expire := context.WithCancel(ctx)
	for i := range 30 {
		wg.Go(func() { assert.NoError(t, commit(ctx, fmt.Sprintf("g%d", i))) })
		wg.Go(func() { assert.ErrorIs(t, commit(expired, "expired"), context.Canceled) })
	}
	require.Eventually(t, func() bool { return len(c.requests) == 60 }, 5*time.Second, time.Millisecond)
	expire()
	close(repo.release)
	wg.Wait()
	cancel()
	<-c.stopped

	for _, rows := range repo.rows {
		assert.LessOrEqual(t, rows, 1000)
	}
	assert.Len(t, repo.groups, 31)
	assert.NotContains(t, repo.groups, "expired")
}
