package dbmqserver

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
)

const (
	commitInterval = 20 * time.Millisecond // 两次写入的最小间隔，期间到达的提交合并为一次
	commitTimeout  = 5 * time.Second       // 单次写入的时限
)

// committer 合并各消费组的提交，写入数据库后才返回
type committer struct {
	repo     consumerprogress.Repo
	requests chan *commitRequest
	stopped  chan struct{}
}

type commitRequest struct {
	*consumerprogress.GroupCommit
	serverID string
	done     chan struct{} // 写入后关闭
}

func newCommitter(repo consumerprogress.Repo) *committer {
	return &committer{repo: repo, requests: make(chan *commitRequest, 1024), stopped: make(chan struct{})}
}

func (c *committer) commit(ctx context.Context, serverID string, commit *consumerprogress.GroupCommit) (stale []types.PartitionInfo, err error) {
	req := &commitRequest{GroupCommit: commit, serverID: serverID, done: make(chan struct{})}
	select {
	case c.requests <- req:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-req.done:
		return commit.Stale, commit.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.stopped:
		return nil, context.Canceled
	}
}

func (c *committer) run(ctx context.Context) {
	defer close(c.stopped)
	ticker := time.NewTicker(commitInterval)
	defer ticker.Stop()
	for {
		var requests []*commitRequest
		select {
		case req := <-c.requests:
			requests = append(requests, req)
		case <-ctx.Done():
			return
		}
		for n := len(c.requests); n > 0; n-- {
			requests = append(requests, <-c.requests)
		}
		// 各消费者读取进度时所在的数据库实例通常相同，主库切换期间可能不同
		for serverID, requests := range lo.GroupBy(requests, func(r *commitRequest) string { return r.serverID }) {
			writeCtx, cancel := context.WithTimeout(ctx, commitTimeout)
			c.repo.CommitGroups(writeCtx, serverID, lo.Map(requests, func(r *commitRequest, _ int) *consumerprogress.GroupCommit { return r.GroupCommit }))
			cancel()
			for _, r := range requests {
				close(r.done)
			}
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}
