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
	commitRows     = 500                   // 单次写入达到此行数后，其余的提交下次再写。没有上限的话，在时限内写不完时所有消费组一起失败并重来，一直没有进展
)

// committer 合并各消费组的提交，写入数据库后才返回
type committer struct {
	repo     consumerprogress.Repo
	requests chan *commitRequest
	stopped  chan struct{}
}

type commitRequest struct {
	*consumerprogress.GroupCommit
	ctx      context.Context // 调用者的，到期后不再等待结果
	serverID string
	done     chan struct{} // 写入后关闭
}

func newCommitter(repo consumerprogress.Repo) *committer {
	return &committer{repo: repo, requests: make(chan *commitRequest, 1024), stopped: make(chan struct{})}
}

func (c *committer) commit(ctx context.Context, serverID string, commit *consumerprogress.GroupCommit) (stale []types.PartitionInfo, err error) {
	req := &commitRequest{GroupCommit: commit, ctx: ctx, serverID: serverID, done: make(chan struct{})}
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

// run 写入收到的提交。ctx 取消后，把已收到的再写入一次才退出。只能调用一次
func (c *committer) run(ctx context.Context) {
	defer close(c.stopped)
	ticker := time.NewTicker(commitInterval)
	defer ticker.Stop()
	for last := false; !last; {
		var requests []*commitRequest
		rows := 0
		add := func(req *commitRequest) {
			if req.ctx.Err() == nil { // 调用者已放弃的不写入，否则积压时一直在写它们，后面的也等到超时
				requests, rows = append(requests, req), rows+len(req.Offsets)
			}
		}
		select {
		case req := <-c.requests:
			add(req)
		case <-ctx.Done():
		}
		last = ctx.Err() != nil
		for len(c.requests) > 0 && rows < commitRows {
			add(<-c.requests)
		}
		// 各消费者读取进度时所在的数据库实例通常相同，主库切换期间可能不同
		for serverID, requests := range lo.GroupBy(requests, func(r *commitRequest) string { return r.serverID }) {
			writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
			c.repo.CommitGroups(writeCtx, serverID, lo.Map(requests, func(r *commitRequest, _ int) *consumerprogress.GroupCommit { return r.GroupCommit }))
			cancel()
			for _, r := range requests {
				close(r.done)
			}
		}
		<-ticker.C
	}
}
