package dbmq

import (
	"context"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/types"
)

// pollSnapshot Poll 流程所需的 actor 状态快照
// Assignment 与 Offsets 在同一条命令内克隆，保证两者一致
type pollSnapshot struct {
	State        ConsumerState
	GenerationID uint
	Assignment   []types.PartitionInfo
	Offsets      map[types.PartitionInfo]int64

	Epoch      int64                         // 见 ConsumerActor.epoch
	ValidEpoch map[types.PartitionInfo]int64 // 见 ConsumerActor.validEpoch
	ServerID   string                        // 见 ConsumerActor.serverID
	Changed    <-chan struct{}               // 此后开始重新均衡或消费位置前进时关闭
}

type actorState struct {
	State        ConsumerState
	GenerationID uint
	Assignment   []types.PartitionInfo
}

// ready 可以消费：处于 Ready 状态，且有分配的分区
func (r actorState) ready() bool { return r.State == StateReady && len(r.Assignment) > 0 }

// acked 使用方确认的一批消息中最大的 seq
type acked map[ackedKey]int64

type ackedKey struct {
	types.PartitionInfo
	epoch int64 // 见 ConsumerMessage.epoch
}

// ackedOf 忽略没有 Seq 的消息
func ackedOf(messages []ConsumerMessage) acked {
	a := make(acked)
	for _, m := range messages {
		if m.Seq > 0 {
			k := ackedKey{m.PartitionInfo(), m.epoch}
			a[k] = max(m.Seq, a[k])
		}
	}
	return a
}

// pendingCommit 需要写入数据库的位置。写入在调用者 goroutine 中进行，见 ConsumerActor.commit
type pendingCommit struct {
	GenerationID uint
	ServerID     string // 见 ConsumerActor.serverID
	Offsets      map[types.PartitionInfo]consumerprogress.Offset
	Epoch        int64 // 见 ConsumerActor.epoch
}

// ask 在主循环中执行 f，返回其结果
func ask[R any](ctx context.Context, a *ConsumerActor, f func() R) (result R, err error) {
	done := make(chan R, 1)
	select {
	case a.cmdCh <- func() { done <- f() }:
	case <-ctx.Done():
		return result, ctx.Err()
	case <-a.stopCh:
		return result, context.Canceled
	}
	select {
	case result = <-done:
		return result, nil
	case <-ctx.Done():
		return result, ctx.Err()
	case <-a.stopCh:
		return result, context.Canceled
	}
}

// do 在主循环中执行 f，并等待它完成
func (a *ConsumerActor) do(ctx context.Context, f func()) error {
	_, err := ask(ctx, a, func() struct{} { f(); return struct{}{} })
	return err
}

// post 使主循环执行 f，不等待：之后的命令都排在它后面
func (a *ConsumerActor) post(f func()) {
	select {
	case a.cmdCh <- f:
	case <-a.stopCh:
	}
}
