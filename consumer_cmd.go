package dbmq

import (
	"context"
	"database/sql"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/types"
)

// Command 表示发送给 Consumer Actor 的命令
type Command interface {
	isCommand()
	context() context.Context
}

// BaseCmd 命令基础结构体
type BaseCmd[R any] struct {
	ctx    context.Context
	result chan R
}

func NewBaseCmd[R any](ctx context.Context) BaseCmd[R] {
	return BaseCmd[R]{ctx: ctx, result: make(chan R, 1)}
}

func (BaseCmd[R]) isCommand()                 {}
func (c BaseCmd[R]) context() context.Context { return c.ctx }
func (c BaseCmd[R]) ResultChan() <-chan R     { return c.result }
func (c BaseCmd[R]) Result() chan<- R         { return c.result }

// ========== 命令定义 ==========

type HeartbeatCmd struct{ BaseCmd[error] }

func NewHeartbeatCmd(ctx context.Context) HeartbeatCmd {
	return HeartbeatCmd{BaseCmd: NewBaseCmd[error](ctx)}
}

// PollSnapshotResult Poll 流程所需的 actor 状态快照
// Assignment 与 Offsets 在同一条命令内克隆，保证两者一致
type PollSnapshotResult struct {
	State        ConsumerState
	GenerationID uint
	Assignment   []types.PartitionInfo
	Offsets      map[types.PartitionInfo]int64

	// 在使用方的事务中提交、尚不知该事务是否回滚的位置，及最近一次提交的时间
	Unconfirmed   map[types.PartitionInfo]unconfirmed
	UnconfirmedAt time.Time

	Written    map[types.PartitionInfo]int64 // 见 ConsumerActor.writtenSeqs
	Epoch      int64                         // 见 ConsumerActor.epoch
	ValidEpoch map[types.PartitionInfo]int64 // 见 ConsumerActor.validEpoch
	ServerID   string                        // 见 ConsumerActor.serverID

	// 由 ConsumerActor.pollSnapshot 填入
	Redeliver map[types.PartitionInfo]bool // 可以重新投递未提交消息的分区
	InTx      map[types.PartitionInfo]bool // 有未提交的消息，且其中有的所在的事务尚未结束，见 unconfirmed.open
}
type PollSnapshotCmd struct {
	BaseCmd[PollSnapshotResult]
	Committed []*consumerprogress.Progress // 从数据库读到的进度，先据此推进消费位置，可为空
	Epoch     int64                        // 读取时的 ConsumerActor.epoch，之后已作废的分区不能再推进
}

func NewPollSnapshotCmd(ctx context.Context, committed []*consumerprogress.Progress, epoch int64) PollSnapshotCmd {
	return PollSnapshotCmd{BaseCmd: NewBaseCmd[PollSnapshotResult](ctx), Committed: committed, Epoch: epoch}
}

type RebalanceCmd struct {
	BaseCmd[error]
	NewGeneration uint
	NewPartitions []types.PartitionInfo
}

func NewRebalanceCmd(ctx context.Context, newGeneration uint, newPartitions []types.PartitionInfo) RebalanceCmd {
	return RebalanceCmd{
		BaseCmd:       NewBaseCmd[error](ctx),
		NewGeneration: newGeneration,
		NewPartitions: newPartitions,
	}
}

type CloseCmd struct{ BaseCmd[error] }

func NewCloseCmd() CloseCmd {
	return CloseCmd{BaseCmd: NewBaseCmd[error](context.Background())}
}

type GetStateResult struct {
	State        ConsumerState
	GenerationID uint
	Assignment   []types.PartitionInfo
}

// ready 可以消费：处于 Ready 状态，且有分配的分区
func (r GetStateResult) ready() bool { return r.State == StateReady && len(r.Assignment) > 0 }

type GetStateCmd struct{ BaseCmd[GetStateResult] }

func NewGetStateCmd(ctx context.Context) GetStateCmd {
	return GetStateCmd{BaseCmd: NewBaseCmd[GetStateResult](ctx)}
}

type SubscribeResult struct {
	Started bool
}
type SubscribeCmd struct {
	BaseCmd[SubscribeResult]
	Topics []string
}

func NewSubscribeCmd(topics []string) SubscribeCmd {
	return SubscribeCmd{BaseCmd: NewBaseCmd[SubscribeResult](context.Background()), Topics: topics}
}

// acked 使用方确认的一批消息中最大的 seq
type acked map[ackedKey]int64

type ackedKey struct {
	types.PartitionInfo
	*delivery // 手工构造的消息为 nil
}

// ackedOf 忽略没有 Seq 的消息
func ackedOf(messages []ConsumerMessage) acked {
	a := make(acked)
	for _, m := range messages {
		if m.Seq > 0 {
			k := ackedKey{m.PartitionInfo(), m.delivery}
			a[k] = max(m.Seq, a[k])
		}
	}
	return a
}

// firstsOf 返回其中每次投递最小的 seq
func firstsOf(messages []ConsumerMessage) acked {
	a := make(acked)
	for _, m := range messages {
		k := ackedKey{m.PartitionInfo(), m.delivery}
		if first, ok := a[k]; !ok || m.Seq < first {
			a[k] = m.Seq
		}
	}
	return a
}

func ackedPositions(positions map[types.PartitionInfo]position) acked {
	a := make(acked)
	for p, pos := range positions {
		for _, d := range pos.deliveries() {
			a[ackedKey{p, d}] = pos.seq
		}
	}
	return a
}

// PrepareCommitCmd 取出需要写入数据库的位置。写入在调用者 goroutine 中进行，见 ConsumerActor.commit
type PrepareCommitCmd struct {
	BaseCmd[PendingCommit]
	InTx    bool    // 是否在使用方的事务中提交
	Tx      *sql.Tx // 使用方的事务，无法得知时为 nil
	Offsets acked   // 要提交的位置；为 nil 时提交此前确认的全部位置
}

type PendingCommit struct {
	Rejected     error // 在事务中时，不能提交的原因；不在事务中时忽略，此时其余字段为空
	GenerationID uint
	ServerID     string                           // 见 ConsumerActor.serverID
	Offsets      map[types.PartitionInfo]position // 需要写入的位置；不在事务中时，还包括此前确认而未写入的
	Wanted       map[types.PartitionInfo]position // 不在事务中时，要提交的位置中尚未写入的
	Epoch        int64                            // 见 ConsumerActor.epoch
}

func NewPrepareCommitCmd(ctx context.Context, inTx bool, offsets acked) PrepareCommitCmd {
	return PrepareCommitCmd{BaseCmd: NewBaseCmd[PendingCommit](ctx), InTx: inTx, Offsets: offsets}
}

// CommittedCmd 登记已写入数据库的位置
type CommittedCmd struct {
	BaseCmd[struct{}]
	PendingCommit
}

func NewCommittedCmd(ctx context.Context, c PendingCommit) CommittedCmd {
	return CommittedCmd{BaseCmd: NewBaseCmd[struct{}](ctx), PendingCommit: c}
}

// CommitFailedCmd 处理没有写入的提交，见 ConsumerActor.handleCommitFailed
type CommitFailedCmd struct {
	BaseCmd[error]
	PendingCommit
	Rejected acked                         // 在使用方的事务中提交时被拒绝的位置，见 ConsumerActor.reject
	Repeated map[types.PartitionInfo]int64 // 其中重试已生效的，见 ConsumerActor.exceptRepeated
	Undone   bool                          // 此前的提交已随事务回滚，见 consumerprogress.Offset.Floor
	Lost     bool                          // 进度可能已丢失，见 consumerprogress.ErrLost
	Stale    bool                          // 有分区已有新代际的进度，即已移走而本实例尚未得知
}

func NewCommitFailedCmd(ctx context.Context, c PendingCommit, rejected acked) CommitFailedCmd {
	return CommitFailedCmd{BaseCmd: NewBaseCmd[error](ctx), PendingCommit: c, Rejected: rejected}
}

type UpdateOffsetsCmd struct {
	BaseCmd[struct{}]
	Offsets      acked
	Acknowledged bool // 由 Acknowledge 确认，而不是 CommitMessages
}

func NewUpdateOffsetsCmd(ctx context.Context, offsets acked, acknowledged bool) UpdateOffsetsCmd {
	return UpdateOffsetsCmd{BaseCmd: NewBaseCmd[struct{}](ctx), Offsets: offsets, Acknowledged: acknowledged}
}

// ========== 命令发送 ==========

// sendCmd 发送命令到 actor 并等待响应
func sendCmd[R any](a *ConsumerActor, cmd Command, resultCh <-chan R) (R, error) {
	ctx := cmd.context()

	select {
	case a.cmdCh <- cmd:
	case <-ctx.Done():
		var zero R
		return zero, ctx.Err()
	case <-a.stopCh:
		var zero R
		return zero, context.Canceled
	}

	select {
	case result := <-resultCh:
		return result, nil
	case <-ctx.Done():
		var zero R
		return zero, ctx.Err()
	case <-a.stopCh:
		var zero R
		return zero, context.Canceled
	}
}
