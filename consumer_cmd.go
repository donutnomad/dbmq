package dbmq

import (
	"context"
	"time"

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
	Unconfirmed   map[types.PartitionInfo]int64
	UnconfirmedAt time.Time
}
type PollSnapshotCmd struct {
	BaseCmd[PollSnapshotResult]
	Committed map[types.PartitionInfo]int64 // 从数据库读到的进度，先据此推进消费位置，可为空
}

func NewPollSnapshotCmd(ctx context.Context, committed map[types.PartitionInfo]int64) PollSnapshotCmd {
	return PollSnapshotCmd{BaseCmd: NewBaseCmd[PollSnapshotResult](ctx), Committed: committed}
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

// PrepareTxCommitCmd 为在使用方的事务中提交做准备，见 ConsumerActor.commitInTx
type PrepareTxCommitCmd struct {
	BaseCmd[TxCommit]
	Offsets map[types.PartitionInfo]int64 // 为 nil 时提交此前确认的全部位置
}

type TxCommit struct {
	GenerationID uint
	Offsets      map[types.PartitionInfo]int64 // 需要写入的位置
}

func NewPrepareTxCommitCmd(ctx context.Context, offsets map[types.PartitionInfo]int64) PrepareTxCommitCmd {
	return PrepareTxCommitCmd{BaseCmd: NewBaseCmd[TxCommit](ctx), Offsets: offsets}
}

type CommitCmd struct{ BaseCmd[error] }

func NewCommitCmd(ctx context.Context) CommitCmd {
	return CommitCmd{BaseCmd: NewBaseCmd[error](ctx)}
}

type UpdateOffsetsCmd struct {
	BaseCmd[struct{}]
	Offsets map[types.PartitionInfo]int64
}

func NewUpdateOffsetsCmd(ctx context.Context, offsets map[types.PartitionInfo]int64) UpdateOffsetsCmd {
	return UpdateOffsetsCmd{BaseCmd: NewBaseCmd[struct{}](ctx), Offsets: offsets}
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
