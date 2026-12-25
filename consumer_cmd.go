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

	Epoch int64 // 见 ConsumerActor.epoch
}
type PollSnapshotCmd struct {
	BaseCmd[PollSnapshotResult]
	Committed map[types.PartitionInfo]int64 // 从数据库读到的进度，先据此推进消费位置，可为空
	Epoch     int64                         // 读取时的 ConsumerActor.epoch，之后已 rewind 的不能再推进
}

func NewPollSnapshotCmd(ctx context.Context, committed map[types.PartitionInfo]int64, epoch int64) PollSnapshotCmd {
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

// acked 使用方确认的一批消息
type acked struct {
	seqs  map[types.PartitionInfo]int64 // 各分区最大的 seq
	epoch int64                         // 这些消息是在哪个 ConsumerActor.epoch 投递的；0 表示未知，即手工构造的消息
}

// ackedOf 忽略没有 Seq 的消息。包含不同 epoch 的消息时只取最近的
func ackedOf(messages []ConsumerMessage) acked {
	a := acked{seqs: make(map[types.PartitionInfo]int64)}
	for _, m := range messages {
		a.epoch = max(a.epoch, m.epoch)
	}
	for _, m := range messages {
		if m.Seq > 0 && (m.epoch == a.epoch || m.epoch == 0) {
			a.seqs[m.PartitionInfo()] = max(m.Seq, a.seqs[m.PartitionInfo()])
		}
	}
	return a
}

// PrepareCommitCmd 取出需要写入数据库的位置。写入在调用者 goroutine 中进行，见 ConsumerActor.commit
type PrepareCommitCmd struct {
	BaseCmd[PendingCommit]
	InTx    bool  // 是否在使用方的事务中提交
	Offsets acked // 要提交的位置；Offsets.seqs 为 nil 时提交此前确认的全部位置
}

type PendingCommit struct {
	GenerationID uint
	Offsets      map[types.PartitionInfo]int64 // 需要写入的位置；不在事务中时，还包括此前确认而未写入的
	Wanted       map[types.PartitionInfo]int64 // 不在事务中时，要提交的位置中尚未写入的
	Known        map[types.PartitionInfo]int64 // 已知写入过的位置，见 consumerprogress.Repo.Commit
	Rewound      map[types.PartitionInfo]int64 // 写入时发现数据库中的位置已回退的分区
	Epoch        int64                         // 见 ConsumerActor.epoch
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

type UpdateOffsetsCmd struct {
	BaseCmd[struct{}]
	Offsets acked
}

func NewUpdateOffsetsCmd(ctx context.Context, offsets acked) UpdateOffsetsCmd {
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
