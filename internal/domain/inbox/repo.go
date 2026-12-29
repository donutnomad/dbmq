package inbox

import (
	"context"
	"errors"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/types"
)

// ErrUnknownTopic 表示发送的消息中有不存在的 Topic，全部没有写入
var ErrUnknownTopic = errors.New("unknown topic")

// Repo 收件箱：生产者在自己的事务中把消息写入收件箱，再由协调器转发到消息表，转发后才可消费
type Repo interface {
	// Add 写入待转发的消息，要么全部写入，要么全部不写入。有 Topic 不存在时返回 ErrUnknownTopic
	Add(ctx context.Context, messages []*message.Message) error
	// Relay 按写入顺序转发最多 limit 条已提交的消息，返回转发的数量与涉及的分区。
	// 多个实例可以同时运行，由数据库的行锁保证每条只转发一次且不乱序；同一个实例不能并发调用
	Relay(ctx context.Context, limit int) (n int, partitions []types.PartitionInfo, err error)
	// DeleteRelayed 分批删除已转发的消息，直到删完
	DeleteRelayed(ctx context.Context) error
}
