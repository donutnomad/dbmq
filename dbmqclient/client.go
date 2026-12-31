// Package dbmqclient 使消费者经由 dbmqserver 消费，不访问数据库。
//
// 请求由使用方用自己的 gRPC、HTTP 等客户端发送，例如 HTTP：
//
//	transport := func(ctx context.Context, request []byte) ([]byte, error) {
//		req, err := http.NewRequestWithContext(ctx, "POST", "http://mq.internal/dbmq", bytes.NewReader(request))
//		if err != nil {
//			return nil, err
//		}
//		resp, err := http.DefaultClient.Do(req)
//		if err != nil {
//			return nil, err
//		}
//		defer resp.Body.Close()
//		if resp.StatusCode != http.StatusOK {
//			return nil, errors.New(resp.Status)
//		}
//		return io.ReadAll(resp.Body)
//	}
//	consumer, err := dbmqclient.NewConsumer(transport, dbmq.ConsumerConfig{GroupID: "order"})
//
// 得到的 Consumer 与 dbmq.NewConsumer 的用法、行为相同。server 一侧的接口见 dbmqserver。
// 发送不经过 server，仍使用 dbmq.Send：消息须与业务数据在同一个事务中写入
package dbmqclient

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/notify"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/gt"
	"google.golang.org/protobuf/proto"
)

// Transport 把请求原样交给任意一个 server 的 Handle，返回其响应。会被同时调用。
//
// 地址从哪里来、使用什么负载均衡都由使用方决定，各次请求可以由不同的 server 处理，失败时可以重试。
// 须在 ctx 到期时返回，不要另设短于 15 秒的超时：没有新消息时，等待通知的请求约 10 秒才返回
type Transport func(ctx context.Context, request []byte) (response []byte, err error)

const (
	// defaultMinPollInterval 比直接连接数据库时的短：经由 server 时，投递的次数对数据库的负担影响很小
	defaultMinPollInterval = 50 * time.Millisecond
	waitTimeout            = 15 * time.Second // 等待通知的请求的时限，超过时认为 server 没有响应
)

// NewConsumer 创建经由 server 消费的消费者。不使用 config 中的 DB、Redis 与 NotificationEnabled：总是有实时通知。
// MinPollInterval 默认为 50ms
func NewConsumer(transport Transport, config dbmq.ConsumerConfig) (*dbmq.Consumer, error) {
	config.DB, config.Redis = nil, nil
	if config.MinPollInterval == 0 {
		config.MinPollInterval = defaultMinPollInterval
	}
	b := &broker{transport: transport, interval: config.MinPollInterval}
	return dbmq.NewConsumer(config,
		dbmq.WithConsumerRepos(&heartbeatRepo{broker: b}, progressRepo{b}, messageRepo{b}),
		dbmq.WithConsumerNotifier(notify.New(b.receive)))
}

// broker 一个消费者对 server 的访问
type broker struct {
	transport Transport
	interval  time.Duration
	known     atomic.Pointer[rpc.Cursor] // 已收到通知的位置
}

func (b *broker) call(ctx context.Context, req *rpc.Request) (*rpc.Response, error) {
	data, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	if data, err = b.transport(ctx, data); err != nil {
		return nil, err
	}
	resp := new(rpc.Response)
	if err := proto.Unmarshal(data, resp); err != nil {
		return nil, fmt.Errorf("dbmqclient: invalid response: %w", err)
	}
	switch resp.GetStatus() {
	case rpc.Response_OK:
		return resp, nil
	case rpc.Response_FAILED:
		return nil, errors.New(resp.GetError())
	case rpc.Response_LOST: // 前者用于拉取，后者用于提交
		return nil, fmt.Errorf("%w: %w: %s", message.ErrServerChanged, consumerprogress.ErrLost, resp.GetError())
	default:
		return nil, errors.New("dbmqclient: the response was not returned by dbmqserver")
	}
}

// receive 接收新消息通知，见 notify.Receive
func (b *broker) receive(ctx context.Context, partitions []types.PartitionInfo, ready func(), notify func(types.PartitionInfo)) error {
	req := &rpc.WaitRequest{Partitions: rpc.ToPartitions(partitions)}
	for ctx.Err() == nil { // transport 可能在取消后仍返回成功
		waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
		resp, err := b.call(waitCtx, &rpc.Request{Wait: req})
		cancel()
		if err != nil {
			return err
		}
		wait := resp.GetWait()
		req.After = wait.GetNext()
		b.known.Store(wait.GetNext())
		if wait.GetAll() {
			ready()
		}
		for _, p := range wait.GetChanged() {
			notify(rpc.FromPartition(p))
		}
		gt.SleepCtx(ctx, b.interval) // 在此期间消费者也不会再次拉取
	}
	return ctx.Err()
}
