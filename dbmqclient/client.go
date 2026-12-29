// Package dbmqclient 使消费者经由 dbmqserver 消费，不访问数据库。
//
//	client, err := dbmqclient.New(dbmqclient.Config{Addrs: []string{"mq1:7070", "mq2:7070"}})
//	consumer, err := client.NewConsumer(dbmq.ConsumerConfig{GroupID: "order"})
//
// 得到的 Consumer 与 dbmq.NewConsumer 的用法、行为相同。
// 发送不经过 server，仍使用 dbmq.Producer：消息须与业务数据在同一个事务中写入
package dbmqclient

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/notify"
	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

type Config struct {
	Addrs []string    // 各 server 的地址，如 "mq1:7070"。有多个时随机使用其中一个，不可用时自动换另一个
	Token string      // 同 dbmqserver.Config.Token
	TLS   *tls.Config // 为空则不加密
}

// serviceConfig 只使用其中一个 server，不可用时才换另一个：各 server 读到新消息的时刻略有先后，
// 轮流使用的话，收到其中一个的通知后可能从另一个拉取不到，要等到下一次空闲检查。
// 所有调用都可以安全地重试
const serviceConfig = `{
	"loadBalancingConfig": [{"pick_first": {"shuffleAddressList": true}}],
	"methodConfig": [{
		"name": [{"service": "dbmq.v1.Broker"}],
		"retryPolicy": {"maxAttempts": 4, "initialBackoff": "0.05s", "maxBackoff": "1s", "backoffMultiplier": 3, "retryableStatusCodes": ["UNAVAILABLE"]}
	}]
}`

// Client 到 dbmqserver 的连接，可供多个消费者共用
type Client struct {
	conn   *grpc.ClientConn
	broker rpc.BrokerClient
}

// New 创建客户端，在后台连接：server 尚未启动时也不返回错误
func New(config Config) (*Client, error) {
	if len(config.Addrs) == 0 {
		return nil, errors.New("dbmqclient: Config.Addrs is required")
	}
	servers := manual.NewBuilderWithScheme("dbmq")
	servers.InitialState(resolver.State{Endpoints: lo.Map(config.Addrs, func(addr string, _ int) resolver.Endpoint {
		return resolver.Endpoint{Addresses: []resolver.Address{{Addr: addr, ServerName: addr}}}
	})})
	transport := insecure.NewCredentials()
	if config.TLS != nil {
		transport = credentials.NewTLS(config.TLS)
	}
	withToken := func(ctx context.Context) context.Context {
		if config.Token == "" {
			return ctx
		}
		return metadata.AppendToOutgoingContext(ctx, rpc.TokenHeader, config.Token)
	}
	conn, err := grpc.NewClient("dbmq:///",
		grpc.WithResolvers(servers),
		grpc.WithTransportCredentials(transport),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(math.MaxInt32)), // 默认 4MB，更大的消息会一直收不到
		// 默认最长等待 2 分钟才重新连接，server 恢复后仍会长时间不消费
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 200 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 3 * time.Second}, MinConnectTimeout: 5 * time.Second}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: rpc.KeepaliveInterval, Timeout: 5 * time.Second, PermitWithoutStream: true}),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(withToken(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(withToken(ctx), desc, cc, method, opts...)
		}),
	)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, broker: rpc.NewBrokerClient(conn)}, nil
}

// defaultMinPollInterval 比直接连接数据库时的短：经由 server 时，投递的次数对数据库的负载影响很小
const defaultMinPollInterval = 50 * time.Millisecond

// NewConsumer 创建经由 server 消费的消费者。不使用 config 中的 DB、Redis 与 NotificationEnabled：总是有实时通知。
// MinPollInterval 默认为 50ms
func (c *Client) NewConsumer(config dbmq.ConsumerConfig) (*dbmq.Consumer, error) {
	config.DB, config.Redis = nil, nil
	if config.MinPollInterval == 0 {
		config.MinPollInterval = defaultMinPollInterval
	}
	return dbmq.NewConsumer(config,
		dbmq.WithConsumerRepos(&heartbeatRepo{broker: c.broker}, progressRepo{c.broker}, messageRepo{c.broker}),
		dbmq.WithConsumerNotifier(notify.New(c.watch)))
}

// Close 断开连接，须先关闭所有消费者
func (c *Client) Close() error { return c.conn.Close() }

// watch 接收新消息通知，见 notify.Receive
func (c *Client) watch(ctx context.Context, partitions []types.PartitionInfo, ready func(), notify func(types.PartitionInfo)) error {
	stream, err := c.broker.Watch(ctx, &rpc.WatchRequest{Partitions: rpc.ToPartitions(partitions)})
	if err != nil {
		return err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		if len(resp.GetPartitions()) == 0 { // 不确定哪些分区有新消息
			ready()
		}
		for _, p := range resp.GetPartitions() {
			notify(rpc.FromPartition(p))
		}
	}
}
