// Package dbmqclient 使消费者经由 dbmqserver 消费，不访问数据库。
//
//	client, err := dbmqclient.New(dbmqclient.Config{Addrs: []string{"mq1:7070", "mq2:7070"}})
//	consumer, err := client.NewConsumer(dbmq.ConsumerConfig{GroupID: "order"})
//
// 地址来自 Nacos 等注册中心时，自行建立连接后传入：
//
//	conn, err := grpc.NewClient(target, append(dbmqclient.DialOptions(), 注册中心的 resolver 与加密设置...)...)
//	client, err := dbmqclient.New(dbmqclient.Config{Conn: conn})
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
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
)

// Config 中 Addrs 与 Conn 只填一个
type Config struct {
	Addrs []string    // 各 server 的地址，如 "mq1:7070"。有多个时随机使用其中一个，不可用时自动换另一个
	TLS   *tls.Config // 使用 Addrs 时的加密设置，为空则不加密

	// Conn 使用方建立的连接，用于从 Nacos 等注册中心取得地址，由使用方关闭。
	// 建立时须传入 DialOptions，并且不能换成轮流使用各 server 的负载均衡
	Conn *grpc.ClientConn

	Token string // 同 dbmqserver.Config.Token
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

// DialOptions 返回自行建立 Config.Conn 时须使用的选项，不含地址与加密。
// 缺少它们时，server 断电或重启后可能很久才恢复消费
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDefaultServiceConfig(serviceConfig),
		// 默认最长等待 2 分钟才重新连接，server 恢复后仍会长时间不消费
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 200 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 3 * time.Second}, MinConnectTimeout: 5 * time.Second}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: rpc.KeepaliveInterval, Timeout: 5 * time.Second, PermitWithoutStream: true}),
	}
}

// Client 到 dbmqserver 的连接，可供多个消费者共用
type Client struct {
	conn   *grpc.ClientConn
	owned  bool // conn 由 New 建立
	broker rpc.BrokerClient
}

// New 创建客户端，在后台连接：server 尚未启动时也不返回错误
func New(config Config) (*Client, error) {
	if (len(config.Addrs) == 0) == (config.Conn == nil) {
		return nil, errors.New("dbmqclient: exactly one of Config.Addrs and Config.Conn is required")
	}
	conn := config.Conn
	if conn == nil {
		var err error
		if conn, err = dial(config.Addrs, config.TLS); err != nil {
			return nil, err
		}
	}
	return &Client{conn: conn, owned: config.Conn == nil, broker: rpc.NewBrokerClient(brokerConn{conn, config.Token})}, nil
}

func dial(addrs []string, tlsConfig *tls.Config) (*grpc.ClientConn, error) {
	servers := manual.NewBuilderWithScheme("dbmq")
	servers.InitialState(resolver.State{Endpoints: lo.Map(addrs, func(addr string, _ int) resolver.Endpoint {
		return resolver.Endpoint{Addresses: []resolver.Address{{Addr: addr, ServerName: addr}}}
	})})
	transport := insecure.NewCredentials()
	if tlsConfig != nil {
		transport = credentials.NewTLS(tlsConfig)
	}
	return grpc.NewClient("dbmq:///", append(DialOptions(), grpc.WithResolvers(servers), grpc.WithTransportCredentials(transport))...)
}

// brokerConn 为每次调用加上令牌，并取消接收大小的限制：默认 4MB，更大的消息会一直收不到
type brokerConn struct {
	conn  *grpc.ClientConn
	token string
}

func (c brokerConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	return c.conn.Invoke(c.withToken(ctx), method, args, reply, append(opts, grpc.MaxCallRecvMsgSize(math.MaxInt32))...)
}

func (c brokerConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return c.conn.NewStream(c.withToken(ctx), desc, method, opts...)
}

func (c brokerConn) withToken(ctx context.Context) context.Context {
	if c.token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, rpc.TokenHeader, c.token)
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

// Close 断开连接，须先关闭所有消费者。不关闭 Config.Conn
func (c *Client) Close() error {
	if !c.owned {
		return nil
	}
	return c.conn.Close()
}

// watch 接收新消息通知，见 notify.Receive
func (c *Client) watch(ctx context.Context, partitions []types.PartitionInfo, ready func(), notify func(types.PartitionInfo)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.broker.Watch(ctx, &rpc.WatchRequest{Partitions: rpc.ToPartitions(partitions)})
	if err != nil {
		return err
	}
	if _, err := stream.Recv(); err != nil { // 第一个响应表示已开始监听
		return err
	}
	ready()
	// 地址变化而换用其他 server 时，gRPC 会保留原连接上的流，须主动结束，否则收到的仍是原来的 server 的通知
	go func() {
		c.conn.WaitForStateChange(ctx, connectivity.Ready)
		cancel()
	}()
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
