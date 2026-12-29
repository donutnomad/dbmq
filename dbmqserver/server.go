// Package dbmqserver 使消费者经由 gRPC 消费，不再各自访问数据库。
//
//	server, err := dbmqserver.New(dbmqserver.Config{DB: db, Listen: ":7070"})
//	err = server.Run(ctx)
//
// 每条消息只从数据库读取一次，各消费组的提交合并写入，因此数据库的负载不再随消费组的数量成倍增长。
//
// server 自带协调器，状态都在数据库中，可以同时运行多个；与直接连接数据库的消费者、协调器也可以同时使用。
// 消费者见 dbmqclient。发送不经过 server，仍使用 dbmq.Producer：消息须与业务数据在同一个事务中写入
package dbmqserver

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Config struct {
	DB     interfaces.DB // 数据库连接，要求同 dbmq.ConsumerConfig.DB
	Listen string        // 监听地址，如 ":7070"
	Token  string        // 不为空时，消费者的 dbmqclient.Config.Token 须与之相同。没有设置 TLS 时以明文传输
	TLS    *tls.Config   // 为空则不加密

	// Coordinator 协调器的参数，都可以不填。DB 与上面的相同；LockTable 默认为 InitDB 创建的锁表；NodeAddr 默认为主机名
	Coordinator dbmq.CoordinatorConfig
}

const (
	defaultLockTable = "mq_coordinator_leader_lock"
	callTimeout      = 30 * time.Second // 单次调用的最长时间，通常由消费者指定更短的
	stopTimeout      = 5 * time.Second  // 停止时等待正在进行的调用的时间
)

type Server struct {
	rpc.UnimplementedBrokerServer
	config      Config
	coordinator *dbmq.Coordinator
	heartbeats  heartbeat.Repo
	progress    consumerprogress.Repo
	messages    *messagerepo.Recent
	committer   *committer
	stopping    chan struct{} // 开始停止时关闭
}

// New 创建 server。连接的是只读实例时返回 dbmq.ErrReadOnly，会话设置会漏读消息时也返回错误。须先用 AdminClient.InitDB 创建表
func New(config Config) (*Server, error) {
	db := interfaces.Plain(config.DB)
	if db == nil {
		return nil, errors.New("dbmqserver: Config.DB is required")
	}
	if err := interfaces.CheckWritable(db); err != nil {
		return nil, err
	}
	if err := interfaces.CheckSession(context.Background(), db); errors.Is(err, interfaces.ErrBadSession) {
		return nil, err
	}

	coordinator := config.Coordinator
	coordinator.DB = config.DB
	if coordinator.LockTable == "" {
		coordinator.LockTable = defaultLockTable
	}
	if coordinator.NodeAddr == "" {
		if coordinator.NodeAddr, _ = os.Hostname(); coordinator.NodeAddr == "" {
			coordinator.NodeAddr = "dbmqserver"
		}
	}
	progress := consumerprogressrepo.New(db)
	return &Server{
		config:      config,
		coordinator: dbmq.NewCoordinator(coordinator),
		heartbeats:  heartbeatrepo.New(db),
		progress:    progress,
		messages:    messagerepo.NewRecent(db),
		committer:   newCommitter(progress),
		stopping:    make(chan struct{}),
	}, nil
}

// Run 监听 Config.Listen 并提供服务，直到 ctx 取消。只能调用一次
func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.config.Listen)
	if err != nil {
		return err
	}
	return s.Serve(ctx, listener)
}

// Serve 同 Run，使用已有的 listener
func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	s.coordinator.Start()
	defer s.coordinator.Stop()

	background, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	go s.messages.Run(background)
	go s.committer.run(background)

	server := grpc.NewServer(s.options()...)
	rpc.RegisterBrokerServer(server, s)
	defer server.Stop()
	stopped := make(chan struct{})
	defer context.AfterFunc(ctx, func() {
		defer close(stopped)
		close(s.stopping)
		timer := time.AfterFunc(stopTimeout, server.Stop)
		defer timer.Stop()
		server.GracefulStop()
	})()
	if err := server.Serve(listener); ctx.Err() == nil {
		return err
	}
	<-stopped
	return nil
}

func (s *Server) options() []grpc.ServerOption {
	options := []grpc.ServerOption{
		// 及时发现已断电或断网的消费者，否则它们的通知一直保留
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: rpc.KeepaliveInterval / 2, PermitWithoutStream: true}),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := s.authorize(ctx); err != nil {
				return nil, err
			}
			ctx, cancel := context.WithTimeout(ctx, callTimeout)
			defer cancel()
			resp, err := handler(ctx, req)
			return resp, rpc.ToStatus(err)
		}),
		grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := s.authorize(stream.Context()); err != nil {
				return err
			}
			return handler(srv, stream)
		}),
	}
	if s.config.TLS != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(s.config.TLS)))
	}
	return options
}

func (s *Server) authorize(ctx context.Context) error {
	if s.config.Token == "" {
		return nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get(rpc.TokenHeader); len(got) == 1 && subtle.ConstantTimeCompare([]byte(got[0]), []byte(s.config.Token)) == 1 {
		return nil
	}
	return status.Error(codes.Unauthenticated, "invalid token")
}
