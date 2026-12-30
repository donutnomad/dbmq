// Package dbmqserver 使消费者经由 server 消费，不再各自访问数据库：每条消息只从数据库读取一次，
// 各消费组的提交合并写入，数据库的负担不再随消费组的数量成倍增长。
//
// 本包不监听端口，由使用方用自己的 gRPC、HTTP 等框架提供接口，把收到的内容原样交给 Handle。例如 HTTP：
//
//	server, err := dbmqserver.New(dbmqserver.Config{DB: db})
//	go server.Run(ctx)
//	http.HandleFunc("POST /dbmq", func(w http.ResponseWriter, r *http.Request) {
//		request, err := io.ReadAll(r.Body)
//		if err != nil {
//			http.Error(w, err.Error(), http.StatusBadRequest)
//			return
//		}
//		w.Write(server.Handle(r.Context(), request))
//	})
//
// gRPC 只需要一个参数与返回值都是 bytes 的方法：
//
//	func (s *Service) Call(ctx context.Context, req *wrapperspb.BytesValue) (*wrapperspb.BytesValue, error) {
//		return wrapperspb.Bytes(s.server.Handle(ctx, req.GetValue())), nil
//	}
//
// 接口的要求：
//   - 须自行鉴权：能访问它的，就能消费所有消息
//   - 超时（包括中间的代理）不要短于 30 秒。没有新消息时，等待通知的请求约 10 秒才返回，提前中断会使新消息延迟
//   - 响应可能大于 4MB（单条消息很大时），gRPC 的客户端须调大 MaxCallRecvMsgSize
//
// 自带协调器，状态都在数据库中，可以同时运行多个，请求可以由其中任意一个处理；与直接连接数据库的消费者、协调器也可以同时使用。
// 消费者见 dbmqclient。发送不经过 server，仍使用 dbmq.Send：消息须与业务数据在同一个事务中写入
package dbmqserver

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
)

type Config struct {
	DB interfaces.DB // 数据库连接，要求同 dbmq.ConsumerConfig.DB

	// Coordinator 协调器的参数，都可以不填。DB 与上面的相同；LockTable 默认为 InitDB 创建的锁表；NodeAddr 默认为主机名
	Coordinator dbmq.CoordinatorConfig
}

const (
	defaultLockTable = "mq_coordinator_leader_lock"
	handleTimeout    = 30 * time.Second // 处理一个请求的最长时间，通常由消费者指定更短的
	waitTime         = 10 * time.Second // 没有新消息时，等待通知的请求多久返回。须小于 dbmqclient 的 waitTimeout
)

type Server struct {
	coordinator *dbmq.Coordinator
	heartbeats  heartbeat.Repo
	progress    consumerprogress.Repo
	messages    *messagerepo.Recent
	committer   *committer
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
		coordinator: dbmq.NewCoordinator(coordinator),
		heartbeats:  heartbeatrepo.New(db),
		progress:    progress,
		messages:    messagerepo.NewRecent(db),
		committer:   newCommitter(progress),
	}, nil
}

// Run 转发消息、协调消费者，直到 ctx 取消。只能调用一次，不运行时 Handle 不能正常工作。
//
// 停止时，等待中的请求立即返回，已收到的提交写入后才退出。使用方的接口可以同时停止，等正在处理的请求结束即可
func (s *Server) Run(ctx context.Context) {
	s.coordinator.Start()
	var background sync.WaitGroup
	background.Go(func() { s.messages.Run(ctx) })
	background.Go(func() { s.committer.run(ctx) })
	<-ctx.Done()
	background.Wait()
	s.coordinator.Stop()
}
