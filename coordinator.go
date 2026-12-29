package dbmq

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	leader "github.com/donutnomad/dbleader"
	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
)

const leaderLockName = "dbmq:coordinator"

type CoordinatorConfig struct {
	// LockTable dbleader 所在的表名（必填），如 mq_coordinator_leader_lock（由 InitDB 创建）。使用其他表名时先调用 AdminClient.InitLeaderLock。
	// 同一个库的所有协调器必须相同：不同时各有一个 Leader，会不停地互相触发重新均衡
	LockTable              string
	NodeAddr               string        // 节点地址标识（必填），用于在锁表中辨认 Leader。会附加随机后缀，各实例相同也能正确选主
	DB                     interfaces.DB // 数据库连接
	HeartbeatTimeout       time.Duration // 消费者心跳超时时间，超过此时间认为消费者已死亡，默认 30 秒。须明显大于所有消费者的 HeartbeatInterval，否则消费停摆
	RebalanceInterval      time.Duration // 重新均衡检查间隔
	RebalanceTimeout       time.Duration // 重新均衡操作的上下文超时时间
	RetentionCheckInterval time.Duration // 消息保留清理检查间隔
	DefaultRetentionAge    time.Duration // 没有特定保留策略的Topic的默认保留时间，默认 7 天，负数为永久保留
	HeartbeatRetentionAge  time.Duration // 消费者心跳记录保留时长,超过此时长的心跳记录会被清理，默认 7 天，负数为永久保留，不短于 HeartbeatTimeout。没有正常关闭（崩溃、断电）的消费者，在其记录删除之前，所在消费组未消费的消息不会清理，以免短暂故障时丢失；不再使用的消费组可在管理接口中删除
	RelayInterval          time.Duration // Leader 检查收件箱的间隔，决定消息从提交到可消费的附加延迟，默认 20ms
	// Redis 用于通知消费者有新消息（可选），支持单机、Sentinel、Cluster。不设置时，空闲的消费者最多晚 5 秒收到新消息。
	// 须与消费者的 ConsumerConfig.Redis 是同一个，并且每个协调器都设置。不要使用 redis.Ring：分片全部宕机时它会 panic。
	// 不要关闭读超时（ReadTimeout 设为 -1）：Redis 主机挂起而连接没有断开时，通知会一直阻塞，恢复后也不再有通知。
	// 频道名只含 Topic 与分区：多套部署共用一个 Redis（包括只是 db 编号不同）且 Topic 同名时，会互相唤醒对方的消费者，
	// 不影响收发，但会增加数据库的负载，应使用不同的 Redis 或 Topic 名称
	Redis redis.UniversalClient
}

func (cfg *CoordinatorConfig) validate() {
	if cfg.RebalanceInterval <= 0 { // 重平衡间隔
		cfg.RebalanceInterval = 10 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 { // 消费心跳时间
		cfg.HeartbeatTimeout = 30 * time.Second
	}
	if cfg.DefaultRetentionAge == 0 { // 消息保留: 默认7天保留期
		cfg.DefaultRetentionAge = 7 * 24 * time.Hour
	} else if cfg.DefaultRetentionAge < 0 {
		cfg.DefaultRetentionAge = math.MaxInt64
	}
	if cfg.RetentionCheckInterval <= 0 { // 消息保留: 默认每小时检查一次
		cfg.RetentionCheckInterval = 1 * time.Hour
	}
	if cfg.RebalanceTimeout <= 0 {
		cfg.RebalanceTimeout = 15 * time.Second
	}
	if cfg.RelayInterval <= 0 {
		cfg.RelayInterval = 20 * time.Millisecond
	}
	if cfg.HeartbeatRetentionAge == 0 { // 心跳记录保留: 默认7天
		cfg.HeartbeatRetentionAge = 7 * 24 * time.Hour
	} else if cfg.HeartbeatRetentionAge < 0 {
		cfg.HeartbeatRetentionAge = math.MaxInt64
	}
	// 不能删除在线消费者的心跳：清理消息时会当作没有消费者，删除它们尚未消费的消息
	cfg.HeartbeatRetentionAge = max(cfg.HeartbeatRetentionAge, cfg.HeartbeatTimeout)
}

// Coordinator 转发收件箱中的消息，并处理重平衡与清理
// 重平衡和清理仅由 Leader 执行；每个实例都转发消息，Leader 切换期间消费不会停顿
type Coordinator struct {
	repos
	config  CoordinatorConfig // 配置
	manager *leader.Manager   // dbleader 管理器，负责 leader 选举和续约
	relayer *relayer

	mu      sync.Mutex    // 保护启动与停止
	waiting chan struct{} // 正在等待数据库恢复可写，Stop 时关闭
	running bool
}

// NewCoordinator 创建一个新的协调器 NodeAddr 是必填参数
func NewCoordinator(config CoordinatorConfig) *Coordinator {
	if config.LockTable == "" {
		panic("CoordinatorConfig.LockTable is required for leader election")
	}
	if config.NodeAddr == "" {
		panic("CoordinatorConfig.NodeAddr is required for leader election")
	}
	config.DB = interfaces.Plain(config.DB)
	if config.DB == nil {
		panic("CoordinatorConfig.DB is required")
	}
	config.validate()

	repos, inboxRepo := newRepos(config.DB), inboxrepo.New(config.DB)
	manager := leader.NewManager(leader.NewMysqlLockStore(config.DB, config.LockTable), leaderLockName, instanceAddr(config.NodeAddr), []leader.LeaderTask{
		newCoordinatorTask(&config, repos),
		newCleanerTask(&config, repos),
		&inboxCleaner{inboxRepo},
	})
	notify := func([]types.PartitionInfo) {}
	if !lo.IsNil(config.Redis) { // 也可能是没有赋值的 *redis.Client 变量
		notify = (&publisher{redis: config.Redis}).publish
	}
	return &Coordinator{
		config:  config,
		repos:   repos,
		manager: manager,
		relayer: newRelayer(inboxRepo, config.RelayInterval, manager.IsLeader, notify),
	}
}

// instanceAddr 返回本实例在锁表中的标识。锁的归属只按它判断：两个实例相同时都会成为 Leader，不停地互相触发重新均衡。
// 过长的地址会被截断，否则写不进锁表的 leader_ip VARCHAR(64)，永远选不出 Leader
func instanceAddr(nodeAddr string) string {
	addr := []rune(nodeAddr)
	return string(addr[:min(len(addr), 55)]) + "#" + uuid.NewString()[:8]
}

// Start 启动协调器。确认连接的是主库后才开始工作：账号有 SUPER 权限时，写入从库会破坏主从一致。
// 连接的是只读实例或无法连接时记录错误，在后台重试
func (c *Coordinator) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiting != nil || c.running {
		return
	}
	err := c.checkDB()
	if err == nil {
		c.start()
		return
	}
	stop := make(chan struct{})
	c.waiting = stop
	go func() {
		for logged := error(nil); err != nil; err = c.checkDB() {
			if logged == nil || errors.Is(err, interfaces.ErrReadOnly) != errors.Is(logged, interfaces.ErrReadOnly) {
				logger.GetLogger().Error("协调器尚未工作：无法确认数据库是可写的主库且会话设置正确，将持续重试", "component", "coordinator", "error", err)
				logged = err
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
			}
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.waiting == stop { // 否则已经 Stop
			c.waiting = nil
			c.start()
		}
	}()
}

func (c *Coordinator) checkDB() error {
	if err := interfaces.ConfirmWritable(c.config.DB); err != nil {
		return err
	}
	return interfaces.CheckSession(context.Background(), c.config.DB)
}

func (c *Coordinator) start() {
	c.running = true
	c.manager.Online() // Stop 会使其下线
	c.manager.Start()
	c.relayer.start()
}

func (c *Coordinator) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiting != nil { // 尚未启动
		close(c.waiting)
		c.waiting = nil
		return
	}
	c.running = false
	c.manager.Stop()
	c.manager.Offline() // 任务已全部退出，释放锁，其他实例无需等锁过期即可接管
	c.relayer.stop()
}

func (c *Coordinator) IsLeader() bool {
	return c.manager.IsLeader()
}

// CleanupExpiredMessages 立即删除过期的消息与心跳记录，直到全部清理完。Leader 会自动定期清理，通常不需要调用。
//
// 数据库停机时间超过 HeartbeatRetentionAge 的，恢复后须等 HeartbeatTimeout 再调用：在线的消费者更新心跳之前，它们尚未消费的消息会被清理
func (c *Coordinator) CleanupExpiredMessages(ctx context.Context) error {
	if err := interfaces.CheckSession(ctx, c.config.DB); err != nil {
		return err
	}
	return newCleanerTask(&c.config, c.repos).clean(ctx)
}

type repos struct {
	topicRepo            topic.Repo
	messageRepo          message.Repo
	heartbeatRepo        heartbeat.Repo
	groupRepo            consumergroup.Repo
	progressRepo         consumerprogress.Repo
	manualAssignmentRepo manualassignment.Repo
}

func newRepos(db interfaces.DB) repos {
	return repos{
		topicRepo:            topicrepo.New(db),
		messageRepo:          messagerepo.New(db),
		heartbeatRepo:        heartbeatrepo.New(db),
		groupRepo:            consumergrouprepo.New(db),
		progressRepo:         consumerprogressrepo.New(db),
		manualAssignmentRepo: manualassignmentrepo.New(db),
	}
}
