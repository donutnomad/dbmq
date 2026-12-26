package dbmqapi

import (
	"cmp"
	"context"
	"embed"
	"fmt"
	"log/slog"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"

	"github.com/gin-gonic/gin"
)

//go:embed all:static
var staticFS embed.FS

// ServerConfig 服务器配置
type ServerConfig struct {
	DB            interfaces.DB
	Port          int
	Host          string
	DashboardPath string            // Dashboard UI 挂载路径，必须以 /ui 结尾，默认 EmbeddedDashboardPath
	APIHandler    []gin.HandlerFunc // API 前置中间件，传 nil 则无中间件
	AccessToken   string            // 访问令牌，为空则不校验
}

type Server struct {
	config    ServerConfig
	deps      *Deps
	engine    gin.IRouter
	server    *http.Server
	startTime time.Time

	registerOnce sync.Once
}

func newDeps(db interfaces.DB) *Deps {
	now := time.Now()
	db = interfaces.Plain(db)
	producer, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db}) // 用于重发消息
	if err != nil {                                                // 监控仍可使用
		slog.Error("DBMQ API is connected to a read-only database, write operations will fail", "error", err)
	}
	return &Deps{
		DB:                   db,
		TopicQuery:           query.NewTopicQuery(db),
		ConsumerQuery:        query.NewConsumerQuery(db),
		MessageQuery:         query.NewMessageQuery(db),
		ClusterQuery:         query.NewClusterQuery(db),
		AdminClient:          dbmq.NewAdminClient(db),
		Producer:             producer,
		ManualAssignmentRepo: manualassignmentrepo.New(db),
		ConsumerGroupRepo:    consumergrouprepo.New(db),
		HeartbeatRepo:        heartbeatrepo.New(db),
		ProgressRepo:         consumerprogressrepo.New(db),
		StartTime:            func() int64 { return now.Unix() },
	}
}

func NewServer(config ServerConfig) (*Server, error) {
	db := interfaces.Plain(config.DB)
	if db == nil {
		return nil, fmt.Errorf("database connection is required")
	}
	if config.Port == 0 {
		config.Port = 8080
	}
	if config.Host == "" {
		config.Host = "localhost"
	}
	config.DashboardPath = cmp.Or(strings.TrimRight(config.DashboardPath, "/"), EmbeddedDashboardPath)
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery())
	engine.Use(corsMiddleware())
	engine.Use(loggingMiddleware())
	return &Server{
		config:    config,
		startTime: time.Now(),
		deps:      newDeps(db),
		engine:    engine,
		server: &http.Server{
			Addr:         fmt.Sprintf("%s:%d", config.Host, config.Port),
			Handler:      engine,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  60 * time.Second,
		},
	}, nil
}

// RegisterAPIs 注册接口与前端。接口同时挂载到 /dbmq/api/v1 与前端推导出的地址（DashboardPath 父路径下的 api）
// 不自行启动服务、只使用 Engine 时调用；Start 会自动调用，重复调用无效
func (s *Server) RegisterAPIs() {
	s.registerOnce.Do(s.registerAPIs)
}

func (s *Server) registerAPIs() {
	apiPaths := []string{"/dbmq/api/v1/", path.Join(path.Dir(s.config.DashboardPath), "api")}
	registerAPIs(s.engine, s.config.DashboardPath, apiPaths, s.config.AccessToken, s.deps, s.config.APIHandler...)
}

func (s *Server) Start() error {
	s.RegisterAPIs()
	slog.Info("starting DBMQ API server", "addr", s.server.Addr)
	return s.server.ListenAndServe()
}

// Stop 停止服务器
func (s *Server) Stop(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

// Engine 返回 gin 引擎（用于测试或自定义路由）
func (s *Server) Engine() gin.IRoutes {
	return s.engine
}

// Deps 返回依赖（用于测试）
func (s *Server) Deps() *Deps {
	return s.deps
}
