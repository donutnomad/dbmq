//go:build integration

// Package regression 针对真实 MySQL（可选 Redis）的回归集成测试，不依赖 Docker。
//
// 每个用例创建独立的临时库 dbmq_regression_*，结束后删除；不会触碰其他库，也不会 FLUSH Redis。
// 用例断言的是“正确行为”，因此对应 BUG 修复前会失败，修复后转绿。
//
//	export DBMQ_TEST_MYSQL_DSN='user:pass@tcp(host:3306)/'   # 未设置则全部跳过
//	export DBMQ_TEST_REDIS_ADDR='host:6379'                  # 可选，未设置则跳过 Redis 用例
//	export DBMQ_TEST_REDIS_CLUSTER_ADDRS='host:7000,host:7001' # 可选，未设置则跳过 Redis Cluster 用例
//	go test -tags=integration -parallel 6 -v ./tests/regression/
package regression

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	envMySQLDSN  = "DBMQ_TEST_MYSQL_DSN"
	envRedisAddr = "DBMQ_TEST_REDIS_ADDR"

	envRedisClusterAddrs = "DBMQ_TEST_REDIS_CLUSTER_ADDRS"

	readyTimeout = 30 * time.Second
	pollWait     = 100 * time.Millisecond
)

var dbSeq atomic.Int64

// openDB 打开连接池；sessionVars 为成对的会话变量名与值
func openDB(t *testing.T, dbName string, sessionVars ...string) *gorm.DB {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName = dbName
	cfg.ParseTime = true
	cfg.Loc = time.Local
	for i := 0; i+1 < len(sessionVars); i += 2 {
		if cfg.Params == nil {
			cfg.Params = map[string]string{}
		}
		cfg.Params[sessionVars[i]] = sessionVars[i+1]
	}

	db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(8) // 控制并行用例的总连接数
	sqlDB.SetMaxIdleConns(8) // 默认只保留 2 个空闲连接，反复建连会耗尽本机端口
	return db
}

func closeDB(db *gorm.DB) {
	if sqlDB, err := db.DB(); err == nil {
		_ = sqlDB.Close()
	}
}

// newEmptyDB 为当前用例创建独立的空临时库
func newEmptyDB(t *testing.T) *gorm.DB {
	t.Helper()
	if os.Getenv(envMySQLDSN) == "" {
		t.Skipf("%s 未设置", envMySQLDSN)
	}
	name := fmt.Sprintf("dbmq_regression_%d_%d_%d", time.Now().UnixNano(), os.Getpid(), dbSeq.Add(1))
	root := openDB(t, "")
	defer closeDB(root)
	require.NoError(t, root.Exec("CREATE DATABASE "+name+" CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci").Error)
	t.Cleanup(func() {
		root := openDB(t, "")
		defer closeDB(root)
		if err := root.Exec("DROP DATABASE " + name).Error; err != nil {
			t.Errorf("清理临时库 %s 失败: %v", name, err)
		}
	})

	db := openDB(t, name)
	t.Cleanup(func() { closeDB(db) })
	return db
}

// newDB 创建临时库并初始化表结构
func newDB(t *testing.T) *gorm.DB {
	t.Helper()
	db := newEmptyDB(t)
	require.NoError(t, dbmq.NewAdminClient(db).InitDB())
	return db
}

// seqsOf 返回分区中已编号消息的 seq，升序
func seqsOf(t *testing.T, db *gorm.DB, topic string, partition uint) []int64 {
	t.Helper()
	ms, err := fetchFrom(context.Background(), messagerepo.New(db), topic, partition, 0, 10000)
	require.NoError(t, err)
	seqs := make([]int64, len(ms))
	for i, m := range ms {
		seqs[i] = m.Seq
	}
	return seqs
}

// backdate 将所有消息的创建时间改为 days 天前
func backdate(t *testing.T, db *gorm.DB, days int) {
	t.Helper()
	for _, table := range []string{"mq_messages", "mq_message_batches"} {
		require.NoError(t, db.Exec("UPDATE "+table+" SET created_at = DATE_SUB(NOW(), INTERVAL ? DAY)", days).Error)
	}
}

// assignAll 不启动协调器，直接为所有已提交消息编号
func assignAll(t *testing.T, db *gorm.DB) {
	t.Helper()
	repo := messagerepo.New(db)
	for {
		n, err := repo.AssignSeqs(context.Background(), 1000)
		require.NoError(t, err)
		if n == 0 {
			return
		}
	}
}

func createTopic(t *testing.T, db *gorm.DB, name string, partitions int, cfg *dbmq.TopicConfig) {
	t.Helper()
	require.NoError(t, dbmq.NewAdminClient(db).CreateTopic(context.Background(),
		dbmq.NewTopicRequest{Name: name, NumPartitions: partitions, Config: cfg}))
}

func newCoordinator(db *gorm.DB) *dbmq.Coordinator {
	return newCoordinatorTimeout(db, 5*time.Second)
}

func newCoordinatorTimeout(db *gorm.DB, heartbeatTimeout time.Duration) *dbmq.Coordinator {
	return dbmq.NewCoordinator(dbmq.CoordinatorConfig{
		LockTable: "mq_coordinator_leader_lock", NodeAddr: "regression", DB: db,
		HeartbeatTimeout: heartbeatTimeout, RebalanceInterval: time.Second,
	})
}

func startCoordinator(t *testing.T, db *gorm.DB) {
	t.Helper()
	startCoordinatorTimeout(t, db, 5*time.Second)
}

func startCoordinatorTimeout(t *testing.T, db *gorm.DB, heartbeatTimeout time.Duration) {
	t.Helper()
	c := newCoordinatorTimeout(db, heartbeatTimeout)
	c.Start()
	t.Cleanup(c.Stop)
}

func startConsumer(t *testing.T, cfg dbmq.ConsumerConfig, topics ...string) *dbmq.Consumer {
	t.Helper()
	cfg.HeartbeatInterval = 500 * time.Millisecond
	c, err := dbmq.NewConsumer(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c.SubscribeTopics(topics...)
	return c
}

func waitReady(t *testing.T, consumers ...*dbmq.Consumer) {
	t.Helper()
	for _, c := range consumers {
		require.Eventually(t, c.IsReady, readyTimeout, 50*time.Millisecond, "消费者 %s 未就绪", c.ID())
	}
}

func newProducer(t *testing.T, db *gorm.DB) *dbmq.Producer {
	t.Helper()
	p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db})
	require.NoError(t, err)
	return p
}

func send(t *testing.T, p *dbmq.Producer, topic string, n int) []int64 {
	t.Helper()
	ids := make([]int64, 0, n)
	for i := range n {
		r, err := p.Send(context.Background(), dbmq.ProducerMessage{Topic: topic, Value: fmt.Appendf(nil, `{"n":%d}`, i+1)})
		require.NoError(t, err)
		ids = append(ids, r.Offset)
	}
	return ids
}

func poll(t *testing.T, c *dbmq.Consumer) []dbmq.ConsumerMessage {
	t.Helper()
	ms, err := c.Poll(context.Background(), pollWait)
	require.NoError(t, err)
	return ms
}

// pollBatch 拉取到恰好 n 条消息的一批，此前投递的消息均不得已提交。
// Poll 有消息就返回，刚发送的消息可能只编号了一部分，因此反复拉取直到凑齐。
// 各分区按自己的投递时间重投，首次投递错开后可能一直交替返回，因此凑不齐时先等到都可以重投。
func pollBatch(t *testing.T, c *dbmq.Consumer, n int) []dbmq.ConsumerMessage {
	t.Helper()
	var ms []dbmq.ConsumerMessage
	require.Eventually(t, func() bool {
		var err error
		ms, err = c.Poll(context.Background(), pollWait)
		if err == nil && len(ms) >= n {
			return true
		}
		time.Sleep(pollWait)
		return false
	}, readyTimeout, 10*time.Millisecond)
	require.Len(t, ms, n)
	return ms
}

// partitionsOf 返回一批消息涉及的分区
func partitionsOf(ms []dbmq.ConsumerMessage) map[uint]bool {
	r := map[uint]bool{}
	for _, m := range ms {
		r[m.Partition] = true
	}
	return r
}

// waitOwned 等待消费者本地实际可拉取的分区数等于 n（要求各分区都有未提交消息）
func waitOwned(t *testing.T, c *dbmq.Consumer, n int) map[uint]bool {
	t.Helper()
	var owned map[uint]bool
	require.Eventually(t, func() bool {
		ms, err := c.Poll(context.Background(), 0)
		owned = partitionsOf(ms)
		return err == nil && len(owned) == n
	}, readyTimeout, 100*time.Millisecond)
	return owned
}

// assignment 读取协调器写入的分区分配，格式 topic/partition
func assignment(t *testing.T, db *gorm.DB, group, consumer string) []string {
	t.Helper()
	var hb heartbeatrepo.HeartbeatPO
	require.NoError(t, db.Where("group_id = ? AND consumer_id = ?", group, consumer).First(&hb).Error)
	r := make([]string, 0, len(hb.AssignedPartitions))
	for _, p := range hb.AssignedPartitions {
		r = append(r, fmt.Sprintf("%s/%d", p.Topic, p.Partition))
	}
	sort.Strings(r)
	return r
}

// waitNumbered 等待已发送的消息全部编号，此后一次 Poll 即可收到全部
func waitNumbered(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int64
		return db.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE last_seq IS NULL").Scan(&n).Error == nil && n == 0
	}, readyTimeout, 5*time.Millisecond)
}

func committed(t *testing.T, db *gorm.DB, group, topic string, partition uint) int64 {
	t.Helper()
	var p consumerprogressrepo.ProgressPO
	require.NoError(t, db.Where("group_id = ? AND topic = ? AND `partition` = ?", group, topic, partition).First(&p).Error)
	return p.LastConsumedSeq
}

// sqlHook 在每条语句执行之后调用 fn，作为 gorm 的 Logger 使用
type sqlHook struct {
	logger.Interface
	fn func(sql string, elapsed time.Duration)
}

func (h *sqlHook) Trace(_ context.Context, begin time.Time, fc func() (string, int64), _ error) {
	elapsed := time.Since(begin)
	sql, _ := fc()
	h.fn(sql, elapsed)
}

func (h *sqlHook) LogMode(logger.LogLevel) logger.Interface { return h }

// commitAll 写入消费进度，不核对数据库实例
func commitAll(ctx context.Context, repo consumerprogress.Repo, group string, generation uint, seqs map[types.PartitionInfo]int64) error {
	_, err := repo.Commit(ctx, group, generation, "", lo.MapValues(seqs, func(seq int64, _ types.PartitionInfo) consumerprogress.Offset {
		return consumerprogress.Offset{Seq: seq, Known: -1}
	}))
	return err
}

func commitAt(ctx context.Context, repo consumerprogress.Repo, group string, generation uint, p types.PartitionInfo, seq int64) error {
	return commitAll(ctx, repo, group, generation, map[types.PartitionInfo]int64{p: seq})
}

// registerAt 登记起始位置
func registerAt(ctx context.Context, repo consumerprogress.Repo, group string, generation uint, p types.PartitionInfo, seq, start int64) error {
	return repo.BatchCommitOffsetsWithWatermark(ctx, group, generation, map[types.PartitionInfo]consumerprogress.ProgressWithWatermark{
		p: {LastConsumedSeq: seq, SubscriptionStartWatermark: start},
	})
}

// fetchFrom 拉取一个分区的消息
func fetchFrom(ctx context.Context, repo message.Repo, topic string, partition uint, afterSeq int64, limit int) ([]*message.Message, error) {
	ms, _, err := repo.FetchBatch(ctx, "", []message.FetchRequest{{Topic: topic, Partition: partition, AfterSeq: afterSeq, Limit: limit}})
	return ms, err
}

func serverUUID(t *testing.T, db *gorm.DB) (id string) {
	require.NoError(t, db.Raw("SELECT @@server_uuid").Scan(&id).Error)
	return id
}
