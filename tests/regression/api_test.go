//go:build integration

package regression

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/dbmqapi"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/gin-gonic/gin"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const uiPath = dbmqapi.EmbeddedDashboardPath

// newAPI 返回发送请求的函数；data 不为 nil 时解析响应中的 data 字段
func newAPI(t *testing.T, db *gorm.DB) func(method, path, body string, data any) int {
	t.Helper()
	engine := gin.New()
	dbmqapi.RegisterAPIs(engine, uiPath, "/console/dbmq/api", "", db)
	return func(method, path, body string, data any) int {
		t.Helper()
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest(method, "/console/dbmq/api"+path, strings.NewReader(body)))
		if data != nil {
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			resp := struct{ Data any }{data}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		}
		return rec.Code
	}
}

// 有消费组订阅的 Topic 不能删除：不区分大小写，在线但尚无进度的也算。
func TestAPI_DeleteTopicSubscribed(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	for _, topic := range []string{"Progress", "Online", "free"} {
		createTopic(t, db, topic, 1, nil)
	}
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', 'progress', 0, 1, 1)").Error)
	require.NoError(t, heartbeatrepo.New(db).Upsert(bg, "new", "c", []string{"online"}))

	assert.Equal(t, http.StatusConflict, call("DELETE", "/topics/progress", "", nil))
	assert.Equal(t, http.StatusConflict, call("DELETE", "/topics/Online", "", nil))
	assert.Equal(t, http.StatusOK, call("DELETE", "/topics/free", "", nil))
}

// 参数错误须明确报错，而不是当作 0 或忽略。
func TestAPI_InvalidInput(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "t", 1, nil)
	require.Equal(t, http.StatusOK, call("POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"t","partition":0}`, nil))

	assert.Equal(t, http.StatusBadRequest, call("GET", "/topics/t/partitions/abc/stats", "", nil))
	assert.Equal(t, http.StatusBadRequest, call("DELETE", "/manual-assignments/1.9", "", nil))
	assert.Equal(t, http.StatusBadRequest, call("GET", "/topics/t/messages?from_time=yesterday", "", nil))
	assert.Equal(t, http.StatusNotFound, call("GET", "/topics/missing", "", nil))
	assert.Equal(t, http.StatusNotFound, call("POST", "/consumer-groups/missing/rebalance", "", nil))
	assert.EqualValues(t, 0, countRows(t, db, "mq_consumer_group_generations"), "不存在的消费组不能被新建")
	assert.EqualValues(t, 1, countRows(t, db, "mq_manual_partition_assignments"))

	require.Equal(t, http.StatusOK, call("POST", "/topics", `{"name":"r","numPartitions":1,"config":{"retention_hours":5}}`, nil))
	desc, err := dbmq.NewAdminClient(db).DescribeTopics(bg, []string{"r"})
	require.NoError(t, err)
	require.NotNil(t, desc["r"].Config)
	assert.Equal(t, lo.ToPtr(5), desc["r"].Config.RetentionHours)
}

func countRows(t *testing.T, db *gorm.DB, table string) (n int64) {
	t.Helper()
	require.NoError(t, db.Table(table).Count(&n).Error)
	return n
}

// 列表与首页须显示真实的消息数；消费组以数据库时间判断在线，崩溃的成员不计入。
func TestAPI_DashboardFigures(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "Orders", 2, nil)
	createTopic(t, db, "empty", 1, nil)
	p := newProducer(t, db)
	send(t, p, "orders", 7)
	assignAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)
	heartbeats := heartbeatrepo.New(db)
	require.NoError(t, heartbeats.Upsert(bg, "G", "alive", []string{"Orders"}))
	require.NoError(t, heartbeats.Upsert(bg, "g", "crashed", []string{"Orders"}))
	require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET last_heartbeat = NOW(3) - INTERVAL 5 MINUTE WHERE consumer_id = 'crashed'").Error)

	for _, loc := range []*time.Location{time.UTC, time.FixedZone("", 8*3600), time.FixedZone("", -8*3600)} {
		var data dbmqapi.DashboardDataResp
		newAPI(t, openLoc(t, db, loc))("GET", "/dashboard/data", "", &data)
		counts := make(map[string]int64)
		for _, topic := range data.Topics {
			counts[topic.Name] = topic.MessageCount
		}
		assert.Equal(t, map[string]int64{"Orders": 7, "empty": 0}, counts)
		require.Len(t, data.ConsumerGroups, 1)
		assert.Equal(t, "Active", data.ConsumerGroups[0].State, loc)
		assert.Equal(t, 1, data.ConsumerGroups[0].MemberCount, loc)
	}
}

// 消息表的统计不得停留在 MySQL 24 小时前的缓存，且不能改变连接池中连接的会话变量。
func TestAPI_TableStatsNotCached(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	stats := query.NewClusterQuery(db)
	before, err := stats.GetMessageTableStats(bg)
	require.NoError(t, err)
	p := newProducer(t, db)
	for range 10 {
		send(t, p, "t", 500)
	}
	require.Eventually(t, func() bool { // InnoDB 在写入后约 10 秒内重新统计
		after, err := stats.GetMessageTableStats(bg)
		return err == nil && after.EstimatedRows > before.EstimatedRows+3000
	}, 30*time.Second, 500*time.Millisecond)

	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	var expiry int
	_, err = stats.GetMessageTableStats(bg)
	require.NoError(t, err)
	require.NoError(t, db.Raw("SELECT @@SESSION.information_schema_stats_expiry").Scan(&expiry).Error)
	assert.Equal(t, 86400, expiry)
}

// seq 有空洞，滞后数量必须逐条计数，不能直接相减。
func TestAPI_StaleProgressLag(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 1)
	assignAll(t, db)
	first := seqsOf(t, db, "t", 0)[0]
	backdate(t, db, 30)
	send(t, p, "t", 3)
	assignAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', 't', 0, ?, 1)", first).Error)
	stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 10)
	require.NoError(t, err)
	require.Len(t, stale, 1)
	assert.EqualValues(t, 3, stale[0].LagCount)
}

// 前端页面刷新、带尾斜杠的地址须直接返回页面，不得重定向循环；默认配置下前端请求的接口地址可用。
func TestAPI_DashboardPages(t *testing.T) {
	t.Parallel()
	server, err := dbmqapi.NewServer(dbmqapi.ServerConfig{DB: newDB(t)})
	require.NoError(t, err)
	server.RegisterAPIs()
	engine := server.Engine().(*gin.Engine)
	get := func(path string) int {
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec.Code
	}
	for _, page := range []string{"/", "/index.html", "/topics", "/topics/", "/topics/create/", "/unknown/"} {
		assert.Equal(t, http.StatusOK, get(uiPath+page), page)
	}
	assert.Equal(t, http.StatusOK, get("/console/dbmq/api/topics"), "前端推导出的地址")
	assert.Equal(t, http.StatusOK, get("/dbmq/api/v1/topics"))
}
