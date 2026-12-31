//go:build integration

package regression

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/dbmqapi"
	"github.com/donutnomad/dbmq/internal/interfaces"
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
	for _, path := range []string{"/topics/missing/messages", "/topics/missing/consumer-groups", "/topics/missing/partitions/0/stats", "/topics/t/partitions/1/stats",
		"/topics/t/messages?partition=1", "/consumer-groups/missing", "/consumer-groups/missing/extended"} {
		assert.Equal(t, http.StatusNotFound, call("GET", path, "", nil), path)
	}
	assert.Equal(t, http.StatusNotFound, call("DELETE", "/consumer-groups/missing", "", nil))
	for _, path := range []string{"/topics/t/messages?partition=0", "/topics/t/consumer-groups", "/topics/t/partitions/0/stats", "/consumer-groups/g", "/consumer-groups/G/extended"} {
		assert.Equal(t, http.StatusOK, call("GET", path, "", nil), path)
	}
	assert.EqualValues(t, 0, countRows(t, db, "mq_consumer_group_generations"), "不存在的消费组不能被新建")
	assert.EqualValues(t, 1, countRows(t, db, "mq_manual_partition_assignments"))

	long := strings.Repeat("x", 300)
	for _, c := range []struct {
		status             int
		method, path, body string
	}{
		{http.StatusConflict, "POST", "/topics", `{"name":"T","numPartitions":1}`},
		{http.StatusBadRequest, "POST", "/topics", `{"name":"` + long + `","numPartitions":1}`},
		{http.StatusBadRequest, "POST", "/topics", `{"name":"a","numPartitions":4294967296}`},
		{http.StatusBadRequest, "POST", "/topics", `{"name":"a","numPartitions":100001}`},
		{http.StatusNotFound, "DELETE", "/topics/missing", ""},
		{http.StatusConflict, "POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"t","partition":0}`},
		{http.StatusBadRequest, "POST", "/manual-assignments", `{"group_id":"` + long + `","consumer_id_pattern":"*","topic":"t","partition":0}`},
		{http.StatusBadRequest, "POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"t","partition":4294967296}`},
		{http.StatusBadRequest, "POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"t","partition":1}`},
		{http.StatusNotFound, "POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"missing","partition":0}`},
		{http.StatusNotFound, "POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"*","topic":"ť","partition":0}`},
		{http.StatusConflict, "DELETE", "/consumer-groups/g/stale-progress", `{"topic":"t","partition":0}`},
		{http.StatusConflict, "DELETE", "/consumer-groups/g/detached-progress", `{"topic":"t","partition":0}`},
		{http.StatusBadRequest, "GET", "/topics/t/messages?from_time=9999-12-31T23:59:59Z", ""},
		{http.StatusBadRequest, "GET", "/topics/t/messages?partition=-1", ""},
		// 漏写分区时不能当作分区 0：规则是独占的，会使消费者不再消费其他分区
		{http.StatusBadRequest, "POST", "/manual-assignments", `{"group_id":"g2","consumer_id_pattern":"*","topic":"t"}`},
		{http.StatusBadRequest, "POST", "/manual-assignments", `{"group_id":"g2","consumer_id_pattern":"*","topic":"t","partition":null}`},
		{http.StatusBadRequest, "DELETE", "/consumer-groups/g/stale-progress", `{"topic":"t"}`},
		{http.StatusBadRequest, "DELETE", "/consumer-groups/g/detached-progress", `{"topic":"t"}`},
	} {
		assert.Equal(t, c.status, call(c.method, c.path, c.body, nil), "%s %.60s %.80s", c.method, c.path, c.body)
	}

	require.Equal(t, http.StatusOK, call("POST", "/topics", `{"name":"r","numPartitions":1,"config":{"retention_hours":5}}`, nil))
	desc, err := dbmq.NewAdminClient(db).DescribeTopics(bg, []string{"r"})
	require.NoError(t, err)
	require.NotNil(t, desc["r"].Config)
	assert.Equal(t, lo.ToPtr(5), desc["r"].Config.RetentionHours)
}

// 查询参数中的分区为空时返回全部分区的消息，而不是只有分区 0 的
func TestAPI_MessagesOfAllPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "t", 3, nil)
	send(t, newProducer(t, db), "t", 9)
	relayAll(t, db)
	for query, want := range map[string]int64{"": 9, "?partition=": 9, "?partition=0": messagesIn(t, db, "t", 0)} {
		var resp struct{ Total int64 }
		require.Equal(t, http.StatusOK, call("GET", "/topics/t/messages"+query, "", &resp))
		assert.Equal(t, want, resp.Total, query)
	}
}

// 填错消息 ID 时，不得把另一个 Topic 的消息重发出去
func TestAPI_ResendTopicMismatch(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "orders", 1, nil)
	createTopic(t, db, "other", 1, nil)
	send(t, newProducer(t, db), "orders", 1)
	id, want := lastID(t, db), int64(0)
	for topic, ok := range map[string]bool{"other": false, "missing": false, "orders": true, "Orders": true, "": true} {
		var resp dbmqapi.ResendMessagesResp
		call("POST", "/messages/resend", fmt.Sprintf(`{"messages":[{"topic":%q,"messageId":%d}]}`, topic, id), &resp)
		assert.Equal(t, lo.Ternary(ok, 1, 0), resp.SuccessCount, topic)
		assert.Equal(t, lo.Ternary(ok, 0, 1), resp.FailedCount, topic)
		want += int64(resp.SuccessCount)
	}
	assert.Equal(t, want, pendingIn(t, db))
}

// sql_mode 非严格时，数据库会截断越界的参数而不报错
func TestAPI_InvalidInputLooseMode(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	call := newAPI(t, openDB(t, dbName(t, db), "sql_mode", "''"))
	long := strings.Repeat("x", 300)
	assert.Equal(t, http.StatusBadRequest, call("POST", "/topics", `{"name":"a","numPartitions":4294967296}`, nil))
	assert.Equal(t, http.StatusBadRequest, call("POST", "/manual-assignments", `{"group_id":"`+long+`","consumer_id_pattern":"*","topic":"t","partition":0}`, nil))
	assert.Equal(t, http.StatusBadRequest, call("POST", "/manual-assignments", `{"group_id":"g","consumer_id_pattern":"`+long+`","topic":"t","partition":0}`, nil))
	assert.EqualValues(t, 1, countRows(t, db, "mq_topics"))
	assert.EqualValues(t, 0, countRows(t, db, "mq_manual_partition_assignments"))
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
	relayAll(t, db)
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
	before, err := stats.GetClusterMetrics(bg)
	require.NoError(t, err)
	p := newProducer(t, db)
	sendBatch(t, p, "t", 5000)
	relayAll(t, db)
	require.Eventually(t, func() bool { // InnoDB 在写入后约 10 秒内重新统计
		after, err := stats.GetClusterMetrics(bg)
		return err == nil && after.SizeBytes > before.SizeBytes+200_000
	}, 30*time.Second, 500*time.Millisecond)

	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	var expiry int
	_, err = stats.GetClusterMetrics(bg)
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
	relayAll(t, db)
	first := seqsOf(t, db, "t", 0)[0]
	backdate(t, db, 30)
	send(t, p, "t", 3)
	relayAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', 't', 0, ?, 1)", first).Error)
	stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 10)
	require.NoError(t, err)
	require.Len(t, stale, 1)
	assert.EqualValues(t, 3, stale[0].LagCount)
}

// 在线消费组的进度不能删除：下次重新均衡时，latest 策略会跳过全部积压，earliest 策略会从头重新投递。
func TestAPI_DeleteProgressOnline(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 1)
	relayAll(t, db)
	first := seqsOf(t, db, "t", 0)[0]
	backdate(t, db, 30)
	send(t, p, "t", 3)
	relayAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', 't', 0, ?, 1)", first).Error)
	require.NoError(t, heartbeatrepo.New(db).Upsert(bg, "g", "c", []string{"t"}))

	const body = `{"topic":"t","partition":0}`
	assert.Equal(t, http.StatusConflict, call("DELETE", "/consumer-groups/G/stale-progress", body, nil))
	assert.EqualValues(t, 1, countRows(t, db, "mq_consumer_group_progress"))

	require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET last_heartbeat = NOW(3) - INTERVAL 40 SECOND").Error)
	assert.Equal(t, http.StatusConflict, call("DELETE", "/consumer-groups/g/stale-progress", body, nil), "心跳间隔可能超过 30 秒")
	assert.Equal(t, http.StatusConflict, call("DELETE", "/consumer-groups/g", "", nil), "心跳间隔可能超过 30 秒")

	require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET last_heartbeat = NOW(3) - INTERVAL 5 MINUTE").Error)
	assert.Equal(t, http.StatusOK, call("DELETE", "/consumer-groups/g/stale-progress", body, nil), "离线后可以删除")
	assert.EqualValues(t, 0, countRows(t, db, "mq_consumer_group_progress"))
}

// 在线消费组已不再订阅的 Topic 可以下线，不必停止消费组，也不影响它的其他进度。
func TestAPI_RetireTopicOfOnlineGroup(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	p := newProducer(t, db)
	for _, topic := range []string{"orders", "legacy", "legacy2"} {
		createTopic(t, db, topic, 1, nil)
		send(t, p, topic, 1)
	}
	relayAll(t, db)
	backdate(t, db, 30)
	for _, topic := range []string{"orders", "legacy", "legacy2"} {
		send(t, p, topic, 1)
		require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', ?, 0, ?, 1)", topic, seqsOf(t, db, topic, 0)[0]).Error)
	}
	relayAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('g', 1)").Error)

	assert.Equal(t, http.StatusConflict, call("DELETE", "/topics/legacy", "", nil), "消费组停机时无法得知是否仍订阅")
	require.NoError(t, heartbeatrepo.New(db).Upsert(bg, "G", "c", []string{"Orders"}))
	assert.Equal(t, http.StatusConflict, call("DELETE", "/topics/orders", "", nil))
	assert.Equal(t, http.StatusConflict, call("DELETE", "/consumer-groups/g/stale-progress", `{"topic":"orders","partition":0}`, nil))
	assert.Equal(t, http.StatusOK, call("DELETE", "/topics/legacy", "", nil))
	assert.Equal(t, http.StatusOK, call("DELETE", "/consumer-groups/g/stale-progress", `{"topic":"legacy2","partition":0}`, nil))
	var left []string
	require.NoError(t, db.Raw("SELECT topic FROM mq_consumer_group_progress").Scan(&left).Error)
	assert.Equal(t, []string{"orders"}, left)
}

// 同一 Topic、消费组在各表中的大小写可能不同，统计须合并。
func TestAPI_NamesCaseInsensitive(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "Orders", 2, nil)
	send(t, newProducer(t, db), "orders", 6)
	relayAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('G', 'orders', 0, 0, 1), ('g', 'Orders', 1, 0, 1)").Error)

	var topics []dbmqapi.TopicResp
	call("GET", "/topics?includePartitionStats=true", "", &topics)
	require.Len(t, topics, 1)
	assert.EqualValues(t, 6, topics[0].PartitionStats[0].MessageCount+topics[0].PartitionStats[1].MessageCount)

	var groups []dbmqapi.ConsumerGroupResp
	call("GET", "/topics/orders/consumer-groups", "", &groups)
	require.Len(t, groups, 1)
	assert.EqualValues(t, 6, groups[0].TotalLag)
}

// 手动规则只覆盖部分分区时，其余分区没有进度也不会被消费，各接口都须计入积压；消费组离线后仍须计入集群指标。
func TestAPI_LagWithoutProgress(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "t", 3, nil)
	createTopic(t, db, "other", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 12)
	send(t, p, "other", 5)
	relayAll(t, db)
	seqs := map[uint][]int64{}
	for i := range uint(3) {
		seqs[i] = seqsOf(t, db, "t", i)
		require.NotEmpty(t, seqs[i])
	}
	send(t, p, "t", 3)
	relayAll(t, db)
	// b 的两个分区写法不同
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('a', 't', 1, ?, 1), ('B', 'T', 0, -1, 1), ('b', 't', 2, -1, 1)", seqs[1][0]).Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('a', 1), ('b', 1)").Error)

	want := map[string]int64{"a": 14, "b": 15}
	for _, path := range []string{"/consumer-groups", "/topics/t/consumer-groups"} {
		var groups []dbmqapi.ConsumerGroupResp
		require.Equal(t, http.StatusOK, call("GET", path, "", &groups))
		got := map[string]int64{}
		for _, g := range groups {
			got[strings.ToLower(g.GroupID)] = g.TotalLag
		}
		assert.Equal(t, want, got, path)
	}
	for group, lag := range want {
		var detail dbmqapi.ConsumerGroupResp
		require.Equal(t, http.StatusOK, call("GET", "/consumer-groups/"+group, "", &detail))
		assert.Equal(t, lag, detail.TotalLag, group)
		require.Len(t, detail.PartitionLags, 3, group)
		assert.EqualValues(t, -1, detail.PartitionLags[0].CurrentOffset, group)
	}

	send(t, p, "t", 2) // 尚未转发
	var cluster dbmqapi.ClusterMetricsResp
	require.Equal(t, http.StatusOK, call("GET", "/clusters/dbmq-cluster/metrics", "", &cluster))
	assert.Equal(t, 2, cluster.ConsumerGroupCount)
	assert.EqualValues(t, 20, cluster.TotalMessages)
	assert.EqualValues(t, 2, cluster.PendingMessages)
	assert.Positive(t, cluster.TotalSizeBytes)
	var stats dbmqapi.DBMQStatsResp
	var dashboard dbmqapi.DashboardDataResp
	require.Equal(t, http.StatusOK, call("GET", "/stats", "", &stats))
	require.Equal(t, http.StatusOK, call("GET", "/dashboard/data", "", &dashboard))
	assert.Equal(t, cluster, stats.Cluster)
	assert.Equal(t, cluster, dashboard.Stats.Cluster)
}

// 各接口返回的分区统计应当一致，没有消息的分区也要列出。
func TestAPI_PartitionStats(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	createTopic(t, db, "empty", 1, nil)
	p := newProducer(t, db)
	for i := range 20 {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: strconv.Itoa(i % 2), Value: []byte("1")})
		require.NoError(t, err)
	}
	relayAll(t, db)

	call := newAPI(t, db)
	var topics []dbmqapi.TopicResp
	var topic dbmqapi.TopicResp
	require.Equal(t, http.StatusOK, call("GET", "/topics?includePartitionStats=true", "", &topics))
	require.Equal(t, http.StatusOK, call("GET", "/topics/t", "", &topic))
	byName := lo.KeyBy(topics, func(t dbmqapi.TopicResp) string { return t.Name })
	assert.Equal(t, topic, byName["t"])
	assert.Equal(t, []dbmqapi.PartitionStats{{FirstMessageID: -1, LastMessageID: -1}}, byName["empty"].PartitionStats)

	require.Len(t, topic.PartitionStats, 3)
	assert.EqualValues(t, 20, topic.MessageCount)
	var messages int64
	for i, stats := range topic.PartitionStats {
		var single dbmqapi.PartitionStats
		require.Equal(t, http.StatusOK, call("GET", fmt.Sprintf("/topics/t/partitions/%d/stats", i), "", &single))
		assert.Equal(t, stats, single)
		assert.Equal(t, stats.MessageCount > 0, stats.CreatedAt != "" && stats.UpdatedAt != "", i)
		messages += stats.MessageCount
	}
	assert.EqualValues(t, 20, messages)
}

// 搜索内容中的 LIKE 通配符与反斜杠须按原样匹配。
func TestAPI_SearchLiteral(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	call := newAPI(t, db)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	for _, body := range []string{`"100%"`, `"a_b!"`, `"C:\\dir"`, `"plain"`} {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(body)})
		require.NoError(t, err)
	}
	relayAll(t, db)
	for search, want := range map[string]int64{"%": 1, "_": 1, "b!": 1, `C:\\dir`: 1, `\`: 1, "a%b": 0, "plain": 1, "": 4} {
		var page dbmqapi.TopicMessagesResp
		call("GET", "/topics/t/messages?search="+url.QueryEscape(search), "", &page)
		assert.Equal(t, want, page.Total, search)
	}
}

// 删除耗时超过 WriteTimeout（30 秒）时，请求方仍须得到结果。
func TestAPI_DeleteTopicSlow(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	port := freePort(t)
	server, err := dbmqapi.NewServer(dbmqapi.ServerConfig{DB: db, Host: "127.0.0.1", Port: port})
	require.NoError(t, err)
	server.RegisterAPIs() // 重复注册无效
	go func() { _ = server.Start() }()
	t.Cleanup(func() { _ = server.Stop(bg) })
	base := fmt.Sprintf("http://127.0.0.1:%d/dbmq/api/v1", port)
	require.Eventually(t, func() bool {
		resp, err := http.Get(base + "/topics")
		return err == nil && resp.Body.Close() == nil
	}, 10*time.Second, 20*time.Millisecond)

	tx := db.Begin() // 以行锁模拟耗时很长的删除
	require.NoError(t, tx.Exec("SELECT * FROM mq_topics FOR UPDATE").Error)
	time.AfterFunc(33*time.Second, func() { tx.Rollback() })
	req, err := http.NewRequest("DELETE", base+"/topics/t", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.EqualValues(t, 0, countRows(t, db, "mq_topics"))
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// 挂载到带前缀的路由组时，静态资源须能访问。
func TestAPI_DashboardOnRouterGroup(t *testing.T) {
	t.Parallel()
	engine := gin.New()
	dbmqapi.RegisterAPIs(engine.Group("/console"), "/dbmq/ui", "/dbmq/api", "", newDB(t))
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec
	}
	script := regexp.MustCompile(`src="([^"]+\.js)"`).FindStringSubmatch(get(uiPath + "/").Body.String())
	require.NotNil(t, script)
	assert.Contains(t, get(script[1]).Header().Get("Content-Type"), "javascript")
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

// 使用方为每个请求开启事务时，各接口须能正常使用：一个事务只有一个连接，不能并发查询。
func TestAPI_RequestInTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	engine := gin.New()
	engine.Use(func(c *gin.Context) {
		tx := db.Begin()
		defer tx.Rollback()
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), txKey{}, tx))
		c.Next()
	})
	dbmqapi.RegisterAPIs(engine, uiPath, "/console/dbmq/api", "", dbOrTx{db})
	for range 20 {
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest("GET", "/console/dbmq/api/dashboard/data", nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
}

// staleDays 超出整数范围时，不得把所有进度都视为严重滞后。
func TestAPI_StaleDaysOverflow(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 1)
	relayAll(t, db)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, generation_id) VALUES ('g', 't', 0, ?, 1)", seqsOf(t, db, "t", 0)[0]).Error)
	stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, math.MaxUint)
	require.NoError(t, err)
	assert.Empty(t, stale)
}

// 各接口返回的同一个成员，其内容应当一致。
func TestAPI_GroupMembers(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	c.Close()
	// 固定心跳时间，否则两次请求之间会变化。crashed 没有下线，但心跳已超时
	for id, h := range map[string]struct {
		offline bool
		age     int
	}{"online": {false, 0}, "crashed": {false, 600}, "stopped": {true, 0}, "old": {false, 7200}} {
		require.NoError(t, db.Exec(`INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat)
			VALUES ('g', ?, 5, '["t"]', '[{"Topic":"t","Partition":0}]', ?, NOW(3) - INTERVAL ? SECOND)`, id, h.offline, h.age).Error)
	}

	call := newAPI(t, db)
	var consumers []dbmqapi.ConsumerResp
	var byTopic, list []dbmqapi.ConsumerGroupResp
	var group, extended dbmqapi.ConsumerGroupResp
	require.Equal(t, http.StatusOK, call("GET", "/consumers", "", &consumers))
	require.Equal(t, http.StatusOK, call("GET", "/topics/t/consumer-groups", "", &byTopic))
	require.Equal(t, http.StatusOK, call("GET", "/consumer-groups", "", &list))
	require.Equal(t, http.StatusOK, call("GET", "/consumer-groups/g", "", &group))
	require.Equal(t, http.StatusOK, call("GET", "/consumer-groups/g/extended", "", &extended))
	require.Len(t, byTopic, 1)
	require.Len(t, list, 1)
	status := func(members []dbmqapi.ConsumerMemberDTO) map[string]string {
		return lo.SliceToMap(members, func(m dbmqapi.ConsumerMemberDTO) (string, string) { return m.MemberID, m.Status })
	}
	all := lo.Map(consumers, func(c dbmqapi.ConsumerResp, _ int) dbmqapi.ConsumerMemberDTO { return c.ConsumerMemberDTO })
	for _, members := range [][]dbmqapi.ConsumerMemberDTO{all, group.Members, extended.Members, byTopic[0].Members} {
		for i := range members { // 每次请求都重新校正时钟，精确到秒时可能相差 1 秒
			assert.NotEmpty(t, members[i].LastHeartbeat)
			members[i].LastHeartbeat = ""
		}
	}
	assert.Equal(t, map[string]string{c.ID(): "offline", "online": "online", "crashed": "timeout", "stopped": "offline", "old": "timeout"}, status(all))
	assert.Equal(t, map[string]string{"online": "online", "crashed": "timeout"}, status(group.Members))
	assert.Equal(t, group, extended)
	assert.NotEmpty(t, group.LastActivity)
	assert.Equal(t, map[string]string{"online": "online"}, status(byTopic[0].Members))
	for _, g := range []dbmqapi.ConsumerGroupResp{group, byTopic[0], list[0]} {
		assert.Equal(t, "Active", g.State)
		assert.Equal(t, 1, g.MemberCount)
	}
	assert.Equal(t, group.PartitionLags, byTopic[0].PartitionLags)

	online, _ := lo.Find(group.Members, func(m dbmqapi.ConsumerMemberDTO) bool { return m.MemberID == "online" })
	assert.Equal(t, byTopic[0].Members[0], online)
	assert.Contains(t, all, online)
	assert.Equal(t, 5, online.GenerationID)
	assert.Equal(t, []string{"t"}, online.SubscribedTopics)
	assert.Equal(t, map[string][]int{"t": {0}}, online.Assignment)
}

// 单个消费者持有数千个分区时，一行心跳就超过 sort_buffer_size，由数据库排序会报错 1038。
func TestAPI_ConsumerWithManyPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	assignment, err := json.Marshal(lo.Times(8000, func(i int) heartbeatrepo.PartitionInfo {
		return heartbeatrepo.PartitionInfo{Topic: "orders-created", Partition: uint(i)}
	}))
	require.NoError(t, err)
	for i, c := range []struct {
		group, id string
		offline   bool
	}{{"b", "2", false}, {"a", "3", true}, {"b", "1", false}, {"a", "4", false}} {
		require.NoError(t, db.Exec(`INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat)
			VALUES (?, ?, 1, '["orders-created"]', ?, ?, NOW(3) + INTERVAL ? SECOND)`, c.group, c.id, string(assignment), c.offline, i).Error)
	}
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) VALUES ('a', 1), ('b', 1)").Error)

	q := query.NewConsumerQuery(interfaces.Plain(db))
	consumers, err := q.GetAllConsumers(bg)
	require.NoError(t, err)
	assert.Equal(t, []string{"4", "1", "2", "3"}, lo.Map(consumers, func(c query.ConsumerMember, _ int) string { return c.ConsumerID }))
	assert.Len(t, consumers[0].Assignment["orders-created"], 8000)
	// 主动下线的不计入成员
	members := func(group string) (ids []string, state string) {
		m, err := q.GetConsumerGroupMetrics(bg, group)
		require.NoError(t, err)
		return lo.Map(m.Members, func(m query.ConsumerMember, _ int) string { return m.ConsumerID }), m.State
	}
	ids, _ := members("b")
	assert.Equal(t, []string{"1", "2"}, ids)
	ids, state := members("a")
	assert.Equal(t, []string{"4"}, ids)
	assert.Equal(t, "Active", state)
	require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET offline = 1 WHERE group_id = 'a'").Error)
	ids, state = members("a")
	assert.Empty(t, ids)
	assert.Equal(t, "Dead", state)
	for _, path := range []string{"/consumers", "/consumer-groups", "/consumer-groups/b/extended", "/dashboard/data"} {
		assert.Equal(t, http.StatusOK, newAPI(t, db)("GET", path, "", nil), path)
	}
}
