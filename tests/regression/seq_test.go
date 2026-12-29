//go:build integration

package regression

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	leader "github.com/donutnomad/dbleader"
	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/dbmqapi"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// 客户端 loc 与会话时区不一致时，批次与消息的时间必须一致，否则会提前或推迟清理。
func TestCleanup_TimezoneMismatch(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var name string
	require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&name).Error)
	for _, zone := range []string{"'-11:00'", "'+12:00'"} {
		other := openDB(t, name, "time_zone", zone)
		send(t, newProducer(t, other), "t", 3)
		relayAll(t, other)
		repo := messagerepo.New(other)
		n, _, err := repo.DeleteExpired(bg, "", "t", 0, 0, math.MaxInt64, time.Now().Add(-time.Minute), 100)
		require.NoError(t, err)
		assert.Zero(t, n, "%s: 未过期的消息被删除", zone)
		n, _, err = repo.DeleteExpired(bg, "", "t", 0, 0, math.MaxInt64, time.Now().Add(time.Minute), 100)
		require.NoError(t, err)
		assert.EqualValues(t, 3, n, "%s: 已过期的消息未删除", zone)
		closeDB(other)
	}
}

// 批次可以从中间继续消费；部分消息被手工删除时，消费者不得卡住。
func TestBatch_FetchWithinAndAcrossMissing(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	sendBatch(t, newProducer(t, db), "t", 30)
	relayAll(t, db)
	repo := messagerepo.New(db)

	all := seqsOf(t, db, "t", 0)
	require.Len(t, all, 30)
	page, err := fetchFrom(bg, repo, "t", 0, all[4], 10)
	require.NoError(t, err)
	require.Len(t, page, 10)
	assert.Equal(t, all[5], page[0].Seq)
	assert.Equal(t, all[14], page[9].Seq)

	require.NoError(t, db.Exec("DELETE FROM mq_messages WHERE id BETWEEN ? AND ?", all[0], all[24]).Error)
	page, err = fetchFrom(bg, repo, "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, page, 5)
	assert.Equal(t, all[25], page[0].Seq)
}

// 清理必须同时删除消息与批次，且不得删除未消费或未过期的消息。
func TestCleanup_MessagesAndBatches(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p, repo := newProducer(t, db), messagerepo.New(db)
	for range 5 { // 每次转发一个批次
		sendBatch(t, p, "t", 10)
		relayAll(t, db)
	}
	seqs := seqsOf(t, db, "t", 0)
	backdate(t, db, 8)
	sendBatch(t, p, "t", 10)
	relayAll(t, db)

	assertLeft := func(want int64) {
		t.Helper()
		var batched int64
		require.NoError(t, db.Raw("SELECT COALESCE(SUM(last_id - first_id + 1), 0) FROM mq_message_batches").Scan(&batched).Error)
		assert.Equal(t, want, countRows(t, db, "mq_messages"))
		assert.Equal(t, want, batched)
	}
	cutoff := time.Now().Add(-24 * time.Hour)

	// 低水位线位于第 3 个批次中间：只能删除前 2 个完整批次
	n, _, err := repo.DeleteExpired(bg, "", "t", 0, 0, seqs[24], cutoff, 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 20, n)
	assertLeft(40)

	// 无消费组时按时间清理：保留未过期的 10 条
	n, _, err = repo.DeleteExpired(bg, "", "t", 0, 0, math.MaxInt64, cutoff, 15)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, n, int64(15), "未删完时返回值必须 >= limit，否则清理会提前结束")
	_, _, err = repo.DeleteExpired(bg, "", "t", 0, 0, math.MaxInt64, cutoff, 1000)
	require.NoError(t, err)
	assertLeft(10)
}

// 清理时每个批次在一个事务中删除。一次转发到同一分区的消息再多，也须分成多个批次，否则删除可能超时而一直清理不掉
func TestCleanup_HugeSend(t *testing.T) {
	t.Parallel()
	const total = 2500
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	want := sendBatch(t, newProducer(t, db), "t", total)
	relayAll(t, db, total)
	repo := messagerepo.New(db)
	got, err := fetchFrom(bg, repo, "t", 0, 0, total)
	require.NoError(t, err)
	require.Equal(t, want, lo.Map(got, func(m *message.Message, _ int) int64 { return numberOf(m.Body) }), "投递的顺序应与发送的相同")

	backdate(t, db, 8)
	for left := total; left > 0; {
		n, _, err := repo.DeleteExpired(bg, "", "t", 0, 0, math.MaxInt64, time.Now().Add(-24*time.Hour), 100)
		require.NoError(t, err)
		require.Positive(t, n)
		require.LessOrEqual(t, n, int64(1000))
		left -= int(n)
	}
}

// 一个批次中各消息来自时钟不同的生产者：未过期的不得随时钟落后的一起清理。
func TestCleanup_BatchOfDifferentClocks(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 3)
	require.NoError(t, db.Exec("UPDATE mq_inbox SET created_at = NOW(3) - INTERVAL 10 DAY ORDER BY id DESC LIMIT 1").Error)
	relayAll(t, db)
	require.EqualValues(t, 1, countRows(t, db, "mq_message_batches"))
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	assert.EqualValues(t, 3, countRows(t, db, "mq_messages"))
}

// 统计由批次区间计算，结果必须与逐条计数一致。
func TestStats_MatchPerMessageCount(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	for n := 1; n <= 8; n++ { // 每次转发一个批次
		sendBatch(t, p, "t", n)
		relayAll(t, db)
	}
	seqs := seqsOf(t, db, "t", 0)
	require.Len(t, seqs, 36)
	send(t, p, "t", 4) // 尚未转发的不计入

	tp := types.PartitionInfo{Topic: "t"}
	progress, groups := consumerprogressrepo.New(db), consumergrouprepo.New(db)
	q := query.NewConsumerQuery(db)
	for i, consumed := range []int64{-1, seqs[0], seqs[7], seqs[20], seqs[35]} {
		group, watermark := fmt.Sprintf("g%d", i), seqs[3]
		_, err := groups.IncrementGenerationID(bg, group)
		require.NoError(t, err)
		require.NoError(t, registerAt(bg, progress, group, 1, tp, consumed, watermark))
		wantLag, wantConsumed := int64(0), int64(0)
		for _, seq := range seqs {
			if seq > consumed {
				wantLag++
			}
			if seq >= watermark && seq <= consumed {
				wantConsumed++
			}
		}
		m, err := q.GetConsumerGroupMetrics(bg, group)
		require.NoError(t, err)
		require.Len(t, m.PartitionLags, 1)
		lag := m.PartitionLags[0]
		assert.Equal(t, wantLag, lag.Lag, "进度 %d 的 lag", consumed)
		assert.Equal(t, wantConsumed, lag.ConsumedMessages, "进度 %d 的已消费数", consumed)
		assert.Equal(t, seqs[35], lag.LatestOffset)
		assert.EqualValues(t, 36, lag.TotalMessageCount)
	}

	summaries, err := q.GetAllConsumerGroupsSummary(bg)
	require.NoError(t, err)
	got := map[string]int64{}
	for _, s := range summaries {
		got[s.GroupID] = s.Lag
	}
	assert.Equal(t, map[string]int64{"g0": 36, "g1": 35, "g2": 28, "g3": 15, "g4": 0}, got)

	stats, err := query.NewTopicQuery(db).GetPartitionStats(bg, "t", 0)
	require.NoError(t, err)
	assert.Equal(t, seqs[0], stats.FirstMessageID)
	assert.Equal(t, seqs[35], stats.LastMessageID)
	assert.EqualValues(t, 36, stats.MessageCount)
	assertSizesMatchBodies(t, db)

	// 批量接口、扩展信息接口与单组接口结果一致
	api := dbmqapi.NewDBMQAPI(&dbmqapi.Deps{ConsumerQuery: q})
	byTopic, err := q.GetConsumerGroupsByTopic(bg, "t")
	require.NoError(t, err)
	require.Len(t, byTopic, 5)
	for i := range byTopic {
		single, err := q.GetConsumerGroupMetrics(bg, byTopic[i].GroupID)
		require.NoError(t, err)
		assert.Equal(t, single.PartitionLags, byTopic[i].PartitionLags)
		assert.Equal(t, single.Lag, byTopic[i].Lag)
		ext, err := api.GetConsumerGroupExtended(bg, byTopic[i].GroupID)
		require.NoError(t, err)
		require.Len(t, ext.PartitionLags, 1)
		assert.Equal(t, single.PartitionLags[0].ConsumedMessages, ext.PartitionLags[0].ConsumedMessages)
		assert.Equal(t, single.PartitionLags[0].Lag, ext.PartitionLags[0].RemainingMessages)
	}

	// g2 停在第 3 个批次中间；最新消息比它新 10 天时应被列为滞后
	require.NoError(t, db.Exec("UPDATE mq_message_batches SET created_at = DATE_SUB(NOW(), INTERVAL 10 DAY) WHERE last_seq <= ?", seqs[9]).Error)
	stale, err := q.GetStaleProgress(bg, 5)
	require.NoError(t, err)
	staleGroups := map[string]int64{}
	for _, s := range stale {
		staleGroups[s.GroupID] = s.LastConsumedSeq
	}
	assert.Equal(t, map[string]int64{"g1": seqs[0], "g2": seqs[7]}, staleGroups)
}

// 分区数、消费组数超过单条 SQL 的合并上限时，结果仍须与逐条计数一致。
func TestStats_ManyPartitionsAndGroups(t *testing.T) {
	t.Parallel()
	const partitions, groups = 55, 210
	db := newDB(t)
	createTopic(t, db, "t", partitions, nil)
	p := newProducer(t, db)
	for range 3 {
		sendBatch(t, p, "t", 4*partitions)
		relayAll(t, db)
	}
	// 进度分散在消息之间：起点与终点既有批次边界，也有批次中间，还有序号空洞
	var rows []string
	for g := range groups {
		for n := range partitions {
			if n == 0 || g < 3 {
				rows = append(rows, fmt.Sprintf("('g%d', 'T', %d, %d, %d, 1)", g, n, (g*7+n)%700-1, g*2))
			}
		}
	}
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, subscription_start_watermark, generation_id) VALUES "+strings.Join(rows, ", ")).Error)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_generations (group_id, generation_id) SELECT DISTINCT group_id, 1 FROM mq_consumer_group_progress").Error)

	seqs := make([][]int64, partitions)
	for i := range seqs {
		seqs[i] = seqsOf(t, db, "t", uint(i))
		require.Len(t, seqs[i], 12)
	}
	q := query.NewConsumerQuery(db)
	want := map[string]int64{}
	for g := range groups {
		m, err := q.GetConsumerGroupMetrics(bg, fmt.Sprintf("g%d", g))
		require.NoError(t, err)
		require.Len(t, m.PartitionLags, partitions)
		for _, lag := range m.PartitionLags {
			if lag.UpdatedAt == 0 {
				want[m.GroupID] += 12 // 该组在此分区没有进度，全部未消费
				require.EqualValues(t, 12, lag.Lag)
				continue
			}
			var remaining, consumed int64
			for _, seq := range seqs[lag.Partition] {
				if seq > lag.CurrentOffset {
					remaining++
				} else if seq >= lag.SubscriptionStartWatermark {
					consumed++
				}
			}
			want[m.GroupID] += remaining
			require.Equal(t, []int64{remaining, consumed}, []int64{lag.Lag, lag.ConsumedMessages}, "%s 分区 %d 进度 %d 起点 %d", m.GroupID, lag.Partition, lag.CurrentOffset, lag.SubscriptionStartWatermark)
		}
	}
	summary, err := q.GetAllConsumerGroupsSummary(bg)
	require.NoError(t, err)
	got := map[string]int64{}
	for _, m := range summary {
		got[m.GroupID] = m.Lag
	}
	assert.Equal(t, want, got)
}

// 消费 N 条后，已消费数应为 N，包含最后一条。
func TestStats_ConsumedCountIncludesLast(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)
	q := query.NewConsumerQuery(db)
	check := func(consumed, remaining int64) {
		t.Helper()
		m, err := q.GetConsumerGroupMetrics(bg, "g")
		require.NoError(t, err)
		require.Len(t, m.PartitionLags, 1)
		lag := m.PartitionLags[0]
		assert.Equal(t, consumed, lag.ConsumedMessages)
		assert.Equal(t, remaining, lag.RemainingMessages)
		assert.InDelta(t, float64(consumed)/float64(consumed+remaining)*100, lag.ConsumedPercentage, 0.001)
	}

	send(t, newProducer(t, db), "t", 10)
	waitRelayed(t, db)
	check(0, 10)
	ms := pollBatch(t, c, 10)
	require.NoError(t, c.CommitMessage(bg, ms[0]))
	check(1, 9)
	require.NoError(t, c.CommitMessage(bg, ms[9]))
	check(10, 0)
}

type indexRow struct {
	Name    string
	Columns string
}

func indexes(t *testing.T, db *gorm.DB, table string) []indexRow {
	t.Helper()
	var rows []indexRow
	require.NoError(t, db.Raw("SELECT INDEX_NAME AS name, GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) AS columns "+
		"FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? GROUP BY INDEX_NAME ORDER BY INDEX_NAME", table).Scan(&rows).Error)
	return rows
}

func assertCurrentSchema(t *testing.T, db *gorm.DB) {
	t.Helper()
	assert.ElementsMatch(t, []indexRow{
		{"PRIMARY", "id"},
		{"idx_topic_created", "topic,created_at"},
		{"idx_topic_partition_created", "topic,partition,created_at"},
	}, indexes(t, db, "mq_messages"))
	assert.ElementsMatch(t, []indexRow{
		{"PRIMARY", "id"},
		{"idx_consume", "topic,partition,last_seq,last_id,first_id,size_bytes"},
	}, indexes(t, db, "mq_message_batches"))
	assert.ElementsMatch(t, []indexRow{{"PRIMARY", "id"}, {"idx_pending", "pending"}}, indexes(t, db, "mq_inbox"))
	assert.Equal(t, "payload longblob", bodyType(t, db))
	assert.ErrorContains(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 0, '', '{}', '{}')").Error, "generated column", "必须拒绝旧版写入")
	// 每次提交进度、心跳都要维护的索引，没有查询使用的不得保留
	for table, unused := range map[string][]string{
		"mq_consumer_group_progress":      {"idx_generation_id", "idx_last_consumed"},
		"mq_consumer_heartbeats":          {"idx_generation_id"},
		"mq_manual_partition_assignments": {"idx_group"},
	} {
		for _, idx := range indexes(t, db, table) {
			assert.NotContains(t, unused, idx.Name, table)
		}
	}
}

// assertLeaderMembers 选主依赖库必须能读写成员表，否则协调器会持续输出 WARN "member upsert failed"
func assertLeaderMembers(t *testing.T, db *gorm.DB, lockTable string) {
	t.Helper()
	store := leader.NewMysqlLockStore(db, lockTable)
	require.NoError(t, store.UpsertMember(bg, leader.MemberInfo{LockName: "schema-test", InstanceID: "i"}))
	members, err := store.ListMembers(bg, "schema-test", 60)
	require.NoError(t, err)
	assert.Len(t, members, 1)
	_, err = store.PurgeStaleMembers(bg, "schema-test", -60)
	require.NoError(t, err)
	members, err = store.ListMembers(bg, "schema-test", 60)
	require.NoError(t, err)
	assert.Empty(t, members)
}

// assertSizesMatchBodies 批次记录的大小必须等于消息体的实际大小
func assertSizesMatchBodies(t *testing.T, db *gorm.DB) {
	t.Helper()
	var actual, recorded int64
	require.NoError(t, db.Raw("SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM mq_messages").Scan(&actual).Error)
	require.NoError(t, db.Raw("SELECT COALESCE(SUM(size_bytes), 0) FROM mq_message_batches").Scan(&recorded).Error)
	assert.Positive(t, actual)
	assert.Equal(t, actual, recorded)
}

// bodyType 返回消息体列的“列名 类型”
func bodyType(t *testing.T, db *gorm.DB) string {
	t.Helper()
	var v []string
	require.NoError(t, db.Raw("SELECT CONCAT(COLUMN_NAME, ' ', DATA_TYPE) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'mq_messages' AND COLUMN_NAME IN ('body', 'payload') AND EXTRA NOT LIKE '%VIRTUAL GENERATED%'").Scan(&v).Error)
	require.Len(t, v, 1)
	return v[0]
}

func bodies(t *testing.T, db *gorm.DB) []string {
	t.Helper()
	var v []string
	column, _, _ := strings.Cut(bodyType(t, db), " ")
	require.NoError(t, db.Raw("SELECT "+column+" FROM mq_messages ORDER BY id").Scan(&v).Error)
	return v
}

// 三种建表途径（InitDB、create_tables.sql、迁移）的消息表索引与消息体类型必须一致；迁移见 TestMigration_UpDown。
func TestSchema_IndexesConsistent(t *testing.T) {
	t.Parallel()
	assertCurrentSchema(t, newDB(t))

	db := newEmptyDB(t)
	raw, err := os.ReadFile("../../internal/migrations/create_tables.sql")
	require.NoError(t, err)
	execScript(t, db, string(raw))
	assertCurrentSchema(t, db)
	assertLeaderMembers(t, db, "mq_coordinator_leader_lock")
	require.NoError(t, dbmq.NewAdminClient(db).InitDB(), "SQL 建表后 InitDB 应可直接执行")
	assertCurrentSchema(t, db)
}

// 选主成员表：已有数据库再次执行 InitDB 时应补齐，自定义锁表名由 InitLeaderLock 创建；迁移见 TestMigration_UpDown。
func TestSchema_LeaderMembers(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	admin := dbmq.NewAdminClient(db)
	require.NoError(t, db.Exec("DROP TABLE mq_coordinator_leader_lock_members").Error)
	require.NoError(t, admin.InitDB())
	assertLeaderMembers(t, db, "mq_coordinator_leader_lock")

	require.NoError(t, admin.InitLeaderLock("custom_lock"))
	require.NoError(t, admin.InitLeaderLock("custom_lock"), "重复执行应无副作用")
	assertLeaderMembers(t, db, "custom_lock")
	coord := dbmq.NewCoordinator(dbmq.CoordinatorConfig{LockTable: "custom_lock", NodeAddr: "n", DB: db})
	coord.Start()
	defer coord.Stop()
	require.Eventually(t, coord.IsLeader, readyTimeout, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		var n int64
		return db.Table("custom_lock_members").Where("node_ip LIKE 'n#%'").Count(&n).Error == nil && n == 1
	}, readyTimeout, 50*time.Millisecond)
}

func execScript(t *testing.T, db *gorm.DB, script string) {
	t.Helper()
	var lines []string
	for line := range strings.Lines(script) {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			lines = append(lines, line)
		}
	}
	for stmt := range strings.SplitSeq(strings.Join(lines, ""), ";\n") {
		if strings.TrimSpace(stmt) != "" {
			require.NoError(t, db.Exec(stmt).Error)
		}
	}
}

// 迁移前的表结构（取自旧版 create_tables.sql，包含全部 6 个二级索引）
const legacySchema = `
CREATE TABLE mq_messages (
    id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    ` + "`partition`" + ` INT UNSIGNED NOT NULL,
    message_key VARCHAR(255) DEFAULT NULL,
    headers JSON DEFAULT NULL,
    body JSON NOT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_created_at (created_at),
    INDEX idx_message_key (message_key),
    INDEX idx_consume_pull (topic, ` + "`partition`" + `, id),
    INDEX idx_topic_partition_created (topic, ` + "`partition`" + `, created_at),
    INDEX idx_topic_created_id (topic, created_at DESC, id DESC),
    INDEX idx_topic_partition_created_id (topic, ` + "`partition`" + `, created_at DESC, id DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
CREATE TABLE mq_consumer_group_consumption_progress (
    group_id VARCHAR(255) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    ` + "`partition`" + ` INT UNSIGNED NOT NULL,
    last_consumed_message_id BIGINT NOT NULL DEFAULT -1,
    subscription_registered_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    subscription_start_watermark BIGINT DEFAULT NULL,
    generation_id INT UNSIGNED NOT NULL,
    metadata VARCHAR(255) DEFAULT '',
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (group_id, topic, ` + "`partition`" + `),
    INDEX idx_generation_id (generation_id),
    INDEX idx_last_consumed (last_consumed_message_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
`

// newLegacyDB 创建旧版结构的库，写入 n 条消息（分区 0），消费组 g 已消费到第 consumed 条
func newLegacyDB(t *testing.T, n, consumed int) *gorm.DB {
	t.Helper()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	require.NoError(t, db.Exec("DROP TABLE mq_inbox, mq_messages, mq_message_batches, mq_message_sequence, mq_consumer_group_progress, mq_coordinator_leader_lock_members").Error)
	execScript(t, db, legacySchema)
	require.NoError(t, db.Exec("ALTER TABLE mq_consumer_heartbeats ADD INDEX idx_generation_id (generation_id)").Error)
	require.NoError(t, db.Exec("ALTER TABLE mq_manual_partition_assignments ADD INDEX idx_group (group_id)").Error)
	insertLegacy(t, db, n)
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_consumption_progress (group_id, topic, `partition`, last_consumed_message_id, subscription_start_watermark, generation_id) VALUES ('g', 't', 0, ?, 1, 1)", consumed).Error)
	return db
}

func insertLegacy(t *testing.T, db *gorm.DB, n int) {
	t.Helper()
	for i := range n {
		require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 0, '', '{}', ?)", fmt.Sprintf(`{"n":%d}`, i+1)).Error)
	}
}

func legacyProgress(t *testing.T, db *gorm.DB) int64 {
	t.Helper()
	var v int64
	require.NoError(t, db.Raw("SELECT last_consumed_message_id FROM mq_consumer_group_consumption_progress WHERE group_id = 'g'").Scan(&v).Error)
	return v
}

func tableExists(t *testing.T, db *gorm.DB, name string) bool {
	t.Helper()
	return db.Migrator().HasTable(name)
}

func TestMigration_UpDown(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 30, 10)
	admin := dbmq.NewAdminClient(db)

	require.ErrorContains(t, admin.InitDB(), "dbmq-migrate up", "旧版结构必须先停机迁移")
	require.False(t, tableExists(t, db, "mq_consumer_group_progress"), "InitDB 被拒绝时不得建表")

	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.MigrateToSeq(bg, false), "重复执行应为空操作")
	assertLeaderMembers(t, db, "mq_coordinator_leader_lock")
	require.NoError(t, admin.InitDB())
	assertCurrentSchema(t, db)
	assert.Equal(t, int64(10), committed(t, db, "g", "t", 0))

	// 迁移后：从第 11 条继续，积压与新消息均不丢不重
	fresh := send(t, newProducer(t, db), "t", 5)
	relayAll(t, db)
	assertSizesMatchBodies(t, db)
	func() {
		coord := newCoordinator(db)
		coord.Start()
		defer coord.Stop()
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
		waitReady(t, c)
		var got []int64
		for len(got) < 25 {
			ms := poll(t, c)
			got = append(got, numbersOf(ms)...)
			c.Acknowledge(ms...)
			require.NoError(t, c.CommitSync(bg))
			if len(ms) == 0 && t.Failed() {
				return
			}
		}
		want := make([]int64, 0, 25)
		for id := int64(11); id <= 30; id++ {
			want = append(want, id)
		}
		assert.Equal(t, append(want, fresh...), got)
		c.Close()
	}()

	// 回滚：未消费的消息，包括尚未转发的，都必须落在进度之后
	consumed := committed(t, db, "g", "t", 0)
	backlog := send(t, newProducer(t, db), "t", 2)
	relayAll(t, db)
	backlog = append(backlog, send(t, newProducer(t, db), "t", 2)...)
	require.EqualValues(t, 2, pendingIn(t, db))
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_group_progress (group_id, topic, `partition`, last_consumed_seq, subscription_start_watermark, generation_id) SELECT 'new', topic, `partition`, last_consumed_seq, last_consumed_seq - 1, 1 FROM mq_consumer_group_progress WHERE group_id = 'g'").Error)
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	require.NoError(t, admin.RollbackFromSeq(bg, false), "重复执行应无副作用")
	assert.Equal(t, consumed, legacyProgress(t, db))
	var left []int64
	require.NoError(t, db.Raw("SELECT body->'$.n' FROM mq_messages WHERE id > ? ORDER BY id", consumed).Scan(&left).Error)
	assert.Equal(t, backlog, left)
	assert.False(t, tableExists(t, db, "mq_inbox"))
	assert.False(t, tableExists(t, db, "mq_message_sequence"))
	assert.False(t, tableExists(t, db, "mq_message_batches"))
	assert.False(t, tableExists(t, db, "mq_consumer_group_progress"))
	assertLeaderMembers(t, db, "mq_coordinator_leader_lock") // 旧版使用相同的选主依赖库，保留该表
	assert.ElementsMatch(t, []indexRow{
		{"PRIMARY", "id"},
		{"idx_created_at", "created_at"},
		{"idx_consume_pull", "topic,partition,id"},
		{"idx_topic_created_id", "topic,created_at,id"},
		{"idx_topic_partition_created_id", "topic,partition,created_at,id"},
	}, indexes(t, db, "mq_messages"))

	// 回滚后可以再次迁移
	insertLegacy(t, db, 2)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.InitDB())
	assert.Equal(t, consumed, committed(t, db, "g", "t", 0))
	for _, group := range []string{"g", "new"} { // 在新版中登记的消费组，起始位置是 seq
		metrics, err := query.NewConsumerQuery(db).GetConsumerGroupMetrics(bg, group)
		require.NoError(t, err)
		require.Len(t, metrics.PartitionLags, 1)
		assert.Positive(t, metrics.PartitionLags[0].ConsumedMessages, group)
	}

	// 列的顺序须与新装的一致，否则用不带列名的导出文件换库时，各列会错位。mq_messages 除外：它有生成列，mysqldump 总会写出列名
	columns := func(db *gorm.DB) (names []string) {
		require.NoError(t, db.Raw("SELECT CONCAT(TABLE_NAME, '.', COLUMN_NAME) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME <> 'mq_messages' ORDER BY TABLE_NAME, ORDINAL_POSITION").Scan(&names).Error)
		return names
	}
	assert.Equal(t, columns(newDB(t)), columns(db))
}

// 库的默认字符集不是 utf8mb4 时，InitDB 建的表也须能保存任意 Key；补建的表须与已有的表排序规则一致。
func TestInitDB_Charset(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct{ database, want string }{
		"latin1":  {"latin1", "utf8mb4_unicode_ci"},
		"utf8mb3": {"utf8mb3", "utf8mb4_unicode_ci"},
		"utf8mb4": {"utf8mb4 COLLATE utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newEmptyDB(t)
			alter := "ALTER DATABASE " + dbName(t, db) + " CHARACTER SET "
			require.NoError(t, db.Exec(alter+c.database).Error)
			db = openDB(t, dbName(t, db)) // 使新的默认字符集在各连接上生效
			defer closeDB(db)
			require.NoError(t, dbmq.NewAdminClient(db).InitDB())

			topic, key := "订单", "客户-😀"
			createTopic(t, db, topic, 1, nil)
			_, err := newProducer(t, db).Send(bg, dbmq.ProducerMessage{Topic: topic, Key: key, Value: []byte("1")})
			require.NoError(t, err)
			relayAll(t, db)
			ms, err := fetchFrom(bg, messagerepo.New(db), topic, 0, 0, 1)
			require.NoError(t, err)
			require.Len(t, ms, 1)
			assert.Equal(t, key, ms[0].MessageKey)

			// 库的默认值此后被修改，缺少的表由 InitDB 补建
			require.NoError(t, db.Exec(alter+"utf8mb4 COLLATE utf8mb4_bin").Error)
			require.NoError(t, db.Exec("DROP TABLE mq_consumer_group_progress").Error)
			require.NoError(t, dbmq.NewAdminClient(db).InitDB())
			var collations []string
			require.NoError(t, db.Raw("SELECT DISTINCT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME NOT LIKE 'mq_coordinator%'").Scan(&collations).Error)
			assert.Equal(t, []string{c.want}, collations)
		})
	}
}

// 数据库开启 sql_safe_updates 时也能迁移、回滚和删除 Topic，且不影响使用方的会话设置。
// v0.1.x 没有手动分配表：迁移后不执行 InitDB 也必须能消费
func TestMigration_WithoutManualAssignments(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 1)
	require.NoError(t, db.Exec("DROP TABLE mq_manual_partition_assignments").Error)
	require.NoError(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, false))

	coord := newCoordinator(db)
	coord.Start()
	defer coord.Stop()
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)
	assert.Len(t, poll(t, c), 2)
}

func TestMigration_SafeUpdates(t *testing.T) {
	t.Parallel()
	db := openDB(t, dbName(t, newLegacyDB(t, 3, 1)), "sql_safe_updates", "1")
	defer closeDB(db)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(2) // 迁移占用一条，取消时还需要一条
	admin := dbmq.NewAdminClient(db)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	assert.EqualValues(t, 1, legacyProgress(t, db))
	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.DeleteTopics(bg, []string{"t"}))
	assert.Zero(t, countRows(t, db, "mq_consumer_group_progress"))
	for range 2 {
		conn, err := sqlDB.Conn(bg)
		require.NoError(t, err)
		defer conn.Close()
		var safe int
		require.NoError(t, conn.QueryRowContext(bg, "SELECT @@SESSION.sql_safe_updates").Scan(&safe))
		assert.Equal(t, 1, safe)
	}
}

// 数据库限制了语句的执行时间时，扫描整张消息表的检查也须能完成。
func TestMigration_MaxExecutionTime(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 1, 1)
	require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 0, '', '{}', CONCAT('[', REPEAT('1,', 5000000), '1]'))").Error)
	limited := openDB(t, dbName(t, db), "max_execution_time", "50")
	defer closeDB(limited)
	admin := dbmq.NewAdminClient(limited)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	sqlDB, err := limited.DB()
	require.NoError(t, err)
	for range sqlDB.Stats().Idle {
		conn, err := sqlDB.Conn(bg)
		require.NoError(t, err)
		defer conn.Close()
		var ms int
		require.NoError(t, conn.QueryRowContext(bg, "SELECT @@SESSION.max_execution_time").Scan(&ms))
		assert.Equal(t, 50, ms, "不得影响使用方的会话设置")
	}
}

// 回滚期间仍有生产者在事务中发送：须等它结束，且不得丢失它的消息，重跑即可完成。
func TestMigration_DownWaitsForSend(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 3)
	admin := dbmq.NewAdminClient(db)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	tx := db.Begin()
	defer tx.Rollback()
	late := send(t, newProducer(t, tx), "t", 1)

	limited := openDB(t, dbName(t, db), "lock_wait_timeout", "1")
	defer closeDB(limited)
	require.ErrorContains(t, dbmq.NewAdminClient(limited).RollbackFromSeq(bg, false), "INNODB_TRX", "须说明被谁挡住")

	done := make(chan error, 1)
	go func() { done <- admin.RollbackFromSeq(bg, false) }()
	require.Eventually(t, func() bool { return waiting(t, db, "LOCK TABLES") == 1 }, 20*time.Second, 20*time.Millisecond)
	require.NoError(t, tx.Commit().Error)
	require.ErrorContains(t, <-done, "仍有生产者")
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	var left []int64
	require.NoError(t, db.Raw("SELECT body->'$.n' FROM mq_messages WHERE id > ?", legacyProgress(t, db)).Scan(&left).Error)
	assert.Equal(t, late, left)
}

// 回滚后又写入了其他分区的消息。再次升级后，滞后的消费组仍须列出。
func TestMigration_StaleProgressAfterDown(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 3)
	admin := dbmq.NewAdminClient(db)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	backdate(t, db, 10)
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 1, '', '{}', '1'), ('t', 1, '', '{}', '1'), ('t', 0, '', '{}', '1')").Error)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	check := func() {
		t.Helper()
		stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 5)
		require.NoError(t, err)
		require.Len(t, stale, 1)
		assert.EqualValues(t, 1, stale[0].LagCount)
		assert.Equal(t, 10, stale[0].StaleDays)
	}
	check()
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	require.NoError(t, admin.MigrateToSeq(bg, false))
	check()

	require.NoError(t, db.Exec("DELETE FROM mq_message_batches WHERE last_seq <= 3").Error)
	stale, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 5)
	require.NoError(t, err)
	require.Empty(t, stale, "已消费到的消息已清理")
}

// 存量消息体经迁移、回滚后内容不变；新版写入的消息体在回滚时由 MySQL 规范化，空消息体变为 null。
func TestMigration_Body(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 0, 0)
	admin := dbmq.NewAdminClient(db)
	for _, body := range []string{
		`{"b":1,"a":[1.0,1e2,0.1,18446744073709551615,123456789012345678901234567890]}`,
		`"中文😀\"\\\n\u0001"`, `null`, `{}`, `{"x":"` + strings.Repeat("长", 100000) + `"}`,
	} {
		require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('t', 0, '', '{}', ?)", body).Error)
	}
	legacy := bodies(t, db)

	require.NoError(t, admin.MigrateToSeq(bg, false))
	require.NoError(t, admin.InitDB())
	assert.Equal(t, "payload longblob", bodyType(t, db))
	assert.Equal(t, legacy, bodies(t, db))

	const number = "123456789012345678901234567890"
	p := newProducer(t, db)
	for _, body := range []string{number, ""} {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(body)})
		require.NoError(t, err)
	}
	relayAll(t, db)
	assert.Equal(t, append(slices.Clone(legacy), number, ""), bodies(t, db))

	// 旧版无法保存的消息体：必须在修改任何内容之前拒绝回滚
	_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`1e400`)})
	require.NoError(t, err)
	require.ErrorContains(t, admin.RollbackFromSeq(bg, false), fmt.Sprintf("[%d]", lastID(t, db)))
	assert.True(t, tableExists(t, db, "mq_consumer_group_progress"))
	assert.True(t, tableExists(t, db, "mq_inbox"))
	assert.Equal(t, append(slices.Clone(legacy), number, "", "1e400"), bodies(t, db))
	require.NoError(t, db.Exec("DELETE FROM mq_messages WHERE id = ?", lastID(t, db)).Error)
	for _, body := range []string{
		`{"` + strings.Repeat("k", 65536) + `":1}`,          // 键过长，只在存储时才报错
		strings.Repeat("[", 101) + strings.Repeat("]", 101), // 嵌套过深
	} {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(body)})
		require.NoError(t, err)
		bad := lastID(t, db)
		send(t, p, "t", 2)
		require.ErrorContains(t, admin.RollbackFromSeq(bg, false), fmt.Sprintf("[%d]", bad))
		require.NoError(t, db.Exec("DELETE FROM mq_messages WHERE id >= ?", bad).Error)
	}

	require.NoError(t, admin.RollbackFromSeq(bg, false))
	// 大整数被 MySQL 转为 double，末位的写法因平台而异
	normalized, err := strconv.ParseFloat(bodies(t, db)[len(legacy)], 64)
	require.NoError(t, err)
	assert.InEpsilon(t, 123456789012345678901234567890.0, normalized, 1e-15)
	want := append(slices.Clone(legacy), bodies(t, db)[len(legacy)], "null")
	assert.Equal(t, "body json", bodyType(t, db))
	assert.Equal(t, want, bodies(t, db))

	// 模拟回滚中断在“已转为文本、尚未转为 JSON”：可以继续回滚，也可以改为重新迁移
	const toText = "ALTER TABLE mq_messages MODIFY body LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"
	require.NoError(t, db.Exec(toText).Error)
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	assert.Equal(t, "body json", bodyType(t, db))
	assert.Equal(t, want, bodies(t, db))
	require.NoError(t, db.Exec(toText).Error)
	require.NoError(t, admin.MigrateToSeq(bg, false))
	assert.Equal(t, "payload longblob", bodyType(t, db))
	assert.Equal(t, want, bodies(t, db))
}

// assertContinues 断言迁移后已有消息的 seq 为 migrated，其后恰有一条新消息且 seq 更大
func assertContinues(t *testing.T, migrated, seqs []int64) {
	t.Helper()
	require.Len(t, seqs, len(migrated)+1)
	assert.Equal(t, migrated, seqs[:len(migrated)])
	assert.Greater(t, seqs[len(migrated)], migrated[len(migrated)-1])
}

// 旧版按应用的时区写入心跳，新版按数据库的时区判断。异常退出的旧消费者不能因时区不同而在数小时内被当作在线，否则分给它的分区一直积压
func TestMigration_CrashedConsumerInOtherTimezone(t *testing.T) {
	t.Parallel()
	db := newLegacyDB(t, 3, 0)
	admin := dbmq.NewAdminClient(db)
	crash := func() {
		require.NoError(t, db.Exec("REPLACE INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat)"+
			" VALUES ('g', 'crashed', 1, '[\"t\"]', '[]', FALSE, NOW(3) + INTERVAL 14 HOUR)").Error)
	}
	online := func() (n int64) {
		require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_consumer_heartbeats WHERE last_heartbeat > NOW(3) - INTERVAL 1 MINUTE").Scan(&n).Error)
		return n
	}
	crash()
	require.NoError(t, admin.MigrateToSeq(bg, false))
	assert.Zero(t, online(), "升级后")
	crash()
	require.NoError(t, admin.RollbackFromSeq(bg, false))
	assert.Zero(t, online(), "回滚后")
}

func TestMigration_Guards(t *testing.T) {
	t.Parallel()

	t.Run("拒绝在线消费者", func(t *testing.T) {
		db := newLegacyDB(t, 3, 0)
		admin := dbmq.NewAdminClient(db)
		// 应用可能使用与迁移工具不同的时区，且异常退出的消费者不得阻止迁移
		remote := openDB(t, dbName(t, db))
		defer closeDB(remote)
		beat := func(consumer string, offset time.Duration) {
			require.NoError(t, remote.Save(&heartbeatrepo.HeartbeatPO{GroupID: "g", ConsumerID: consumer, GenerationID: 1, LastHeartbeat: time.Now().Add(offset)}).Error)
		}
		beat("crashed", 0)
		beat("ahead", 13*time.Hour)
		beat("behind", -8*time.Hour)
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for {
				select {
				case <-stop:
					return
				case <-time.After(3 * time.Second):
					beat("ahead", 13*time.Hour)
					beat("behind", -8*time.Hour)
				}
			}
		}()
		require.ErrorContains(t, admin.MigrateToSeq(bg, false), "请先停止所有服务: g/ahead, g/behind")
		require.False(t, tableExists(t, db, "mq_message_batches"), "被拒绝时不得修改表结构")
		close(stop)
		<-stopped
		require.NoError(t, admin.MigrateToSeq(bg, false), "消费者全部停止后应允许迁移")
	})

	t.Run("拒绝运行中的协调器", func(t *testing.T) {
		t.Parallel()
		db := newLegacyDB(t, 3, 0)
		admin := dbmq.NewAdminClient(db)
		renew := func() {
			assert.NoError(t, db.Exec("REPLACE INTO mq_coordinator_leader_lock (lock_name, leader_ip, expire_time) VALUES ('l', '', NOW(3) + INTERVAL 10 SECOND)").Error)
		}
		renew()
		renewed := time.AfterFunc(5*time.Second, renew)
		defer renewed.Stop()
		require.ErrorContains(t, admin.MigrateToSeq(bg, false), "仍有协调器在运行")
		require.NoError(t, admin.MigrateToSeq(bg, false), "协调器停止后应允许迁移")
	})

	t.Run("中断后数据库不再继续执行", func(t *testing.T) {
		t.Parallel()
		db := newLegacyDB(t, 3, 0)
		reader := db.Begin() // 长查询占用表，使改表语句一直等待
		defer reader.Rollback()
		require.NoError(t, reader.Exec("SELECT COUNT(*) FROM mq_messages").Error)
		altering := func() (n int64) {
			require.NoError(t, db.Raw("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB = DATABASE() AND INFO LIKE 'ALTER TABLE%'").Scan(&n).Error)
			return n
		}
		ctx, cancel := context.WithCancel(bg)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- dbmq.NewAdminClient(db).MigrateToSeq(ctx, true) }()
		require.Eventually(t, func() bool { return altering() == 1 }, 10*time.Second, 20*time.Millisecond)
		cancel()
		require.Error(t, <-done)
		require.Eventually(t, func() bool { return altering() == 0 }, 5*time.Second, 20*time.Millisecond)
		require.NoError(t, reader.Rollback().Error)
		assert.Equal(t, "body json", bodyType(t, db), "表结构须保持不变")
		require.NoError(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, true), "可以重新执行")
	})

	t.Run("持锁的主机断电", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		proxy, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer proxy.Close()
		var lost atomic.Bool
		other := openWith(t, db, func(cfg *mysqldriver.Config) {
			target := cfg.Addr
			cfg.Addr = proxy.Addr().String()
			relay := func(dst, src net.Conn) {
				buf := make([]byte, 64<<10)
				for {
					n, err := src.Read(buf)
					if bytes.Contains(buf[:n], []byte("DO RELEASE_LOCK")) {
						lost.Store(true)
					}
					if err != nil || lost.Load() {
						return // 不断开连接，数据库无从得知
					}
					_, _ = dst.Write(buf[:n])
				}
			}
			go func() {
				for {
					client, err := proxy.Accept()
					if err != nil {
						return
					}
					server, err := net.Dial("tcp", target)
					if err != nil {
						return
					}
					go relay(server, client)
					go relay(client, server)
				}
			}()
		})
		go func() { _ = dbmq.NewAdminClient(other).InitDB() }()
		require.Eventually(t, lost.Load, 20*time.Second, 5*time.Millisecond)
		require.NoError(t, dbmq.NewAdminClient(db).InitDB(), "其他实例仍须能启动")
	})

	t.Run("并发执行", func(t *testing.T) {
		db := newLegacyDB(t, 50, 5)
		var wg sync.WaitGroup
		var succeeded atomic.Int32
		for i := range 6 {
			wg.Go(func() {
				time.Sleep(time.Duration(i) * 7 * time.Millisecond)
				err := dbmq.NewAdminClient(db).MigrateToSeq(bg, false)
				if err == nil {
					succeeded.Add(1)
				} else {
					assert.ErrorContains(t, err, "另一个迁移、回滚或初始化仍在执行")
				}
			})
		}
		wg.Wait()
		assert.Positive(t, succeeded.Load())
		send(t, newProducer(t, db), "t", 1)
		relayAll(t, db)
		assert.Len(t, seqsOf(t, db, "t", 0), 51)
	})

	t.Run("计数器丢失", func(t *testing.T) {
		db := newLegacyDB(t, 5, 5)
		admin := dbmq.NewAdminClient(db)
		require.NoError(t, admin.MigrateToSeq(bg, false))
		require.NoError(t, db.Exec("DELETE FROM mq_message_sequence").Error)
		require.NoError(t, admin.MigrateToSeq(bg, false), "重新执行应补齐计数器")
		send(t, newProducer(t, db), "t", 1)
		relayAll(t, db)
		assertContinues(t, []int64{1, 2, 3, 4, 5}, seqsOf(t, db, "t", 0))
	})

	// 库的默认字符集常与旧表不同：8.0 默认为 utf8mb4_0900_ai_ci，旧脚本使用 utf8mb4_unicode_ci
	t.Run("库默认字符集不同", func(t *testing.T) {
		for _, charset := range []string{"utf8mb4 COLLATE utf8mb4_general_ci", "latin1"} {
			db := newLegacyDB(t, 0, 0)
			admin := dbmq.NewAdminClient(db)
			require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, body) VALUES ('订单', 0, '', '{}', '{}')").Error)
			require.NoError(t, db.Exec("ALTER DATABASE "+dbName(t, db)+" CHARACTER SET "+charset).Error)
			require.NoError(t, admin.MigrateToSeq(bg, false), charset)
			var topic string
			require.NoError(t, db.Raw("SELECT topic FROM mq_message_batches").Scan(&topic).Error)
			assert.Equal(t, "订单", topic)
			_, err := query.NewConsumerQuery(db).GetStaleProgress(bg, 1)
			require.NoError(t, err, charset)

			// 批次表与进度表的排序规则不同时也必须能回滚
			require.NoError(t, db.Exec("ALTER TABLE mq_message_batches CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci").Error)
			require.NoError(t, admin.RollbackFromSeq(bg, false), charset)
		}
	})

	t.Run("中断后续跑", func(t *testing.T) {
		db := newLegacyDB(t, 5, 5)
		admin := dbmq.NewAdminClient(db)
		// 模拟停在改名之前，期间又写入了消息，残留的批次与计数器已过期
		require.NoError(t, admin.MigrateToSeq(bg, false))
		require.NoError(t, db.Exec("ALTER TABLE mq_consumer_group_progress CHANGE last_consumed_seq last_consumed_message_id BIGINT NOT NULL, RENAME TO mq_consumer_group_consumption_progress").Error)
		for range 5 {
			require.NoError(t, db.Exec("INSERT INTO mq_messages (topic, `partition`, message_key, headers, payload) VALUES ('t', 0, '', '{}', '{}')").Error)
		}
		require.NoError(t, admin.MigrateToSeq(bg, false))
		send(t, newProducer(t, db), "t", 1)
		relayAll(t, db)
		assertContinues(t, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, seqsOf(t, db, "t", 0))
	})

	t.Run("消息已清理时不回退", func(t *testing.T) {
		db := newLegacyDB(t, 0, 5000)
		require.NoError(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, false))
		send(t, newProducer(t, db), "t", 1)
		relayAll(t, db)
		seqs := seqsOf(t, db, "t", 0)
		require.Len(t, seqs, 1)
		assert.Greater(t, seqs[0], int64(5000), "新消息的 seq 必须大于已有消费进度")
	})

	t.Run("新旧进度表并存", func(t *testing.T) {
		db := newLegacyDB(t, 0, 0)
		require.NoError(t, db.Exec("CREATE TABLE mq_consumer_group_progress LIKE mq_consumer_group_consumption_progress").Error)
		require.ErrorContains(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, false), "同时存在")
	})
}
