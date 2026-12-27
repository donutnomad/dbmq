//go:build integration

package regression

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 单个消费者持有上万个分区时，查询新消息的语句不得超过 65535 个参数的上限。
func TestHasNew_ManyPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 14000, nil)
	repo := messagerepo.New(db)
	requests := lo.Times(14000, func(i int) message.FetchRequest {
		return message.FetchRequest{Topic: "t", Partition: uint(i), Limit: 1}
	})
	found, err := repo.HasNew(bg, requests)
	require.NoError(t, err)
	assert.False(t, found)
	require.NoError(t, repo.CreateBatch(bg, []*message.Message{{Topic: "t", Partition: 13999, Body: []byte("1")}}))
	for _, numbered := range []bool{false, true} {
		if numbered {
			assignAll(t, db)
		}
		found, err = repo.HasNew(bg, requests)
		require.NoError(t, err)
		assert.True(t, found, "已编号：%v", numbered)
	}
}

// 备份等长事务期间，删除的条目无法被 purge，删除 Topic 时取下一页的耗时不得随已删除的数量增长。
func TestAdmin_DeleteTopicPagesDuringLongTransaction(t *testing.T) {
	t.Parallel()
	for name, seq := range map[string]string{"已编号": "n", "未编号": "NULL"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "big", 2, nil)
			const rows = 150_000
			numbers := " FROM (WITH RECURSIVE t(n) AS (SELECT /*+ SET_VAR(cte_max_recursion_depth = 1000000) */ 1 UNION ALL SELECT n + 1 FROM t WHERE n < ?) SELECT n FROM t) AS numbers"
			require.NoError(t, db.Exec("INSERT INTO mq_messages (id, topic, `partition`, message_key, headers, payload) SELECT n, 'big', n % 2, '', '{}', '1'"+numbers, rows).Error)
			require.NoError(t, db.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id, size_bytes, last_seq) SELECT 'big', n % 2, n, n, 1, "+seq+numbers, rows).Error)

			snapshot := db.Begin()
			require.NoError(t, snapshot.Error)
			defer snapshot.Rollback()
			countRows(t, snapshot, "mq_topics")
			require.NoError(t, snapshot.Exec("INSERT INTO mq_message_sequence (id, next_seq) VALUES (99, 1)").Error) // 有写入的事务才会使查询扫过已删除的条目

			var pages []time.Duration
			log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, elapsed time.Duration) {
				if strings.HasPrefix(sql, "SELECT `id`, `partition`, `first_id`") {
					pages = append(pages, elapsed)
				}
			}}
			require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: log})).DeleteTopics(bg, []string{"big"}))
			assert.Zero(t, countRows(t, db, "mq_messages"))
			assert.Zero(t, countRows(t, db, "mq_message_batches"))
			quarter := len(pages) / 4
			require.Positive(t, quarter)
			median := func(d []time.Duration) time.Duration { return slices.Sorted(slices.Values(d))[len(d)/2] }
			first, last := median(pages[:quarter]), median(pages[len(pages)-quarter:])
			t.Logf("%d 页，前四分之一的中位数 %v，后四分之一 %v", len(pages), first, last)
			assert.Less(t, last, 3*first+3*time.Millisecond)
		})
	}
}

// 分区多、消息少的 Topic，删除时不得逐分区往返。
func TestAdmin_DeleteTopicManyPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "many", 1000, nil)
	createTopic(t, db, "other", 1, nil)
	var ms []*message.Message
	for i := range 2000 {
		ms = append(ms, &message.Message{Topic: "many", Partition: uint(i % 1000), Body: []byte("1")})
	}
	ms = append(ms, &message.Message{Topic: "other", Body: []byte("1")})
	for chunk := range slices.Chunk(ms, 700) { // 部分已编号，部分未编号
		assignAll(t, db)
		require.NoError(t, messagerepo.New(db).CreateBatch(bg, chunk))
	}
	statements := 0
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(string, time.Duration) { statements++ }}
	require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: log})).DeleteTopics(bg, []string{"many"}))
	assert.Less(t, statements, 60)
	assert.EqualValues(t, 1, countRows(t, db, "mq_messages"))
	assert.EqualValues(t, 1, countRows(t, db, "mq_message_batches"))
}

// 删除期间持续写入时，留给最后一个事务的消息须很少：它持有 Topic 的锁，时间过长会阻塞写入。
func TestAdmin_DeleteTopicWhileWriting(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	repo := messagerepo.New(db)
	write := func(n int) {
		require.NoError(t, repo.CreateBatch(bg, lo.Times(n, func(int) *message.Message { return &message.Message{Topic: "t", Body: []byte("1")} })))
	}
	write(3000)
	var remaining int64
	pages, locked := 0, false
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		switch {
		case strings.HasPrefix(sql, "SELECT `id`, ") && strings.Contains(sql, "`first_id`") && pages < 3:
			pages++
			write(1500 / pages)
		case strings.Contains(sql, "FOR UPDATE") && !locked:
			locked = true
			remaining = countRows(t, db, "mq_messages")
		}
	}}
	require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: log})).DeleteTopics(bg, []string{"t"}))
	require.True(t, locked)
	assert.Less(t, remaining, int64(1000))
	assert.Zero(t, countRows(t, db, "mq_messages"))
	assert.Zero(t, countRows(t, db, "mq_message_batches"))
}

// 写入比删除快时，重复删除只会使剩余更多，须及时停止并完成删除。
func TestAdmin_DeleteTopicWritesOutpace(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	repo := messagerepo.New(db)
	write := func() {
		require.NoError(t, repo.CreateBatch(bg, lo.Times(1500, func(int) *message.Message { return &message.Message{Topic: "t", Body: []byte("1")} })))
	}
	write()
	passes := 0
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		if strings.HasPrefix(sql, "SELECT COALESCE(MAX(`id`), 0)") { // 每遍开始时
			passes++
			write()
		}
	}}
	require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: log})).DeleteTopics(bg, []string{"t"}))
	assert.Equal(t, 2, passes)
	assert.Zero(t, countRows(t, db, "mq_messages"))
	assert.Zero(t, countRows(t, db, "mq_message_batches"))
}

// 没有过期消息的分区，清理时不得回表扫描批次；有过期消息时仍须删除。
func TestCleanup_NothingExpired(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	assignAll(t, db)
	var scans int
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		if strings.Contains(sql, "FORCE INDEX (`idx_consume`)") {
			scans++
		}
	}}
	repo := messagerepo.New(db.Session(&gorm.Session{Logger: log}))
	clean := func() int64 {
		n, err := repo.DeleteExpired(bg, "", "t", 0, 1<<62, time.Now().Add(-time.Hour), 1000)
		require.NoError(t, err)
		return n
	}
	assert.Zero(t, clean())
	assert.Zero(t, scans)
	backdate(t, db, 1)
	assert.EqualValues(t, 5, clean())
	assert.Positive(t, scans)
}

// precheckTimeout 使确认有无过期消息的查询超时
type precheckTimeout struct{ *sql.DB }

func (p precheckTimeout) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if strings.Contains(query, "idx_topic_partition_created") {
		return nil, &mysqldriver.MySQLError{Number: 3024}
	}
	return p.DB.QueryContext(ctx, query, args...)
}

// 长事务期间，确认有无过期消息需扫过大量已删除的消息。超时后须改为扫描批次，否则该分区不再清理。
func TestCleanup_PrecheckTimeout(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	assignAll(t, db)
	backdate(t, db, 1)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	slow, err := gorm.Open(mysql.New(mysql.Config{Conn: precheckTimeout{sqlDB}, SkipInitializeWithVersion: true}), &gorm.Config{Logger: db.Logger, DisableAutomaticPing: true})
	require.NoError(t, err)
	n, err := messagerepo.New(slow).DeleteExpired(bg, "", "t", 0, 1<<62, time.Now().Add(-time.Hour), 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 5, n)
}

// 滚动发布多次后，保留期内的旧成员可能有上千个，每次重新均衡不得都改写它们。
func TestRebalance_KeepsClearedMembers(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	heartbeats, groups := heartbeatrepo.New(db), consumergrouprepo.New(db)
	require.NoError(t, heartbeats.Upsert(bg, "g", "old", []string{"t"}))
	first, err := groups.IncrementAndUpdateAssignments(bg, "g", map[string][]types.PartitionInfo{"old": {{Topic: "t"}}})
	require.NoError(t, err)
	require.NoError(t, heartbeats.Upsert(bg, "g", "new", []string{"t"}))
	generation := func(consumer string) uint {
		hb, err := heartbeats.Get(bg, "g", consumer)
		require.NoError(t, err)
		return hb.GenerationID
	}
	var generations []uint
	for range 2 {
		g, err := groups.IncrementAndUpdateAssignments(bg, "g", map[string][]types.PartitionInfo{"new": {{Topic: "t"}}})
		require.NoError(t, err)
		assert.Equal(t, g, generation("new"))
		assert.Empty(t, assignment(t, db, "g", "old"))
		generations = append(generations, generation("old"))
	}
	assert.Greater(t, generations[0], first, "旧成员可能只是心跳超时，须得知分区已被收回")
	assert.Equal(t, generations[0], generations[1], "已清空的成员被再次改写")
}
