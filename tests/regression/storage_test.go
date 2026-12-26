//go:build integration

package regression

import (
	"context"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func messagesIn(t *testing.T, db *gorm.DB, topic string, partition uint) (n int64) {
	t.Helper()
	require.NoError(t, db.Model(&messagerepo.MessagePO{}).Where("topic = ? AND `partition` = ?", topic, partition).Count(&n).Error)
	return n
}

// 以极大的保留时间表示永久保留时，不得因溢出而立即删除消息。
func TestRetention_HugeValues(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	p := newProducer(t, db)
	configs := map[string]*dbmq.TopicConfig{
		"ms-max":   {RetentionMs: lo.ToPtr[int64](math.MaxInt64)},
		"ms-1e13":  {RetentionMs: lo.ToPtr[int64](1e13)},
		"hour-max": {RetentionHours: lo.ToPtr(math.MaxInt64)},
		"hour-1e7": {RetentionHours: lo.ToPtr(9999999)},
	}
	for topic, cfg := range configs {
		createTopic(t, db, topic, 1, cfg)
		send(t, p, topic, 3)
	}
	assignAll(t, db)
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	for topic := range configs {
		assert.EqualValues(t, 3, messagesIn(t, db, topic, 0), topic)
	}

	err := dbmq.NewAdminClient(db).CreateTopic(bg, dbmq.NewTopicRequest{Name: "c", NumPartitions: 1, Config: &dbmq.TopicConfig{CleanupPolicy: "compact"}})
	assert.ErrorContains(t, err, "compact", "未实现的清理策略须报错，而不是按时间删除")
}

// 清空消息表后自增 ID 从头开始。如果批次表没有一起清空，旧批次会指向其他 Topic 的新消息：不得误投、误删。
func TestTruncate_MessagesOnly(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := messagerepo.New(db)
	p := newProducer(t, db)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 2, nil)
	send(t, p, "a", 30)
	assignAll(t, db)
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_messages").Error)
	send(t, p, "b", 30)
	assignAll(t, db)

	got, _, err := repo.FetchBatch(bg, "", nil, []message.FetchRequest{{Topic: "a", Limit: 100}, {Topic: "b", Limit: 100}, {Topic: "b", Partition: 1, Limit: 100}})
	require.NoError(t, err)
	assert.Len(t, got, 30)
	for _, m := range got {
		assert.Equal(t, "b", m.Topic)
	}
	n, err := repo.DeleteExpired(bg, "a", 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 30, n)
	assert.EqualValues(t, 30, messagesIn(t, db, "b", 0)+messagesIn(t, db, "b", 1))

	// 两张表一起清空后，已有的消费位置仍然有效
	latest, err := repo.GetLatestSeq(bg, "b", 0)
	require.NoError(t, err)
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_messages").Error)
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_message_batches").Error)
	send(t, p, "b", 30)
	assignAll(t, db)
	got, err = repo.Fetch(bg, "b", 0, latest, 100)
	require.NoError(t, err)
	assert.EqualValues(t, messagesIn(t, db, "b", 0), len(got))
	assert.NotEmpty(t, got)
}

// 清理的低水位线只由在线且订阅了该 Topic 的消费组决定，尚无进度的按未消费计。
func TestCleanup_WatermarkBySubscription(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "Never", 2, nil)
	createTopic(t, db, "left", 1, nil)
	createTopic(t, db, "alone", 1, nil)
	p := newProducer(t, db)
	send(t, p, "Never", 10)
	send(t, p, "left", 5)
	send(t, p, "alone", 5)
	assignAll(t, db)
	backdate(t, db, 8)

	// g 订阅 Never（大小写不同），仅分区 0 有进度；曾消费 left，现已不再订阅
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat) VALUES ('g', 'c', 1, '[\"never\"]', '[]', FALSE, NOW(3))").Error)
	progress := consumerprogressrepo.New(db)
	require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: "Never"}, lo.LastOrEmpty(seqsOf(t, db, "Never", 0))))
	require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: "left"}, -1))

	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	assert.Zero(t, messagesIn(t, db, "Never", 0), "已消费的须清理，包括最后一批")
	assert.EqualValues(t, 5, messagesIn(t, db, "Never", 1), "订阅者尚未消费的不得清理")
	assert.Zero(t, messagesIn(t, db, "left", 0), "已不订阅的消费组不得阻止清理")
	assert.Zero(t, messagesIn(t, db, "alone", 0))
}

// 自增步长不为 1 时，在使用方的事务中首次发送，不得阻塞其他生产者直到该事务结束。
func TestProducer_IncrementInUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	first := openDB(t, dbName(t, db), "auto_increment_increment", "7", "auto_increment_offset", "1")
	defer closeDB(first)
	second := openDB(t, dbName(t, db), "auto_increment_increment", "7", "auto_increment_offset", "2")
	defer closeDB(second)
	other := newProducer(t, second)
	send(t, other, "t", 2)

	tx := first.Begin()
	require.NoError(t, tx.Error)
	defer tx.Rollback()
	send(t, newProducer(t, tx), "t", 5)
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	_, err := other.Send(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
	require.NoError(t, err, "被未结束的事务阻塞")
	require.NoError(t, tx.Commit().Error)
	assignAll(t, db)
	assert.Equal(t, 8, len(seqsOf(t, db, "t", 0))+len(seqsOf(t, db, "t", 1)))
}

// 长事务期间，另一实例的编号执行到一半后回滚，不得使后提交的消息先编号。
func TestSequencer_RolledBackAssignKeepsOrder(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	blockPurge(t, db, 200_000)
	repo := messagerepo.New(db)
	for range 2 { // 使其改用 purge 滞后时的查询方式
		_, err := repo.AssignSeqs(bg, 1000)
		require.NoError(t, err)
	}
	p := newProducer(t, db)
	first, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`"A"`)})
	require.NoError(t, err)
	var batch int64
	require.NoError(t, db.Raw("SELECT MAX(id) FROM mq_message_batches").Scan(&batch).Error)
	other := db.Begin()
	require.NoError(t, other.Error)
	defer other.Rollback()
	require.NoError(t, other.Exec("UPDATE mq_message_sequence SET next_seq = next_seq + 1 WHERE id = 1").Error)
	require.NoError(t, other.Exec("UPDATE mq_message_batches SET last_seq = 1 WHERE id = ?", batch).Error)
	_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`"B"`)})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { _, err := repo.AssignSeqs(bg, 1000); done <- err }()
	time.Sleep(300 * time.Millisecond)
	require.NoError(t, other.Rollback().Error)
	require.NoError(t, <-done)
	assignAll(t, db)
	ms, err := repo.Fetch(bg, "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, ms, 2)
	assert.Equal(t, first.Offset, ms[0].ID)
}

// READ UNCOMMITTED 会读到编号执行到一半的结果，sql_select_limit 会截断结果而不报错，都会漏读消息，须明确报错。
// 连接在使用期间也可能变化：使用方在共用的连接池中执行 SET SESSION，或全局变量修改后新建了连接。
func TestSession_LossyRejected(t *testing.T) {
	t.Parallel()
	for _, setting := range []string{"transaction_isolation = 'READ-UNCOMMITTED'", "sql_select_limit = 1", "sql_select_limit = 1000"} {
		t.Run(setting, func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 2, nil)
			db := openDB(t, dbName(t, base))
			defer closeDB(db)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			repo, server := messagerepo.New(db), serverUUID(t, db)
			requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}
			fetch := func(requests ...message.FetchRequest) (int, error) {
				ms, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
				return len(ms), err
			}
			send(t, newProducer(t, base), "t", 1)
			_, err = repo.AssignSeqs(bg, 10)
			require.NoError(t, err)
			n, err := fetch(requests...)
			require.NoError(t, err)
			require.Equal(t, 1, n)

			require.NoError(t, db.Exec("SET SESSION "+setting).Error)
			send(t, newProducer(t, base), "t", 1)
			_, err = repo.AssignSeqs(bg, 10)
			assert.ErrorContains(t, err, "would lose messages")
			for range 2 { // 有、没有上次拉取的记录
				_, err = fetch(requests...)
				assert.ErrorContains(t, err, "would lose messages")
				repo = messagerepo.New(db)
			}
			_, err = repo.Fetch(bg, "t", 0, 0, 10)
			assert.ErrorContains(t, err, "would lose messages")

			require.NoError(t, db.Exec("SET SESSION transaction_isolation = DEFAULT, sql_select_limit = DEFAULT").Error)
			_, err = repo.AssignSeqs(bg, 10)
			require.NoError(t, err)
			n, err = fetch(requests...)
			require.NoError(t, err)
			require.Equal(t, 2, n)
		})
	}
}

// 核对会话的条件不得误拒正常的连接。
func TestSession_Accepted(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 2, nil)
	send(t, newProducer(t, base), "t", 1)
	assignAll(t, base)
	server := serverUUID(t, base)
	requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}
	for _, params := range [][]string{
		{"interpolateParams", "true"},
		{"charset", "utf8mb4", "collation", "utf8mb4_bin"},
		{"charset", "latin1"},
		{"clientFoundRows", "true"},
		{"sql_select_limit", "18446744073709551615"},
		{"sql_mode", "'ANSI,TRADITIONAL,NO_BACKSLASH_ESCAPES,NO_UNSIGNED_SUBTRACTION'"},
		{"sql_mode", "''", "interpolateParams", "true"},
		{"transaction_isolation", "'SERIALIZABLE'"},
		{"transaction_isolation", "'READ-COMMITTED'"},
	} {
		db := openDB(t, dbName(t, base), params...)
		defer closeDB(db)
		repo := messagerepo.New(db)
		send(t, newProducer(t, base), "t", 1)
		n, err := repo.AssignSeqs(bg, 10)
		require.NoError(t, err, params)
		require.Equal(t, 1, n)
		for range 2 {
			_, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
			require.NoError(t, err, params)
		}
	}
}

// 会话时区处于夏令时回拨后的重复一小时内，seq 仍不得小于当前的 Unix 微秒数。
func TestSequencer_DaylightSaving(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	const repeated = 1793514600 // 2026-11-01 06:30 UTC，美东第二个 01:30
	var zone *string
	require.NoError(t, db.Raw("SELECT CONVERT_TZ('2026-11-01 06:30:00', 'UTC', 'America/New_York')").Scan(&zone).Error)
	if zone == nil {
		t.Skip("MySQL 未导入时区表")
	}
	session := openDB(t, dbName(t, db), "time_zone", "'America/New_York'", "timestamp", "1793514600.5")
	defer closeDB(session)
	send(t, newProducer(t, session), "t", 1)
	_, err := messagerepo.New(session).AssignSeqs(bg, 10)
	require.NoError(t, err)
	seqs := seqsOf(t, db, "t", 0)
	require.Len(t, seqs, 1)
	assert.GreaterOrEqual(t, seqs[0], int64(repeated)*1e6)
}

// 没有读完的分区须准确：漏报会使积压的消费等待间隔；恰好读满时误报，则 PollFetchLimit 很小的消费者从不等待，数据库负载很高
func TestFetch_Unread(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := messagerepo.New(db)
	createTopic(t, db, "t", 3, nil)
	send(t, newProducer(t, db), "t", 9) // 轮询，每个分区 3 条
	assignAll(t, db)
	unread := func(limits ...int) (got int, ret []bool) {
		ms, unread, err := repo.FetchBatch(bg, "", nil, lo.Map(limits, func(n, i int) message.FetchRequest {
			return message.FetchRequest{Topic: "t", Partition: uint(i), Limit: n}
		}))
		require.NoError(t, err)
		require.Len(t, unread, len(limits))
		return len(ms), lo.Times(len(limits), func(i int) bool { return unread[types.PartitionInfo{Topic: "t", Partition: uint(i)}] })
	}
	n, got := unread(2, 3, math.MaxInt)
	assert.Equal(t, 8, n)
	assert.Equal(t, []bool{true, false, false}, got)

	// 因总字节数的上限而没有读完
	createTopic(t, db, "big", 1, nil)
	_, err := newProducer(t, db).SendBatch(bg, lo.Times(3, func(int) dbmq.ProducerMessage {
		return dbmq.ProducerMessage{Topic: "big", Value: []byte(`"` + strings.Repeat("x", 5<<20) + `"`)}
	})...)
	require.NoError(t, err)
	assignAll(t, db)
	ms, more, err := repo.FetchBatch(bg, "", nil, []message.FetchRequest{{Topic: "big", Limit: 100}})
	require.NoError(t, err)
	assert.Less(t, len(ms), 3)
	assert.True(t, more[types.PartitionInfo{Topic: "big"}])

	// 消息已被删除，只剩批次
	require.NoError(t, db.Exec("DELETE FROM mq_messages WHERE topic = 't'").Error)
	n, got = unread(1, 2, 3)
	assert.Zero(t, n)
	assert.Equal(t, []bool{false, false, false}, got)
}

// 拉取失败后会减少单次的数据量。数据库恢复后须很快回到原来的数据量，只有少数分区有积压时也不例外
func TestFetch_RecoversAfterFailures(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := messagerepo.New(db)
	createTopic(t, db, "t", 50, nil)
	_, err := newProducer(t, db).SendBatch(bg, lo.Times(500, func(int) dbmq.ProducerMessage { return dbmq.ProducerMessage{Topic: "t", Key: "k", Value: []byte("1")} })...)
	require.NoError(t, err)
	assignAll(t, db)
	requests := lo.Times(50, func(i int) message.FetchRequest {
		return message.FetchRequest{Topic: "t", Partition: uint(i), Limit: 500}
	})
	fetch := func(ctx context.Context) int {
		got, _, err := repo.FetchBatch(ctx, "", nil, requests)
		require.Equal(t, ctx.Err() != nil, err != nil, err)
		return len(got)
	}
	require.Equal(t, 500, fetch(bg))
	for range 30 {
		ctx, cancel := context.WithTimeout(bg, time.Nanosecond)
		fetch(ctx)
		cancel()
	}
	require.Positive(t, fetch(bg), "至少拉取一条")
	calls := 1
	for ; calls < 40 && fetch(bg) < 500; calls++ {
	}
	assert.Less(t, calls, 25)

	// 网络延迟高时，耗时取决于往返次数，减少条数并不会更快，也须恢复
	const limit, timeout = 5, 1200 * time.Millisecond // 一次拉取约 400 毫秒
	repo = messagerepo.New(openSlow(t, db, 50*time.Millisecond, 100<<20))
	partition := uint(slices.IndexFunc(requests, func(r message.FetchRequest) bool { return len(seqsOf(t, db, "t", r.Partition)) > 0 }))
	fetchOne := func(timeout time.Duration) int {
		ctx, cancel := context.WithTimeout(bg, timeout)
		defer cancel()
		got, _ := repo.Fetch(ctx, "t", partition, 0, limit)
		return len(got)
	}
	require.Equal(t, limit, fetchOne(time.Minute))
	for range 30 {
		require.Zero(t, fetchOne(time.Nanosecond))
	}
	for calls = 1; calls < 50 && fetchOne(timeout) < limit; calls++ {
	}
	assert.Less(t, calls, 50)
}
