//go:build integration

package regression

import (
	"math"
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
	relayAll(t, db)
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	for topic := range configs {
		assert.EqualValues(t, 3, messagesIn(t, db, topic, 0), topic)
	}

	err := dbmq.NewAdminClient(db).CreateTopic(bg, dbmq.NewTopicRequest{Name: "c", NumPartitions: 1, Config: &dbmq.TopicConfig{CleanupPolicy: "compact"}})
	assert.ErrorContains(t, err, "compact", "未实现的清理策略须报错，而不是按时间删除")
}

// 只清空了消息表时，残留的批次不得妨碍之后的消费与清理。
func TestTruncate_MessagesOnly(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := messagerepo.New(db)
	p := newProducer(t, db)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 2, nil)
	send(t, p, "a", 30)
	relayAll(t, db)
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_messages").Error)
	send(t, p, "b", 30)
	relayAll(t, db)

	got, _, err := repo.FetchBatch(bg, "", []message.FetchRequest{{Topic: "a", Limit: 100}, {Topic: "b", Limit: 100}, {Topic: "b", Partition: 1, Limit: 100}})
	require.NoError(t, err)
	assert.Len(t, got, 30)
	for _, m := range got {
		assert.Equal(t, "b", m.Topic)
	}
	n, _, err := repo.DeleteExpired(bg, "", "a", 0, 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 30, n)
	assert.EqualValues(t, 30, messagesIn(t, db, "b", 0)+messagesIn(t, db, "b", 1))

	// 两张表一起清空后，已有的消费位置仍然有效
	latest := lo.LastOrEmpty(seqsOf(t, db, "b", 0))
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_messages").Error)
	require.NoError(t, db.Exec("TRUNCATE TABLE mq_message_batches").Error)
	send(t, p, "b", 30)
	relayAll(t, db)
	got, err = fetchFrom(bg, repo, "b", 0, latest, 100)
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
	relayAll(t, db)
	backdate(t, db, 8)

	// g 订阅 Never（大小写不同），仅分区 0 有进度；曾消费 left，现已不再订阅
	require.NoError(t, db.Exec("INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat) VALUES ('g', 'c', 1, '[\"never\"]', '[]', FALSE, NOW(3))").Error)
	progress := consumerprogressrepo.New(db)
	require.NoError(t, commitAt(bg, progress, "g", 1, types.PartitionInfo{Topic: "Never"}, lo.LastOrEmpty(seqsOf(t, db, "Never", 0))))
	require.NoError(t, commitAt(bg, progress, "g", 1, types.PartitionInfo{Topic: "left"}, -1))

	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	assert.Zero(t, messagesIn(t, db, "Never", 0), "已消费的须清理，包括最后一批")
	assert.EqualValues(t, 5, messagesIn(t, db, "Never", 1), "订阅者尚未消费的不得清理")
	assert.Zero(t, messagesIn(t, db, "left", 0), "已不订阅的消费组不得阻止清理")
	assert.Zero(t, messagesIn(t, db, "alone", 0))
}

// 没有读完的分区须准确：漏报会使积压的消费等待间隔；恰好读满时误报，则 PollFetchLimit 很小的消费者从不等待，数据库负载很高
func TestFetch_Unread(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := messagerepo.New(db)
	createTopic(t, db, "t", 3, nil)
	createTopic(t, db, "big", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 9) // 轮询，每个分区 3 条
	_, err := p.SendBatch(bg, lo.Times(3, func(int) dbmq.ProducerMessage {
		return dbmq.ProducerMessage{Topic: "big", Value: []byte(`"` + strings.Repeat("x", 400<<10) + `"`)}
	})...)
	require.NoError(t, err)
	relayAll(t, db)
	check := func(want int, unread bool, topic string, limits ...int) {
		t.Helper()
		ms, got, err := repo.FetchBatch(bg, "", lo.Map(limits, func(n, i int) message.FetchRequest {
			return message.FetchRequest{Topic: topic, Partition: uint(i), Limit: n}
		}))
		require.NoError(t, err)
		assert.Len(t, ms, want)
		assert.Equal(t, unread, got)
	}
	check(8, true, "t", 2, 3, math.MaxInt)
	check(9, false, "t", 3, 3, math.MaxInt)
	check(3, false, "big", 3)
	check(2, true, "big", 2)
	send(t, p, "big", 1)
	_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "big", Value: []byte(`"` + strings.Repeat("x", 5<<20) + `"`)})
	require.NoError(t, err)
	relayAll(t, db)
	check(3, true, "big", 100) // 因总字节数的上限而没有读完

	require.NoError(t, db.Exec("DELETE FROM mq_messages WHERE topic = 't'").Error)
	check(0, false, "t", 1, 2, 3) // 消息已被删除，只剩批次
}

// 一轮清理可能持续很久，期间上线的消费组尚未消费的消息，到期后不得被这一轮清理。
func TestCleanup_GroupJoinsMidway(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 1, &dbmq.TopicConfig{RetentionMs: lo.ToPtr[int64](1000)})
	createTopic(t, db, "b", 1, &dbmq.TopicConfig{RetentionMs: lo.ToPtr[int64](1000)})
	p := newProducer(t, db)
	send(t, p, "a", 1)
	relayAll(t, db)
	backdate(t, db, 1)

	tx := db.Begin() // 使清理停在 a
	defer tx.Rollback()
	var id int64
	require.NoError(t, db.Raw("SELECT id FROM mq_messages").Scan(&id).Error)
	require.NoError(t, tx.Exec("SELECT id FROM mq_messages WHERE id = ? FOR UPDATE", id).Error) // 只锁一行，不影响发送
	cleaned := make(chan error, 1)
	go func() { cleaned <- newCoordinator(db).CleanupExpiredMessages(bg) }()
	time.Sleep(time.Second)

	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "b")
	waitReady(t, c)
	send(t, p, "b", 1)
	time.Sleep(1500 * time.Millisecond) // 等它到期
	require.Empty(t, cleaned)
	require.NoError(t, tx.Rollback().Error)
	require.NoError(t, <-cleaned)
	assert.Zero(t, messagesIn(t, db, "a", 0))
	assert.EqualValues(t, 1, messagesIn(t, db, "b", 0))
	assert.Len(t, pollBatch(t, c, 1), 1)
}

// 数据库按不区分大小写匹配 Topic。批次中的名称与请求的不同时不能漏掉：Topic 删除后可以用不同的大小写重建，消费者仍以旧名称订阅。
func TestFetch_TopicRenamed(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	server := serverUUID(t, db)
	createTopic(t, db, "orders", 2, nil)
	createTopic(t, db, "x", 1, nil)
	repo, p := messagerepo.New(db), newProducer(t, db)
	fetch := func(name string) []*message.Message {
		t.Helper()
		ms, _, err := repo.FetchBatch(bg, server, []message.FetchRequest{{Topic: name, Limit: 10}, {Topic: name, Partition: 1, Limit: 10}, {Topic: "x", Limit: 10}})
		require.NoError(t, err)
		return ms
	}
	require.Empty(t, fetch("orders"))
	names, written := []string{"Orders", "ORDERS", "orders"}, 0
	for _, name := range names {
		require.NoError(t, db.Exec("UPDATE mq_topics SET topic_name = ? WHERE topic_name = ?", name, name).Error)
		send(t, p, "oRDERS", 2)
		written += 2
		relayAll(t, db)
		for _, requested := range names {
			ms := fetch(requested)
			require.Len(t, ms, written, "请求 %s，写入 %s", requested, name)
			require.Equal(t, requested, ms[0].Topic)
		}
	}
}
