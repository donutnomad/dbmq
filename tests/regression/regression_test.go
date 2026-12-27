//go:build integration

package regression

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

var bg = context.Background()

// 自增 ID 在 INSERT 时分配、COMMIT 时才可见。小 ID 晚提交时，消费者已越过它，消息永久丢失。
func TestLoss_LowerIDCommittedLater(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)

	tx := db.Begin()
	require.NoError(t, tx.Error)
	late := send(t, newProducer(t, tx), "t", 1)[0]

	// 在独立 goroutine 中发送：若修复方案是按分区串行化写入，该 Send 会等待 tx 提交后才返回。
	p := newProducer(t, db)
	type sendResult struct {
		id  int64
		err error
	}
	sent := make(chan sendResult, 1)
	go func() {
		r, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`{}`)})
		if err != nil {
			sent <- sendResult{err: err}
			return
		}
		sent <- sendResult{id: r.Offset}
	}()

	got := map[int64]bool{}
	drain := func(d time.Duration) {
		for end := time.Now().Add(d); time.Now().Before(end); {
			for _, m := range poll(t, c) {
				got[m.ID] = true
				require.NoError(t, c.CommitMessage(bg, m))
			}
		}
	}
	drain(time.Second)
	require.NoError(t, tx.Commit().Error)
	other := <-sent
	require.NoError(t, other.err)
	drain(3 * time.Second)

	assert.True(t, got[other.id])
	assert.True(t, got[late], "消息 %d 已提交入库但从未投递", late)
}

// 同一问题的自然复现：不使用外部事务，仅多个 goroutine 并发 Send。属概率性用例，通过不代表已修复。
func TestLoss_ConcurrentProducersStress(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)

	var mu sync.Mutex
	got, sent := map[int64]bool{}, map[int64]bool{}
	ctx, cancel := context.WithCancel(bg)
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = c.PollLoop(ctx, 2*time.Millisecond, func(ms []dbmq.ConsumerMessage) {
			mu.Lock()
			for _, m := range ms {
				got[m.ID] = true
			}
			mu.Unlock()
			c.Acknowledge(ms...)
			_ = c.CommitSync(bg)
		})
	}()
	defer func() { cancel(); <-loopDone }()

	p := newProducer(t, db)
	body := []byte(`{"p":"` + strings.Repeat("x", 2048) + `"}`)
	var wg sync.WaitGroup
	for range 7 {
		wg.Go(func() {
			for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
				r, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: body})
				if err != nil {
					continue
				}
				mu.Lock()
				sent[r.Offset] = true
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	require.Eventually(t, func() bool {
		var remaining int64
		err := db.Table("mq_message_batches").Where("last_seq IS NULL OR last_seq > ?", committed(t, db, "g", "t", 0)).Count(&remaining).Error
		return err == nil && remaining == 0
	}, readyTimeout, 100*time.Millisecond)
	time.Sleep(time.Second)

	mu.Lock()
	defer mu.Unlock()
	lost := 0
	for id := range sent {
		if !got[id] {
			lost++
		}
	}
	assert.Zero(t, lost, "发送成功 %d 条，丢失 %d 条", len(sent), lost)
}

// 组内成员订阅不同 Topic 时，只能收到自己订阅的 Topic。
func TestAssignment_RespectsSubscription(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "orders", 2, nil)
	createTopic(t, db, "payments", 2, nil)
	startCoordinator(t, db)
	a := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "a"}, "orders")
	b := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "b"}, "payments")
	waitReady(t, a, b)
	time.Sleep(3 * time.Second) // 等待分配稳定

	assert.Equal(t, []string{"orders/0", "orders/1"}, assignment(t, db, "g", "a"))
	assert.Equal(t, []string{"payments/0", "payments/1"}, assignment(t, db, "g", "b"))
}

// 前缀规则命中同组多个消费者时，分区仍须独占，且未被规则覆盖的分区仍须有人消费。
func TestAssignment_ManualPrefixIsExclusiveAndComplete(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	now := time.Now()
	require.NoError(t, db.Create(&manualassignmentrepo.AssignmentPO{
		GroupID: "g", ConsumerIDPattern: "host1:*", Topic: "t", Partition: 0, CreatedAt: now, UpdatedAt: now,
	}).Error)
	startCoordinator(t, db)
	a := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "host1:a"}, "t")
	b := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "host1:b"}, "t")
	waitReady(t, a, b)
	time.Sleep(3 * time.Second)

	all := append(assignment(t, db, "g", "host1:a"), assignment(t, db, "g", "host1:b")...)
	assert.ElementsMatch(t, []string{"t/0", "t/1", "t/2"}, all, "每个分区应恰好分配给一个消费者")
}

// 自动提交模式下，已 Acknowledge 的消息不应在下次自动提交前被反复投递。
func TestAutoCommit_AcknowledgedNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", EnableAutoCommit: true, AutoCommitInterval: 5 * time.Second}, "t")
	waitReady(t, c)
	ids := send(t, newProducer(t, db), "t", 1)

	deliveries := map[int64]int{}
	ctx, cancel := context.WithTimeout(bg, 8*time.Second)
	defer cancel()
	_ = c.PollLoop(ctx, pollWait, func(ms []dbmq.ConsumerMessage) {
		for _, m := range ms {
			deliveries[m.ID]++
		}
		c.Acknowledge(ms...)
	})
	assert.Equal(t, map[int64]int{ids[0]: 1}, deliveries)
}

// 以相同的 ClientID 重启并减少订阅后，在协调器重新分配之前也不得收到不再订阅的 Topic 的消息：
// 处理函数忽略并确认它们的话，订阅该 Topic 的其他成员就再也收不到。
func TestConsumer_RestartWithFewerTopics(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 1, nil)
	coord := newCoordinator(db)
	coord.Start()
	cfg := dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "pod-0"}
	old := startConsumer(t, cfg, "a", "b")
	waitReady(t, old)
	require.Len(t, assignment(t, db, "g", old.ID()), 2)
	old.Close()
	coord.Stop() // 停在重新分配之前

	c := startConsumer(t, cfg, "A") // Topic 不区分大小写
	waitReady(t, c)
	p := newProducer(t, db)
	want := send(t, p, "a", 1)
	send(t, p, "b", 1)
	assignAll(t, db)
	for range 3 {
		var got []int64
		for _, m := range poll(t, c) {
			got = append(got, m.ID)
		}
		assert.Equal(t, want, got)
	}
}

// 自动提交模式下，平滑重平衡应先提交被撤销分区已确认的偏移量。
func TestAutoCommit_CommitsRevokedPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	startCoordinator(t, db)
	cfg := dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "a", EnableAutoCommit: true, AutoCommitInterval: time.Minute}
	a := startConsumer(t, cfg, "t")
	waitReady(t, a)
	send(t, newProducer(t, db), "t", 10)
	ms := pollBatch(t, a, 10)
	a.Acknowledge(ms...)

	cfg.ClientID = "b"
	b := startConsumer(t, cfg, "t")
	waitReady(t, b)
	require.Eventually(t, func() bool { return len(assignment(t, db, "g", "a")) == 1 }, readyTimeout, 100*time.Millisecond)

	// 只断言 a 已提交，不断言 b 收不到：b 可能先于 a 感知重平衡并读取旧进度，属于至少一次语义的正常窗口。
	want := map[uint]int64{}
	for _, m := range ms {
		want[m.Partition] = max(want[m.Partition], m.Seq)
	}
	for partition, seq := range want {
		require.Eventually(t, func() bool { return committed(t, db, "g", "t", partition) == seq }, 5*time.Second, 100*time.Millisecond,
			"分区 %d 已确认的进度未提交", partition)
	}
}

// 分区被撤销后，旧 owner 的迟到提交不得回退新 owner 的进度。
func TestCommit_StaleOwnerMustNotRewind(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	startCoordinator(t, db)
	a := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "a"}, "t")
	waitReady(t, a)
	p := newProducer(t, db)
	send(t, p, "t", 10)
	inFlight := pollBatch(t, a, 10)
	require.Len(t, partitionsOf(inFlight), 2)

	b := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "b"}, "t")
	waitReady(t, b)
	stillOwned := waitOwned(t, a, 1)
	send(t, p, "t", 20)
	ms := poll(t, b)
	require.NotEmpty(t, ms)
	b.Acknowledge(ms...)
	require.NoError(t, b.CommitSync(bg))
	revoked := ms[0].Partition
	before := committed(t, db, "g", "t", revoked)

	for _, m := range inFlight {
		if !stillOwned[m.Partition] {
			_ = a.CommitMessage(bg, m) // 返回错误或忽略均可，但不得改写进度
			break
		}
	}
	assert.Equal(t, before, committed(t, db, "g", "t", revoked))
}

// 同一消费者乱序提交（并发处理场景）不应使进度回退。
func TestCommit_OutOfOrderMustNotRewind(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 10)
	ms := pollBatch(t, c, 10)
	require.NoError(t, c.CommitMessage(bg, ms[9]))
	require.NoError(t, c.CommitMessage(bg, ms[2]))
	assert.Equal(t, ms[9].Seq, committed(t, db, "g", "t", 0))
}

// RetentionHours 必须与等值的 RetentionMs 效果一致。
func TestRetention_HoursIsHonored(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	hours, millis := 720, int64(720*time.Hour/time.Millisecond)
	createTopic(t, db, "hours", 1, &dbmq.TopicConfig{RetentionHours: &hours})
	createTopic(t, db, "millis", 1, &dbmq.TopicConfig{RetentionMs: &millis})
	p := newProducer(t, db)
	send(t, p, "hours", 5)
	send(t, p, "millis", 5)
	backdate(t, db, 8)
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))

	for _, topic := range []string{"millis", "hours"} {
		var n int64
		require.NoError(t, db.Model(&messagerepo.MessagePO{}).Where("topic = ?", topic).Count(&n).Error)
		assert.EqualValues(t, 5, n, "topic %s 保留 30 天，8 天前的消息不应被删除", topic)
	}
}

// ConsumeFromLatest 应从下一条新消息开始，不投递历史消息。
func TestLatest_SkipsHistory(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	send(t, p, "t", 5)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", ConsumeStrategy: dbmq.ConsumeFromLatest}, "t")
	waitReady(t, c)
	assert.Empty(t, poll(t, c), "投递了历史消息")

	fresh := send(t, p, "t", 1)[0]
	ms := pollBatch(t, c, 1)
	require.Len(t, ms, 1)
	assert.Equal(t, fresh, ms[0].ID)
}

// 消息体必须无损往返；大整数/高精度小数不得被静默改写。
func TestBody_NumbersRoundTrip(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p := newProducer(t, db)
	for _, number := range []string{"123456789012345678901234567890", "0.12345678901234567890"} {
		r, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`{"v":` + number + `}`)})
		require.NoError(t, err)
		msg, err := query.NewMessageQuery(db).GetByID(bg, r.Offset)
		require.NoError(t, err)
		assert.Contains(t, string(msg.Body), number)
	}
}

// 消息体应原样投递：保留空白、键顺序、重复键与转义，空消息体投递为空。
// 非 JSON 仍须拒绝，否则无法回滚到旧版（JSON 列）。
func TestBody_DeliveredVerbatim(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)

	_, err := p.SendBatch(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`{}`)}, dbmq.ProducerMessage{Topic: "t", Value: []byte("plain text")})
	require.ErrorContains(t, err, "index 1")

	want := []string{`{"b": 1,"a":1.10, "a":2}`, ` {"s":"\u4e2d文😀<"} `, `18446744073709551616`, `null`, ``}
	for _, body := range want {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(body)})
		require.NoError(t, err)
	}
	var got []string
	require.Eventually(t, func() bool {
		ms := poll(t, c)
		for _, m := range ms {
			got = append(got, string(m.Value))
			require.NoError(t, c.CommitMessage(bg, m))
		}
		return len(got) >= len(want)
	}, readyTimeout, 10*time.Millisecond)
	assert.Equal(t, want, got)

	// 按内容搜索：匹配原文，区分大小写
	for keyword, n := range map[string]int64{"文😀": 1, "1.10": 1, `"b"`: 1, `"B"`: 0} {
		r, err := query.NewMessageQuery(db).Search(bg, query.MessageSearchRequest{Topic: "t", Search: keyword})
		require.NoError(t, err)
		assert.Equal(t, n, r.Total, "搜索 %s", keyword)
	}
}

// 空消息体应可发送（MessagePO.Fix 的意图）。
func TestBody_EmptyCanBeSent(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	_, err := newProducer(t, db).Send(bg, dbmq.ProducerMessage{Topic: "t"})
	assert.NoError(t, err)
}

// Send 不得修改调用方的 Headers；否则多个 goroutine 共享该 map 时进程会以
// "fatal error: concurrent map writes" 崩溃（不可 recover）。
// 此处断言“未被修改”，避免直接触发崩溃而中断整个测试进程。
func TestHeaders_CallerMapNotMutated(t *testing.T) {
	db := newDB(t) // 修改全局 TracerProvider，不与其他用例并行
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	defer otel.SetTracerProvider(prev)

	createTopic(t, db, "t", 1, nil)
	headers := map[string]string{"app": "demo"}
	want := maps.Clone(headers)
	r, err := newProducer(t, db).Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`{}`), Headers: headers})
	require.NoError(t, err)
	assert.Equal(t, want, headers)

	msg, err := query.NewMessageQuery(db).GetByID(bg, r.Offset)
	require.NoError(t, err)
	assert.Equal(t, "demo", msg.Headers["app"])
	assert.NotEmpty(t, msg.Headers["traceparent"], "追踪上下文仍应随消息发送")
}

// 多实例同时启动时 CreateTopicIfNotExist 应全部成功。
func TestCreateTopicIfNotExist_Concurrent(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for round := range 5 {
		errs := make(chan error, 6)
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				errs <- dbmq.NewAdminClient(db).CreateTopicIfNotExist(bg,
					dbmq.NewTopicRequest{Name: fmt.Sprintf("t%d", round), NumPartitions: 1})
			})
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			assert.NoError(t, err)
		}
	}
}

// 生产者 Topic 大小写与建表不一致时：应报错，或能被正常确认；不得无限重复投递。
func TestTopicCaseMismatch_NoEndlessRedelivery(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "orders", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, "orders")
	waitReady(t, c)
	if _, err := newProducer(t, db).Send(bg, dbmq.ProducerMessage{Topic: "Orders", Value: []byte(`{}`)}); err != nil {
		return
	}
	deliveries := 0
	for range 5 {
		for _, m := range poll(t, c) {
			deliveries++
			require.NoError(t, c.CommitMessage(bg, m))
		}
	}
	assert.LessOrEqual(t, deliveries, 1)
}

// 按 Topic 查询消费组时，各组 lag 不得互相覆盖。
func TestQuery_LagIsPerGroup(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 10)
	assignAll(t, db)
	seqs := seqsOf(t, db, "t", 0)
	progress, groups := consumerprogressrepo.New(db), consumergrouprepo.New(db)
	for group, offset := range map[string]int64{"caught-up": seqs[9], "lagging": seqs[1]} {
		_, err := groups.IncrementGenerationID(bg, group)
		require.NoError(t, err)
		require.NoError(t, progress.CommitWithSubscriptionRegistration(bg, group, 1, types.PartitionInfo{Topic: "t"}, offset, 1))
	}
	q := query.NewConsumerQuery(db)
	metrics, err := q.GetConsumerGroupsByTopic(bg, "t")
	require.NoError(t, err)
	got := map[string]int64{}
	for _, m := range metrics {
		got[m.GroupID] = m.Lag
	}
	want := map[string]int64{"caught-up": 0, "lagging": 8}
	assert.Equal(t, want, got)

	// 其他返回 lag 的查询应一致
	all, err := q.GetAllConsumerGroupsMetrics(bg)
	require.NoError(t, err)
	summary, err := q.GetAllConsumerGroupsSummary(bg)
	require.NoError(t, err)
	require.Len(t, all, 2)
	require.Len(t, summary, 2)
	for _, m := range append(all, summary...) {
		assert.Equal(t, want[m.GroupID], m.Lag, m.GroupID)
	}
	for group, lag := range want {
		m, err := q.GetConsumerGroupMetrics(bg, group)
		require.NoError(t, err)
		assert.Equal(t, lag, m.Lag, group)
	}
	m, err := q.GetConsumerGroupMetrics(bg, "LAGGING") // group_id 在数据库中不区分大小写
	require.NoError(t, err)
	assert.Equal(t, want["lagging"], m.Lag)
}

// 消费组在线时，Topic 以更少的分区重建，原来的进度仍会保留。各查询都不得列出已不存在的分区
func TestQuery_RemovedPartitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	progress, groups := consumerprogressrepo.New(db), consumergrouprepo.New(db)
	_, err := groups.IncrementGenerationID(bg, "g")
	require.NoError(t, err)
	for i := range uint(4) {
		require.NoError(t, progress.CommitWithSubscriptionRegistration(bg, "g", 1, types.PartitionInfo{Topic: "t", Partition: i}, 1, 1))
	}
	q := query.NewConsumerQuery(db)
	byTopic, err := q.GetConsumerGroupsByTopic(bg, "t")
	require.NoError(t, err)
	require.Len(t, byTopic, 1)
	byGroup, err := q.GetConsumerGroupMetrics(bg, "g")
	require.NoError(t, err)
	for _, m := range []query.ConsumerGroupMetrics{byTopic[0], *byGroup} {
		require.Equal(t, []int{0, 1}, lo.Map(m.PartitionLags, func(l query.PartitionLagMetrics, _ int) int { return l.Partition }))
	}
}

// 数据库区分大小写、且有旧版创建的只差大小写的 Topic 时，各自按自己的分区数显示进度。
func TestQuery_CaseSensitiveTopics(t *testing.T) {
	t.Parallel()
	db := newEmptyDB(t)
	require.NoError(t, db.Exec("ALTER DATABASE COLLATE utf8mb4_bin").Error)
	require.NoError(t, dbmq.NewAdminClient(db).InitDB())
	require.NoError(t, db.Exec("INSERT INTO mq_topics (topic_name, partition_count, configs) VALUES ('Orders', 4, '{}'), ('orders', 1, '{}')").Error)
	_, err := consumergrouprepo.New(db).IncrementGenerationID(bg, "g")
	require.NoError(t, err)
	want := []int64{100, 101, 102, 103}
	for i, seq := range want {
		require.NoError(t, consumerprogressrepo.New(db).CommitWithSubscriptionRegistration(bg, "g", 1, types.PartitionInfo{Topic: "Orders", Partition: uint(i)}, seq, 1))
	}
	q := query.NewConsumerQuery(db)
	byTopic, err := q.GetConsumerGroupsByTopic(bg, "Orders")
	require.NoError(t, err)
	require.Len(t, byTopic, 1)
	byGroup, err := q.GetConsumerGroupMetrics(bg, "g")
	require.NoError(t, err)
	for _, m := range []query.ConsumerGroupMetrics{byTopic[0], *byGroup} {
		require.Equal(t, want, lo.Map(m.PartitionLags, func(l query.PartitionLagMetrics, _ int) int64 { return l.CurrentOffset }))
	}
}

// 启用 Redis 通知时，消费者每次空闲等待都应能被新消息唤醒，而非仅 TTL(60s) 内的第一条。
func TestNotification_WakesIdleConsumerEveryTime(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	db := newDB(t)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	topic := fmt.Sprintf("regression-%d", time.Now().UnixNano()) // 避免与 Redis 中已有键冲突
	createTopic(t, db, topic, 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g", ClientID: "c"}, topic)
	waitReady(t, c)
	time.Sleep(time.Second) // 等待订阅生效
	p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: true})
	require.NoError(t, err)

	for i := range 2 {
		type result struct {
			ms  []dbmq.ConsumerMessage
			err error
			at  time.Time
		}
		done := make(chan result, 1)
		go func() {
			ms, err := c.Poll(bg, 6*time.Second)
			done <- result{ms, err, time.Now()}
		}()
		time.Sleep(300 * time.Millisecond)
		sentAt := time.Now()
		send(t, p, topic, 1)
		r := <-done
		require.NoError(t, r.err)
		require.Len(t, r.ms, 1)
		require.NoError(t, c.CommitMessage(bg, r.ms[0]))
		assert.Less(t, r.at.Sub(sentAt), 2*time.Second, "第 %d 条消息未被实时唤醒", i+1)
	}
}

// 启用通知时：Poll 空闲等待前到达的消息不得漏掉；已投递但未提交的消息不得使 Poll 空转。
func TestNotification_NoMissedWakeupNoSpin(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	db := newDB(t)
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	topic := fmt.Sprintf("regression-spin-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g", ClientID: "c"}, topic)
	waitReady(t, c)
	time.Sleep(time.Second) // 等待订阅生效

	// 不带通知的生产者：等价于通知全部被合并，只能靠等待前的检查发现
	silent := newProducer(t, db)
	for range 3 {
		sent := send(t, silent, topic, 1)[0]
		start := time.Now()
		ms, err := c.Poll(bg, 6*time.Second)
		require.NoError(t, err)
		require.Len(t, ms, 1)
		assert.Equal(t, sent, ms[0].ID)
		assert.Less(t, time.Since(start), 2*time.Second, "等待前已存在的消息未被及时投递")
		require.NoError(t, c.CommitMessage(bg, ms[0]))
	}

	send(t, silent, topic, 1)
	ms, err := c.Poll(bg, 6*time.Second)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	start := time.Now()
	ms, err = c.Poll(bg, 1500*time.Millisecond) // 未提交
	require.NoError(t, err)
	assert.Len(t, ms, 1, "未提交的消息应再次投递")
	assert.GreaterOrEqual(t, time.Since(start), 1400*time.Millisecond, "未提交的消息使 Poll 空转")
}

// 未启用通知时，有积压应连续拉取，而不是每批都等满 timeout。
func TestPoll_DrainsBacklogWithoutNotification(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", PollFetchLimit: 10}, "t")
	waitReady(t, c)
	want := send(t, newProducer(t, db), "t", 50)

	const timeout = 2 * time.Second
	var got []int64
	var start, end time.Time
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	_ = c.PollLoop(ctx, timeout, func(ms []dbmq.ConsumerMessage) {
		if start.IsZero() {
			start = time.Now()
		}
		for _, m := range ms {
			got = append(got, m.ID)
		}
		c.Acknowledge(ms...)
		if err := c.CommitSync(bg); err != nil {
			t.Errorf("CommitSync: %v", err)
		}
		if end = time.Now(); len(got) >= len(want) {
			cancel()
		}
	})
	assert.Equal(t, want, got)
	t.Logf("首批到第 5 批耗时 %s", end.Sub(start))
	assert.Less(t, end.Sub(start), timeout, "有积压时仍在等待 timeout")

	// 等待前刚提交、可能尚未编号的消息同样应立即拉取
	fresh := send(t, newProducer(t, db), "t", 1)[0]
	begin := time.Now()
	ms, err := c.Poll(bg, 6*time.Second)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	assert.Equal(t, fresh, ms[0].ID)
	assert.Less(t, time.Since(begin), 2*time.Second)
}

// 等待前的检查不得使 Poll 空转：已投递未提交的消息、因此占满单次拉取上限的积压，以及没有 Coordinator 时一直未编号的消息。
func TestPoll_NoSpinWithoutNotification(t *testing.T) {
	t.Parallel()
	const timeout, minWait = 1000 * time.Millisecond, 900 * time.Millisecond

	for name, tc := range map[string]struct{ sequenced, unsequenced, want int }{
		"未提交":          {sequenced: 3, want: 3},
		"未提交的消息占满拉取上限": {sequenced: 30, want: 10},
		"未编号":          {unsequenced: 5, want: 0},
		"未提交且其后的消息未编号": {sequenced: 3, unsequenced: 5, want: 3},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			coord := newCoordinator(db)
			coord.Start()
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", PollFetchLimit: 10}, "t")
			waitReady(t, c)
			coord.Stop()

			p := newProducer(t, db)
			send(t, p, "t", tc.sequenced)
			assignAll(t, db)
			ms, err := c.Poll(bg, 0)
			require.NoError(t, err)
			require.Len(t, ms, tc.want)
			send(t, p, "t", tc.unsequenced)

			for i := range 3 {
				start := time.Now()
				ms, err := c.Poll(bg, timeout)
				elapsed := time.Since(start)
				require.NoError(t, err)
				assert.Len(t, ms, tc.want, "未提交的消息应再次投递")
				assert.GreaterOrEqual(t, elapsed, minWait, "第 %d 次 Poll 空转", i+1)
			}

			// 恢复提交与编号后，应立即拉取后续消息
			c.Acknowledge(ms...)
			require.NoError(t, c.CommitSync(bg))
			assignAll(t, db)
			if rest := tc.sequenced + tc.unsequenced - tc.want; rest > 0 {
				start := time.Now()
				ms, err := c.Poll(bg, 6*time.Second)
				require.NoError(t, err)
				assert.Len(t, ms, min(rest, 10))
				assert.Less(t, time.Since(start), 4*time.Second)
			}
		})
	}
}

// 重新投递的一批受单次 8MB 上限所限，比原来的少。Poll 等待期间提交了它们，其余的早已等满 timeout，应立即重新投递
func TestPoll_OverdueTail(t *testing.T) {
	t.Parallel()
	const timeout = 4 * time.Second
	db := newDB(t)
	createTopic(t, db, "t0", 1, nil)
	createTopic(t, db, "t1", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t0", "t1")
	waitReady(t, c)
	p := newProducer(t, db)
	body := []byte(`"` + strings.Repeat("x", 1<<20) + `"`)
	for _, topic := range []string{"t0", "t1"} { // 先后各投递一次，都没有提交
		for range 7 {
			_, err := p.Send(bg, dbmq.ProducerMessage{Topic: topic, Value: body})
			require.NoError(t, err)
		}
		waitNumbered(t, db)
		ms, err := c.Poll(bg, timeout)
		require.NoError(t, err)
		require.Len(t, ms, 7)
	}
	ctx, cancel := context.WithTimeout(bg, timeout+500*time.Millisecond)
	defer cancel()
	_, err := c.Poll(ctx, time.Minute)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ms, err := c.Poll(bg, timeout)
	require.NoError(t, err)
	require.Less(t, len(ms), 14)

	committed := make(chan time.Time, 1)
	go func() {
		time.Sleep(500 * time.Millisecond) // 处理
		if err := c.CommitMessages(bg, ms...); err != nil {
			t.Error(err)
		}
		committed <- time.Now()
	}()
	rest, err := c.Poll(bg, timeout)
	require.NoError(t, err)
	require.Len(t, rest, 14-len(ms))
	require.Less(t, time.Since(<-committed), time.Second)
}
