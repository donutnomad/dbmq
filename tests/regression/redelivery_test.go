//go:build integration

package regression

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// redisVariants 分别在不启用、启用 Redis 通知时运行 fn
func redisVariants(t *testing.T, fn func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient)) {
	for _, notify := range []bool{false, true} {
		t.Run(fmt.Sprintf("通知=%v", notify), func(t *testing.T) {
			t.Parallel()
			var rdb redis.UniversalClient
			if notify {
				addr := os.Getenv(envRedisAddr)
				if addr == "" {
					t.Skipf("%s 未设置", envRedisAddr)
				}
				rdb = redis.NewClient(&redis.Options{Addr: addr})
				t.Cleanup(func() { _ = rdb.Close() })
			}
			fn(t, newDB(t), fmt.Sprintf("redelivery-%d", time.Now().UnixNano()), rdb)
		})
	}
}

// produceEvery 持续发送消息直到 ctx 结束，返回已发送的 ID
func produceEvery(ctx context.Context, t *testing.T, p *dbmq.Producer, interval time.Duration, msg func(i int) dbmq.ProducerMessage) func() []int64 {
	var ids []int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil; i++ {
			r, err := p.Send(bg, msg(i))
			if err != nil {
				t.Errorf("Send: %v", err)
				return
			}
			ids = append(ids, r.Offset)
			time.Sleep(interval)
		}
	}()
	return func() []int64 { <-done; return ids }
}

// 新消息持续到达、使用方定时提交时，未提交的消息不得随每条新消息反复重投。
func TestPoll_UncommittedNotAmplified(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		createTopic(t, db, topic, 4, nil)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: "g"}, topic)
		waitReady(t, c)
		p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(bg, 8*time.Second)
		defer cancel()
		sent := produceEvery(ctx, t, p, 10*time.Millisecond, func(int) dbmq.ProducerMessage {
			return dbmq.ProducerMessage{Topic: topic, Value: []byte(`1`)}
		})
		delivered, unique := 0, map[int64]bool{}
		last := time.Now()
		for ctx.Err() == nil {
			ms, _ := c.Poll(ctx, time.Second)
			delivered += len(ms)
			for _, m := range ms {
				unique[m.ID] = true
			}
			c.Acknowledge(ms...)
			if time.Since(last) > time.Second {
				_ = c.CommitSync(bg)
				last = time.Now()
			}
		}
		sent()
		avg := float64(delivered) / float64(len(unique))
		t.Logf("投递 %d 次，不同消息 %d 条，平均 %.1f 次", delivered, len(unique), avg)
		assert.Less(t, avg, 2.5)
	})
}

// 处理失败的消息不提交并继续 Poll 时必须再次投递；此后提交更新的消息不得使其被越过。
func TestPoll_FailedMessagesNeverSkipped(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		createTopic(t, db, topic, 4, nil)
		startCoordinator(t, db)
		var mu sync.Mutex
		processed := map[int64]bool{}
		attempts, failures := 0, 0
		ctx, cancel := context.WithCancel(bg)
		defer cancel()
		for i := range 2 {
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: "g", ClientID: fmt.Sprint("c", i), PollFetchLimit: 20}, topic)
			waitReady(t, c)
			go func() {
				_ = c.PollLoop(ctx, 200*time.Millisecond, func(ms []dbmq.ConsumerMessage) {
					failed := map[uint]bool{} // 分区内遇到失败即停止处理该分区
					for _, m := range ms {
						if failed[m.Partition] {
							continue
						}
						mu.Lock()
						attempts++
						if rand.IntN(10) == 0 {
							failures++
							failed[m.Partition] = true
							mu.Unlock()
							continue
						}
						processed[m.ID] = true
						mu.Unlock()
						c.Acknowledge(m)
					}
					if rand.IntN(3) > 0 { // 有时确认后不提交
						_ = c.CommitSync(bg)
					}
				})
			}()
		}
		p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil})
		require.NoError(t, err)
		produceCtx, stop := context.WithTimeout(bg, 10*time.Second)
		defer stop()
		sent := produceEvery(produceCtx, t, p, 5*time.Millisecond, func(int) dbmq.ProducerMessage {
			return dbmq.ProducerMessage{Topic: topic, Value: []byte(`1`)}
		})()
		assert.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(processed) == len(sent)
		}, 30*time.Second, 100*time.Millisecond, "有消息从未处理成功")
		mu.Lock()
		defer mu.Unlock()
		t.Logf("发送 %d 条，处理 %d 次，其中失败 %d 次，成功处理 %d 条", len(sent), attempts, failures, len(processed))
	})
}

// 一个分区一直处理失败时：它的消息仍须约每 timeout 重投一次，不得被其他分区的持续新消息饿死；其他分区的新消息不得因此变慢。
func TestPoll_FailingPartitionNeitherStarvesNorBlocks(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		createTopic(t, db, topic, 2, nil)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: "g"}, topic)
		waitReady(t, c)
		p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil})
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(bg, 10*time.Second)
		defer cancel()
		var sentAt sync.Map
		sent := produceEvery(ctx, t, p, 20*time.Millisecond, func(i int) dbmq.ProducerMessage { // 轮询分区
			sentAt.Store(int64(i), time.Now())
			return dbmq.ProducerMessage{Topic: topic, Value: fmt.Appendf(nil, "%d", i)}
		})
		const timeout = time.Second
		var redelivered []time.Time
		var latencies []time.Duration
		for ctx.Err() == nil {
			ms, err := c.Poll(ctx, timeout)
			if err != nil {
				break
			}
			for i, m := range ms {
				if m.Partition == 0 {
					if i == 0 || ms[i-1].Partition != 0 {
						redelivered = append(redelivered, time.Now())
					}
					continue
				}
				var i int64
				_, _ = fmt.Sscan(string(m.Value), &i)
				at, _ := sentAt.Load(i)
				latencies = append(latencies, time.Since(at.(time.Time)))
				c.Acknowledge(m)
			}
			require.NoError(t, c.CommitSync(bg))
		}
		sent()
		require.NotEmpty(t, redelivered)
		var maxGap time.Duration
		for i := 1; i < len(redelivered); i++ {
			maxGap = max(maxGap, redelivered[i].Sub(redelivered[i-1]))
		}
		slices.Sort(latencies)
		median := latencies[len(latencies)/2] // 不用平均值：数据库偶尔停顿一两秒时，期间的消息都会延迟
		t.Logf("失败分区投递 %d 次，最大间隔 %v；正常分区 %d 条，延迟中位数 %v", len(redelivered), maxGap, len(latencies), median)
		assert.LessOrEqual(t, len(redelivered), 12, "重投过于频繁")
		assert.GreaterOrEqual(t, len(redelivered), 7, "失败的消息未按时重投")
		assert.Less(t, maxGap, 2*timeout)
		if rdb != nil { // 未启用通知时只在 Poll 开始时检查新消息，平均要等待半个 timeout
			assert.Less(t, median, 300*time.Millisecond)
		}
	})
}

// 一个分区处理失败后，其他分区的零星消息使 Poll 提前返回，不得使失败的消息重新等满一个 timeout。
func TestPoll_RedeliveryTimeAccumulates(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		other := topic + "-other"
		createTopic(t, db, topic, 1, nil)
		createTopic(t, db, other, 1, nil)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: "g"}, topic, other)
		waitReady(t, c)
		p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil})
		require.NoError(t, err)
		const timeout = 6 * time.Second
		send(t, p, topic, 1)
		ms, err := c.Poll(bg, timeout)
		require.NoError(t, err)
		require.Len(t, ms, 1)
		failedAt := time.Now()
		time.AfterFunc(4*time.Second, func() { send(t, p, other, 1) })
		for {
			ms, err = c.Poll(bg, timeout)
			require.NoError(t, err)
			require.NotEmpty(t, ms)
			if ms[0].Topic == topic {
				break
			}
			require.NoError(t, c.CommitMessages(bg, ms...))
		}
		assert.InDelta(t, timeout.Seconds(), time.Since(failedAt).Seconds(), 1, "失败的消息未按时重投")
	})
}

// 处理一批的时间超过 timeout，处理完在另一个 goroutine 中提交：下一次 Poll 不得赶在提交之前重投整批。
func TestPoll_SlowProcessingNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	const timeout = time.Second
	for range 3 {
		send(t, p, "t", 1)
		ms := pollBatch(t, c, 1)
		time.Sleep(timeout + 500*time.Millisecond)
		done := make(chan error, 1)
		go func() {
			time.Sleep(300 * time.Millisecond)
			done <- c.CommitMessages(bg, ms...)
		}()
		start := time.Now()
		again, err := c.Poll(bg, timeout)
		require.NoError(t, err)
		if len(again) > 0 { // 数据库偶尔停顿，等满后仍未提交时可以重投
			assert.GreaterOrEqual(t, time.Since(start), timeout, "提交之前重复投递")
		}
		require.NoError(t, <-done)
	}
}

// 使用自定义 Waiter 且每次 Poll 的 ctx 期限不长于 timeout 时，消息仍须能收到。
func TestPoll_CustomWaiterShortContext(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: "g", HeartbeatInterval: 200 * time.Millisecond}, dbmq.ConsumerOption(dbmq.WithWaiter(dbmq.NoopWaiter{})))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c.SubscribeTopics("t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 1)
	for range 5 {
		ctx, cancel := context.WithTimeout(bg, 500*time.Millisecond)
		ms, _ := c.Poll(ctx, 500*time.Millisecond)
		cancel()
		if len(ms) > 0 {
			return
		}
	}
	t.Error("一直收不到消息")
}

// 把“拉取、处理、提交”整个放在一个事务中，Poll 也收到带事务的 ctx：等待期间到达的消息仍须及时返回。
func TestPoll_InUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	for range 3 {
		time.AfterFunc(500*time.Millisecond, func() { send(t, p, "t", 1) })
		start := time.Now()
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			ctx := context.WithValue(bg, txKey{}, tx)
			ms, err := c.Poll(ctx, 12*time.Second)
			require.NoError(t, err)
			require.Len(t, ms, 1)
			return c.CommitMessages(ctx, ms...)
		}))
		assert.Less(t, time.Since(start), 8*time.Second)
	}
	// 取消仍须生效
	ctx, cancel := context.WithTimeout(bg, 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_ = db.Transaction(func(tx *gorm.DB) error {
		_, err := c.Poll(context.WithValue(ctx, txKey{}, tx), 10*time.Second)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		return err
	})
	assert.Less(t, time.Since(start), 2*time.Second)
}

// 投递后由其他 goroutine 处理并提交时，提交后到达（或已到达）的新消息应立即投递，不必等满 timeout。
func TestPoll_CommitWakesWaitingPoll(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		createTopic(t, db, topic, 1, nil)
		startCoordinator(t, db)
		for _, auto := range []bool{false, true} {
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: fmt.Sprint("g", auto), EnableAutoCommit: auto}, topic)
			waitReady(t, c)
			p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil})
			require.NoError(t, err)
			for { // 先排空前一轮的消息
				ms, err := c.Poll(bg, 500*time.Millisecond)
				require.NoError(t, err)
				if len(ms) == 0 {
					break
				}
				c.Acknowledge(ms...)
				require.NoError(t, c.CommitSync(bg))
			}
			for range 5 {
				send(t, p, topic, 1)
				ms, err := c.Poll(bg, 10*time.Second)
				require.NoError(t, err)
				require.Len(t, ms, 1)
				go func() {
					time.Sleep(200 * time.Millisecond)
					_, _ = p.Send(bg, dbmq.ProducerMessage{Topic: topic, Value: []byte(`2`)})
					time.Sleep(200 * time.Millisecond)
					c.Acknowledge(ms...)
					_ = c.CommitSync(bg)
				}()
				start := time.Now()
				ms2, err := c.Poll(bg, 10*time.Second)
				require.NoError(t, err)
				require.Len(t, ms2, 1, "提交后只应投递新消息")
				assert.NotEqual(t, ms[0].ID, ms2[0].ID)
				assert.Less(t, time.Since(start), 2*time.Second)
				c.Acknowledge(ms2...)
				require.NoError(t, c.CommitSync(bg))
			}
			c.Close()
		}
	})
}

// 使用方传入切片后可能复用它，例如在循环中创建多个消费者，不得影响已有的订阅。
func TestSubscribe_CallerReusesSlice(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 1, nil)
	topics := []string{"a"}
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c"}, topics...)
	topics[0] = "b"
	startCoordinator(t, db)
	waitReady(t, c)
	time.Sleep(time.Second) // 至少一次心跳
	var subscribed string
	require.NoError(t, db.Raw("SELECT subscribed_topics FROM mq_consumer_heartbeats").Scan(&subscribed).Error)
	assert.JSONEq(t, `["a"]`, subscribed)
}

// 编号推迟时（Leader 切换、磁盘卡顿），Poll 应在编号完成后很快返回，而非等满 timeout。
func TestPoll_LateNumbering(t *testing.T) {
	t.Parallel()
	const timeout = 10 * time.Second
	for _, delay := range []time.Duration{450 * time.Millisecond, 2 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			co := newCoordinator(db)
			co.Start()
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
			waitReady(t, c)
			co.Stop()
			send(t, newProducer(t, db), "t", 1)
			start := time.Now()
			time.AfterFunc(delay, func() { _, _ = messagerepo.New(db).AssignSeqs(bg, 100) })
			ms, err := c.Poll(bg, timeout)
			require.NoError(t, err)
			require.Len(t, ms, 1)
			assert.Less(t, time.Since(start), delay+5*time.Second)
		})
	}
}

// PollLoop 把消息交给另一个 goroutine 处理时，重新均衡后不得立即重新投递仍属于自己的分区中正在处理的消息；
// 接管的分区中的消息则须立即投递
func TestPollLoop_InFlightNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	startCoordinator(t, db)
	var mu sync.Mutex
	received := map[string]map[int64]int{"a": {}, "b": {}}
	count := func(id string) (messages, times int) {
		mu.Lock()
		defer mu.Unlock()
		for _, n := range received[id] {
			messages, times = messages+1, times+n
		}
		return
	}
	start := func(id string) *dbmq.Consumer {
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: id}, "t")
		waitReady(t, c)
		go func() {
			_ = c.PollLoop(bg, time.Minute, func(ms []dbmq.ConsumerMessage) { // 一直没有处理完
				mu.Lock()
				defer mu.Unlock()
				for _, m := range ms {
					received[id][m.ID]++
				}
			})
		}()
		return c
	}
	send(t, newProducer(t, db), "t", 20)
	require.Eventually(t, func() bool { // 分几次编号时，同一分区后编号的要等先投递的提交后才投递
		var n int64
		require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE last_seq IS NULL").Scan(&n).Error)
		return n == 0
	}, readyTimeout, 10*time.Millisecond)
	a := start("a")
	require.Eventually(t, func() bool { n, _ := count("a"); return n == 20 }, readyTimeout, 10*time.Millisecond)
	b := start("b")
	waitAssigned(t, db, a, 2)
	require.Eventually(t, func() bool { n, _ := count("b"); return n == 10 }, readyTimeout, 10*time.Millisecond, "移交的分区")
	time.Sleep(3 * time.Second)
	_, times := count("a")
	assert.Equal(t, 20, times, "重新投递了正在处理的消息")
	b.Close()
	require.Eventually(t, func() bool { _, times := count("a"); return times == 30 }, readyTimeout, 10*time.Millisecond, "接管的分区")
	time.Sleep(2 * time.Second)
	_, times = count("a")
	assert.Equal(t, 30, times, "重新投递了正在处理的消息")
}

// 分区已移走而原持有者尚未得知时，在事务之外的提交会被忽略。此后不得一直重新投递同一批，直到下一次心跳。
func TestCommit_RevokedNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	startCoordinator(t, db)
	c, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: "g", HeartbeatInterval: 3 * time.Second})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c.SubscribeTopics("t")
	waitReady(t, c)

	ctx, cancel := context.WithCancel(bg)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	times := make(map[int64]int)
	run := func(c *dbmq.Consumer, timeout time.Duration, count bool) {
		wg.Go(func() {
			for ctx.Err() == nil {
				ms, err := c.Poll(ctx, timeout)
				if err != nil || len(ms) == 0 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				for _, m := range ms {
					if count {
						times[m.ID]++
					}
				}
				_ = c.CommitMessages(ctx, ms...)
			}
		})
	}
	run(c, 0, true)
	p := newProducer(t, db)
	wg.Go(func() {
		for ctx.Err() == nil {
			_, _ = p.SendBatch(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")}, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")})
			time.Sleep(20 * time.Millisecond)
		}
	})
	joined := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	run(joined, time.Second, false)
	waitReady(t, joined)
	time.Sleep(3500 * time.Millisecond) // 超过原持有者的心跳间隔
	cancel()
	wg.Wait()
	require.NotEmpty(t, times)
	most := 0
	for _, n := range times {
		most = max(most, n)
	}
	require.LessOrEqual(t, most, 3, "同一条消息的投递次数")
}
