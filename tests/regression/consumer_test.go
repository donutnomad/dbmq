//go:build integration

package regression

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// openWith 以修改后的 DSN 配置连接 db 所在的库
func openWith(t *testing.T, db *gorm.DB, edit func(*mysqldriver.Config)) *gorm.DB {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Loc = dbName(t, db), true, time.Local
	edit(cfg)
	other, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: db.Logger})
	require.NoError(t, err)
	t.Cleanup(func() { closeDB(other) })
	return other
}

// openLoc 以指定时区连接 db 所在的库，模拟各服务 DSN 的 loc 不一致
func openLoc(t *testing.T, db *gorm.DB, loc *time.Location) *gorm.DB {
	t.Helper()
	return openWith(t, db, func(cfg *mysqldriver.Config) { cfg.Loc = loc })
}

// openSlow 经模拟的慢速网络连接 db 所在的库：单向延迟 delay，每个连接每方向每秒 rate 字节。params 为 DSN 参数的名称与值
func openSlow(t *testing.T, db *gorm.DB, delay time.Duration, rate int, params ...string) *gorm.DB {
	t.Helper()
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxy.Close() })
	type packet struct {
		at   time.Time
		data []byte
	}
	pipe := func(dst, src net.Conn) {
		packets := make(chan packet, 16) // 有反压：数据库须等待发送
		go func() {
			defer dst.Close()
			for p := range packets {
				time.Sleep(time.Until(p.at))
				_, _ = dst.Write(p.data)
			}
		}()
		defer close(packets)
		var idle time.Time // 链路空闲的时刻
		for {
			buf := make([]byte, 16<<10)
			n, err := src.Read(buf)
			if err != nil {
				return
			}
			if now := time.Now(); idle.Before(now) {
				idle = now
			}
			idle = idle.Add(time.Duration(n) * time.Second / time.Duration(rate))
			packets <- packet{idle.Add(delay), buf[:n]}
		}
	}
	return openWith(t, db, func(cfg *mysqldriver.Config) {
		target := cfg.Addr
		cfg.Addr = proxy.Addr().String()
		for pair := range slices.Chunk(params, 2) {
			if cfg.Params == nil {
				cfg.Params = make(map[string]string)
			}
			cfg.Params[pair[0]] = pair[1]
		}
		go func() {
			for {
				client, err := proxy.Accept()
				if err != nil {
					return
				}
				server, err := net.Dial("tcp", target)
				if err != nil {
					_ = client.Close()
					continue
				}
				_ = server.(*net.TCPConn).SetReadBuffer(64 << 10)
				go pipe(server, client)
				go pipe(client, server)
			}
		}()
	})
}

// ctx 的期限不长于 timeout 时，处理失败而未提交的消息仍须重新投递，其后的新消息也不能永远收不到。
func TestPoll_ContextShorterThanTimeout(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	send(t, p, "t", 1)
	shortPoll := func() []dbmq.ConsumerMessage {
		ctx, cancel := context.WithTimeout(bg, 300*time.Millisecond)
		defer cancel()
		ms, _ := c.Poll(ctx, time.Second)
		return ms
	}
	require.Eventually(t, func() bool { return len(shortPoll()) == 1 }, 5*time.Second, time.Millisecond)
	send(t, p, "t", 3) // 首条处理失败，未提交
	require.Eventually(t, func() bool { return len(shortPoll()) == 4 }, 5*time.Second, time.Millisecond)
}

// 没有分到分区的备用消费者，Poll 须等待而不是立即返回，否则调用方会空转。
func TestPoll_StandbyDoesNotSpin(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	a := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "a"}, "t")
	b := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "b"}, "t")
	waitReady(t, a)
	require.Eventually(t, func() bool { return b.State() == dbmq.StateReady }, readyTimeout, 50*time.Millisecond)
	start, polls := time.Now(), 0
	for ; time.Since(start) < 2*time.Second; polls++ {
		_, _ = b.Poll(bg, 500*time.Millisecond)
	}
	assert.Less(t, polls, 10)
}

// 处理函数内外同时 Close 不得互相等待。
func TestClose_InsideAndOutsideHandler(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 1)
	handling, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		_ = c.PollLoop(bg, time.Second, func([]dbmq.ConsumerMessage) {
			close(handling)
			time.Sleep(200 * time.Millisecond)
			c.Close()
		})
	}()
	<-handling
	go c.Close()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Close 死锁")
	}
}

// 协调器与消费者 DSN 的 loc 不一致时，在线的消费者能分到分区，崩溃的消费者能被发现。
func TestHeartbeat_LocMismatch(t *testing.T) {
	t.Parallel()
	shanghai := time.FixedZone("Asia/Shanghai", 8*3600)
	if loc, err := time.LoadLocation("Asia/Shanghai"); err == nil {
		shanghai = loc
	}
	for name, loc := range map[string]struct{ coordinator, consumer *time.Location }{
		"协调器落后": {time.UTC, shanghai},
		"协调器超前": {shanghai, time.UTC},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 2, nil)
			startCoordinator(t, openLoc(t, db, loc.coordinator))
			crashing := openLoc(t, db, loc.consumer)
			waitReady(t, startConsumer(t, dbmq.ConsumerConfig{DB: crashing, GroupID: "g", ClientID: "crashed"}, "t"))
			closeDB(crashing) // 不再有心跳，也没有正常下线
			waitReady(t, startConsumer(t, dbmq.ConsumerConfig{DB: openLoc(t, db, loc.consumer), GroupID: "g", ClientID: "alive"}, "t"))
			require.Eventually(t, func() bool { return len(assignment(t, db, "g", "alive")) == 2 }, readyTimeout, 100*time.Millisecond)
		})
	}
}

// 单次拉取的消息体总量有上限，否则大消息积压时每次拉取都会超时，永远无法消费。
func TestFetch_LimitedBySize(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	p := newProducer(t, db)
	body := []byte(`"` + strings.Repeat("x", 1<<20) + `"`)
	for range 24 {
		_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: body})
		require.NoError(t, err)
	}
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t")
	waitReady(t, c)
	received := make(map[int64]bool)
	for start := time.Now(); len(received) < 24 && time.Since(start) < 30*time.Second; {
		ms := poll(t, c)
		size := 0
		for _, m := range ms {
			received[m.ID] = true
			size += len(m.Value)
			require.NoError(t, c.CommitMessage(bg, m))
		}
		require.LessOrEqual(t, size, 10<<20)
	}
	assert.Len(t, received, 24)
}

// 分区很多、网络延迟较高时，一次拉取的往返次数不得随分区数增长，否则每次都超时，永远无法消费。
func TestFetch_ManyPartitionsHighLatency(t *testing.T) {
	t.Parallel()
	const partitions = 150
	db := newDB(t)
	createTopic(t, db, "t", partitions, nil)
	send(t, newProducer(t, db), "t", 2*partitions)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: openSlow(t, db, 10*time.Millisecond, 100<<20), GroupID: "g", PollFetchTimeout: time.Second}, "t")
	waitReady(t, c)
	received := make(map[int64]bool)
	for start := time.Now(); len(received) < 2*partitions && time.Since(start) < 20*time.Second; {
		ms, err := c.Poll(bg, time.Second)
		require.NoError(t, err)
		for _, m := range ms {
			received[m.ID] = true
		}
		c.Acknowledge(ms...)
		require.NoError(t, c.CommitSync(bg))
	}
	assert.Len(t, received, 2*partitions)
}

// 网络很慢时，拉取失败后须自动减少单次的数据量，而不是以同样的量反复失败。
func TestFetch_SlowNetwork(t *testing.T) {
	t.Parallel()
	consume := func(t *testing.T, db *gorm.DB, cfg dbmq.ConsumerConfig, n int) {
		startCoordinator(t, db)
		cfg.GroupID = "g"
		c := startConsumer(t, cfg, "t")
		waitReady(t, c)
		received := make(map[int64]bool)
		for start := time.Now(); len(received) < n && time.Since(start) < 45*time.Second; {
			ms, _ := c.Poll(bg, time.Second)
			for _, m := range ms {
				received[m.ID] = true
			}
			c.Acknowledge(ms...)
			require.NoError(t, c.CommitSync(bg))
		}
		assert.Len(t, received, n)
	}
	for name, params := range map[string][]string{"超时": nil, "数据库限制了执行时间": {"max_execution_time", "300"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			p := newProducer(t, db)
			body := []byte(`"` + strings.Repeat("x", 200<<10) + `"`)
			for range 40 {
				_, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: body})
				require.NoError(t, err)
			}
			timeout := time.Second
			if params != nil {
				timeout = 5 * time.Second
			}
			consume(t, db, dbmq.ConsumerConfig{DB: openSlow(t, db, 0, 2<<20, params...), PollFetchTimeout: timeout}, 40)
		})
	}
	t.Run("消息的位置很多", func(t *testing.T) { // 每个分区各读取 PollFetchLimit 条的位置，远多于一次能返回的消息
		t.Parallel()
		const partitions, each = 20, 5000
		db := newDB(t)
		createTopic(t, db, "t", partitions, nil)
		bulk := openDB(t, dbName(t, db), "cte_max_recursion_depth", "1000000")
		defer closeDB(bulk)
		require.NoError(t, bulk.Exec("INSERT INTO mq_messages (id, topic, `partition`, message_key, headers, payload) WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < ?) SELECT i, 't', i MOD ?, '', '{}', '1' FROM c", partitions*each, partitions).Error)
		require.NoError(t, bulk.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id, size_bytes, last_seq, created_at) SELECT topic, `partition`, id, id, 1, id, created_at FROM mq_messages").Error)
		consume(t, db, dbmq.ConsumerConfig{DB: openSlow(t, db, 0, 2<<20), PollFetchLimit: each, PollFetchTimeout: time.Second}, partitions*each)
	})
}

// 关闭时恰有心跳已发出而尚未执行：若它晚于标记离线执行，会把本实例改回在线，其分区要等到心跳超时才移交。
func TestClose_DuringHeartbeat(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxy.Close() })
	var armed atomic.Bool
	sent := make(chan struct{})
	slow := openWith(t, db, func(cfg *mysqldriver.Config) {
		target := cfg.Addr
		cfg.Addr, cfg.InterpolateParams = proxy.Addr().String(), true
		go func() {
			for {
				client, err := proxy.Accept()
				if err != nil {
					return
				}
				server, err := net.Dial("tcp", target)
				if err != nil {
					_ = client.Close()
					continue
				}
				go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
				go func() {
					defer server.Close()
					buf := make([]byte, 64<<10)
					for {
						n, err := client.Read(buf)
						if err != nil {
							return
						}
						if bytes.Contains(buf[:n], []byte("INTO mq_consumer_heartbeats")) && armed.CompareAndSwap(true, false) {
							close(sent)
							time.Sleep(300 * time.Millisecond)
						}
						_, _ = server.Write(buf[:n])
					}
				}()
			}
		}()
	})
	c := startConsumer(t, dbmq.ConsumerConfig{DB: slow, GroupID: "g"}, "t")
	waitReady(t, c)
	armed.Store(true)
	<-sent
	c.Close()
	time.Sleep(500 * time.Millisecond)
	var online int64
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_consumer_heartbeats WHERE NOT offline").Scan(&online).Error)
	assert.Zero(t, online, "已关闭的消费者仍为在线")
}

// Close 等待进行中的回调时，须保持心跳与自动提交：否则回调较长时分区会被移交，剩余的消息由两个消费者同时处理。
func TestClose_KeepsHeartbeatDuringCallback(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 2)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "c", ConsumeStrategy: dbmq.ConsumeFromEarliest,
		EnableAutoCommit: true, AutoCommitInterval: 200 * time.Millisecond, HeartbeatInterval: 200 * time.Millisecond}, "t")
	waitReady(t, c)
	received, acknowledge, finish := make(chan []dbmq.ConsumerMessage), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	go func() {
		_ = c.PollLoop(bg, time.Second, func(ms []dbmq.ConsumerMessage) {
			received <- ms
			<-acknowledge
			c.Acknowledge(ms...)
			<-finish
		})
	}()
	ms := <-received
	closed := make(chan struct{})
	go func() {
		c.Close()
		close(closed)
	}()
	time.Sleep(500 * time.Millisecond) // 等待 Close 开始
	lastHeartbeat := func() (at time.Time) {
		require.NoError(t, db.Table("mq_consumer_heartbeats").Where("offline = FALSE").Pluck("last_heartbeat", &at).Error)
		return at
	}
	before := lastHeartbeat()
	close(acknowledge)
	require.Eventually(t, func() bool { return committed(t, db, "g", "t", 0) == ms[len(ms)-1].Seq }, 5*time.Second, 50*time.Millisecond, "回调期间确认的消息未提交")
	require.Eventually(t, func() bool { return lastHeartbeat().After(before) }, 5*time.Second, 50*time.Millisecond, "没有心跳")
	select {
	case <-closed:
		t.Fatal("回调尚未结束，Close 已返回")
	default:
	}
	release()
	<-closed
	assert.True(t, lastHeartbeat().IsZero(), "关闭后仍在线")
}

// 消费组首次分到某个分区时，两个先后的持有者可能同时登记起始位置。后来者不得把位置推后，否则会跳过前者已收到而未提交的消息。
func TestProgress_RegisterKeepsExisting(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	progress := consumerprogressrepo.New(db)
	p := types.PartitionInfo{Topic: "t"}
	require.NoError(t, progress.CommitWithSubscriptionRegistration(bg, "g", 1, p, 100, 101))
	require.NoError(t, progress.CommitWithSubscriptionRegistration(bg, "g", 2, p, 200, 201))
	assert.EqualValues(t, 100, committed(t, db, "g", "t", 0))
	require.NoError(t, progress.CommitOffset(bg, "g", 1, p, 150))
	assert.EqualValues(t, 150, committed(t, db, "g", "t", 0))
}

// 在业务事务中提交进度：事务回滚后，消息须重新投递，也不得随之后的提交被越过；事务提交后，不得重复投递。
func TestCommit_InUserTransaction(t *testing.T) {
	t.Parallel()
	expired, cancel := context.WithCancel(bg)
	cancel()
	for name, c := range map[string]struct {
		ctx      context.Context // 提交进度所用的 ctx，不影响事务
		rollback bool
	}{"提交": {bg, false}, "回滚": {bg, true}, "提交进度失败后回滚": {expired, true}} {
		for _, auto := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/自动提交=%v", name, auto), func(t *testing.T) {
				t.Parallel()
				db := newDB(t)
				createTopic(t, db, "t", 2, nil)
				startCoordinator(t, db)
				consumer := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g", EnableAutoCommit: auto}, "t")
				waitReady(t, consumer)
				p := newProducer(t, db)
				send(t, p, "t", 2) // 每个分区一条
				ms := pollBatch(t, consumer, 2)

				for i := range 20 { // ctx 到期时，命令可能送达也可能没有
					tx := db.Begin()
					require.NoError(t, tx.Error)
					ctx := context.WithValue(c.ctx, txKey{}, tx)
					var err error
					if auto || i%2 == 0 {
						err = consumer.CommitMessages(ctx, ms[0])
					} else {
						consumer.Acknowledge(ms[0])
						err = consumer.CommitSync(ctx)
					}
					again := !c.rollback && i > 0 // 已提交过，见 TestCommit_InUserTransactionRetried
					if again {
						assert.Error(t, err)
					} else if c.ctx == bg {
						assert.NoError(t, err)
					}
					if c.rollback || again {
						require.NoError(t, tx.Rollback().Error)
					} else {
						require.NoError(t, tx.Commit().Error)
					}
				}
				require.NoError(t, consumer.CommitMessage(bg, ms[1])) // 不得连同已回滚的一起提交

				again := pollFor(t, consumer, 3*time.Second)
				if c.rollback {
					require.NotEmpty(t, again, "回滚后没有重新投递")
					for _, m := range again {
						assert.Equal(t, ms[0].ID, m.ID)
					}
					require.NoError(t, consumer.CommitMessage(bg, ms[0]))
				} else {
					assert.Empty(t, again)
				}
				next := send(t, p, "t", 2)
				got := pollBatch(t, consumer, 2)
				assert.ElementsMatch(t, next, []int64{got[0].ID, got[1].ID})
			})
		}
	}
}

// 工作协程在各自的事务中提交进度，另一个协程不停拉取：事务提交后须很快投递下一批，不能每批都等上几秒。
func TestCommit_InUserTransactionConcurrently(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g", PollFetchLimit: 10}, "t")
	waitReady(t, c)
	ids := send(t, newProducer(t, db), "t", 100)
	require.Eventually(t, func() bool { return len(seqsOf(t, db, "t", 0)) == len(ids) }, readyTimeout, 10*time.Millisecond)

	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	batches := make(chan []dbmq.ConsumerMessage, 1) // 使处理期间也在拉取
	go func() {
		defer close(batches)
		for ctx.Err() == nil {
			if ms, err := c.Poll(ctx, 30*time.Second); err == nil {
				select {
				case batches <- ms:
				case <-ctx.Done():
				}
			}
		}
	}()
	var waited time.Duration // 不含提交的耗时：它取决于磁盘
	mark := time.Now()
	var got []int64
	for ms := range batches {
		waited += time.Since(mark)
		for _, m := range ms {
			if len(got) > 0 && m.ID <= got[len(got)-1] {
				continue
			}
			got = append(got, m.ID)
			require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return c.CommitMessage(context.WithValue(bg, txKey{}, tx), m) }))
		}
		if len(got) >= len(ids) {
			cancel()
		}
		mark = time.Now()
	}
	assert.Equal(t, ids, got)
	assert.Less(t, waited, 10*time.Second)
}

// 进度行的锁由使用方的事务持有到结束，另一个事务提交同一分区时须等待；其间消费者的主循环不得停顿，否则会耽误心跳。
func TestCommit_InUserTransactionBlocked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 2)
	ms := pollBatch(t, c, 2)

	first := db.Begin()
	require.NoError(t, first.Error)
	defer first.Rollback()
	require.NoError(t, c.CommitMessage(context.WithValue(bg, txKey{}, first), ms[0]))
	second := make(chan error, 1)
	go func() {
		second <- db.Transaction(func(tx *gorm.DB) error { return c.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[1]) })
	}()
	time.Sleep(500 * time.Millisecond)
	start := time.Now()
	assert.Equal(t, dbmq.StateReady, c.State())
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Empty(t, second, "应仍在等待第一个事务")
	require.NoError(t, first.Commit().Error)
	require.NoError(t, <-second)
	assert.Equal(t, ms[1].Seq, committed(t, db, "g", "t", 0))
}

// 某分区有已确认、待提交的位置，而业务事务已提交过该分区的进度并持有行锁：提交待提交的位置时须等待该事务，
// 其间不得阻塞事务中的下一次提交，否则两者互相等待到超时。
func TestCommit_InUserTransactionWhileCommitting(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("自动提交=%v", auto), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g", EnableAutoCommit: auto, AutoCommitInterval: 200 * time.Millisecond}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 6)
			ms := pollBatch(t, c, 6)

			tx := db.Begin()
			require.NoError(t, tx.Error)
			defer tx.Rollback()
			ctx := context.WithValue(bg, txKey{}, tx)
			require.NoError(t, c.CommitMessage(ctx, ms[1]))
			c.Acknowledge(ms[2])
			other := make(chan error, 1)
			go func() { other <- c.CommitSync(bg) }()
			time.Sleep(500 * time.Millisecond)
			assert.Empty(t, other, "应仍在等待事务")
			start := time.Now()
			for _, m := range ms[3:] {
				require.NoError(t, c.CommitMessage(ctx, m))
			}
			assert.Less(t, time.Since(start), 2*time.Second)
			require.NoError(t, tx.Commit().Error)
			require.NoError(t, <-other)
			assert.Equal(t, ms[5].Seq, committed(t, db, "g", "t", 0))
			assert.Empty(t, pollFor(t, c, time.Second))
		})
	}
}

// lockProgress 在另一个事务中锁住分区的进度，返回结束该事务的函数
func lockProgress(t *testing.T, db *gorm.DB, partition uint) (release func()) {
	t.Helper()
	tx := db.Begin()
	require.NoError(t, tx.Error)
	t.Cleanup(func() { tx.Rollback() })
	require.NoError(t, tx.Exec("UPDATE mq_consumer_group_progress SET metadata = 'x' WHERE group_id = 'g' AND topic = 't' AND `partition` = ?", partition).Error)
	return func() { require.NoError(t, tx.Rollback().Error) }
}

// 一个分区的进度被其他事务长时间锁住时（如处理中的主机断电），其他分区的提交不受影响，解锁后该分区可以继续提交。
func TestCommit_LockedPartition(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("自动提交=%v", auto), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 4, nil)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", EnableAutoCommit: auto, AutoCommitInterval: 200 * time.Millisecond}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 8)
			ms := pollBatch(t, c, 8)
			last := map[uint]dbmq.ConsumerMessage{}
			for _, m := range ms {
				last[m.Partition] = m
			}
			require.Len(t, last, 4)

			release := lockProgress(t, db, 0)
			blocked := make(chan error, 1)
			if auto {
				c.Acknowledge(ms...)
			} else {
				go func() {
					err := c.CommitMessage(bg, last[0])
					for errors.Is(err, context.DeadlineExceeded) {
						err = c.CommitMessage(bg, last[0])
					}
					blocked <- err
				}()
				time.Sleep(200 * time.Millisecond)
				for p := uint(1); p < 4; p++ {
					start := time.Now()
					require.NoError(t, c.CommitMessage(bg, last[p]))
					assert.Less(t, time.Since(start), time.Second)
				}
			}
			require.Eventually(t, func() bool {
				return !lo.SomeBy([]uint{1, 2, 3}, func(p uint) bool { return committed(t, db, "g", "t", p) != last[p].Seq })
			}, 2*time.Second, 20*time.Millisecond)

			time.Sleep(6 * time.Second) // 超过单次提交的时限
			assert.Empty(t, blocked)
			release()
			if !auto {
				require.NoError(t, <-blocked)
			}
			require.Eventually(t, func() bool { return committed(t, db, "g", "t", 0) == last[0].Seq }, 2*time.Second, 20*time.Millisecond)
			assert.Empty(t, pollFor(t, c, time.Second))
		})
	}
}

// 重新均衡时有分区的进度被其他事务锁住：留在原消费者的分区不得重复投递已确认的消息，其他分区的进度须正常写入。
func TestRebalance_LockedPartition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	startCoordinator(t, db)
	start := func() *dbmq.Consumer {
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", EnableAutoCommit: true, AutoCommitInterval: time.Hour}, "t")
		waitReady(t, c)
		return c
	}
	c1 := start()
	send(t, newProducer(t, db), "t", 8)
	c1.Acknowledge(pollBatch(t, c1, 8)...)
	lockProgress(t, db, 0)
	start()
	require.Eventually(t, func() bool { return len(assignment(t, db, "g", c1.ID())) == 2 }, readyTimeout, 50*time.Millisecond)
	waitReady(t, c1)
	time.Sleep(time.Second)
	assert.Empty(t, pollFor(t, c1, time.Second))
	for p := uint(1); p < 4; p++ {
		assert.Positive(t, committed(t, db, "g", "t", p))
	}
}

// 普通提交排队期间，同分区更大的位置在业务事务中提交、随后回滚：普通提交返回 nil 时必须已写入。
func TestCommit_QueuedWhileUserTransactionRollsBack(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 6)
	ms := pollBatch(t, c, 6)

	release := lockProgress(t, db, 0)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- c.CommitMessage(bg, ms[0]) }()
	time.Sleep(200 * time.Millisecond)
	go func() { second <- c.CommitMessage(bg, ms[2]) }() // 排在第一条之后
	time.Sleep(200 * time.Millisecond)
	tx := db.Begin()
	require.NoError(t, tx.Error)
	inTx := make(chan error, 1)
	go func() { inTx <- c.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[5]) }()
	time.Sleep(200 * time.Millisecond)
	release()
	require.NoError(t, <-inTx)
	require.NoError(t, tx.Rollback().Error)
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	assert.Equal(t, ms[2].Seq, committed(t, db, "g", "t", 0))
}

// 数据库失去响应时，排队的提交不得逐个等到超时：Close 要等它们全部结束，会超过进程的退出期限。
func TestClose_QueuedCommitsNoResponse(t *testing.T) {
	t.Parallel()
	for _, readTimeout := range []time.Duration{0, 2 * time.Second} { // 设置后由驱动先超时
		t.Run(fmt.Sprintf("readTimeout=%v", readTimeout), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 16, nil)
			startCoordinator(t, db)
			var frozen <-chan struct{}
			via := openWith(t, db, func(cfg *mysqldriver.Config) {
				cfg.Addr, frozen = freezingProxy(t, cfg.Addr, "GREATEST(") // 提交进度的语句
				cfg.ReadTimeout = readTimeout
			})
			c := startConsumer(t, dbmq.ConsumerConfig{DB: via, GroupID: "g"}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 16)
			var wg sync.WaitGroup
			for _, m := range pollBatch(t, c, 16) {
				wg.Go(func() { assert.Error(t, c.CommitMessage(bg, m)) })
			}
			<-frozen
			start := time.Now()
			c.Close()
			assert.Less(t, time.Since(start), 25*time.Second)
			wg.Wait()
		})
	}
}

// 分区的进度曾被长时间锁住，之后再次遇到的只是短暂的锁时，提交应在解锁后很快成功，不受上一次的影响。
func TestCommit_ShortLockAfterLongLock(t *testing.T) {
	t.Parallel()
	for _, written := range []bool{false, true} {
		t.Run(fmt.Sprintf("等待期间已由事务写入=%v", written), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 9)
			batch := pollBatch(t, c, 9)
			measure := func(ms []dbmq.ConsumerMessage) time.Duration {
				if written {
					tx := db.Begin()
					require.NoError(t, tx.Error)
					require.NoError(t, c.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[1]))
					waiting := make(chan error, 1)
					go func() { waiting <- c.CommitMessage(bg, ms[0]) }()
					time.Sleep(1500 * time.Millisecond)
					require.NoError(t, tx.Commit().Error)
					_, err := c.Poll(bg, 0) // 确认进度
					require.NoError(t, err)
					require.NoError(t, <-waiting)
				} else {
					release := lockProgress(t, db, 0)
					ctx, cancel := context.WithTimeout(bg, 200*time.Millisecond)
					defer cancel()
					require.ErrorIs(t, c.CommitMessage(ctx, ms[0]), context.DeadlineExceeded)
					release()
					time.Sleep(2500 * time.Millisecond)
				}
				release := lockProgress(t, db, 0)
				start := time.Now()
				time.AfterFunc(20*time.Millisecond, release)
				require.NoError(t, c.CommitMessage(bg, ms[2]))
				return time.Since(start)
			}
			var took []time.Duration
			for i := 0; i < 9; i += 3 { // 数据库偶尔停顿时可能超出，因此多测几次
				took = append(took, measure(batch[i:i+3]))
				if took[len(took)-1] < 300*time.Millisecond {
					return
				}
			}
			t.Errorf("提交耗时 %v", took)
		})
	}
}

// 不等待被锁住的分区，并正确识别新代际的进度、已删除的进度与更小的位置。
func TestProgress_Commit(t *testing.T) {
	t.Parallel()
	for _, level := range []string{"REPEATABLE-READ", "READ-COMMITTED"} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			repo := consumerprogressrepo.New(openDB(t, dbName(t, db), "transaction_isolation", "'"+level+"'"))
			at := func(p uint) types.PartitionInfo { return types.PartitionInfo{Topic: "t", Partition: p} }
			ctx, cancel := context.WithTimeout(bg, 10*time.Second)
			defer cancel()
			var server string
			require.NoError(t, db.Raw("SELECT @@server_uuid").Scan(&server).Error)
			commit := func(repo consumerprogress.Repo, generation uint, seqs, known map[types.PartitionInfo]int64, wait bool) (locked, stale map[types.PartitionInfo]bool, err error) {
				skipped, err := repo.Commit(ctx, "g", generation, server, lo.MapValues(seqs, func(seq int64, p types.PartitionInfo) consumerprogress.Offset {
					return consumerprogress.Offset{Seq: seq, Known: lo.ValueOr(known, p, -1), Delivery: consumerprogress.Delivery{Base: math.MaxInt64}}
				}), wait)
				assert.Empty(t, skipped.Advanced)
				return skipped.Locked, skipped.Stale, err
			}

			// 表只有几行时，优化器倾向于全表扫描，会等待其他事务锁住的行
			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 5, map[types.PartitionInfo]int64{at(0): 1, at(1): 1}))
			require.NoError(t, db.Exec("ANALYZE TABLE mq_consumer_group_progress").Error)
			release := lockProgress(t, db, 0)
			start := time.Now()
			locked, stale, err := commit(repo, 5, map[types.PartitionInfo]int64{at(0): 2, at(1): 2}, nil, false)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(0): true}, locked)
			assert.Empty(t, stale)
			assert.Less(t, time.Since(start), time.Second)
			release()

			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 5, map[types.PartitionInfo]int64{at(3): 1, at(4): 9}))
			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 9, map[types.PartitionInfo]int64{at(1): 2}))
			release = lockProgress(t, db, 0)
			locked, stale, err = commit(repo, 6, map[types.PartitionInfo]int64{at(0): 7}, nil, false)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(0): true}, locked)
			locked, stale, err = commit(repo, 6, map[types.PartitionInfo]int64{at(0): 7, at(1): 7, at(2): 7, at(3): 7, at(4): 7}, nil, false)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(0): true}, locked)
			assert.Equal(t, map[types.PartitionInfo]bool{at(1): true}, stale)
			for p, want := range []int64{1, 2, 7, 7, 9} {
				assert.Equal(t, want, committed(t, db, "g", "t", uint(p)), "分区 %d", p)
			}

			release()
			locked, stale, err = commit(repo, 6, map[types.PartitionInfo]int64{at(0): 7}, nil, false)
			require.NoError(t, err)
			assert.Empty(t, locked)
			assert.EqualValues(t, 7, committed(t, db, "g", "t", 0))

			// 数据库中的位置小于已知写入过的位置时不写入；已有新代际进度的除外
			_, _, err = commit(repo, 6, map[types.PartitionInfo]int64{at(0): 20, at(3): 20}, map[types.PartitionInfo]int64{at(0): 8, at(3): 8}, false)
			require.ErrorIs(t, err, consumerprogress.ErrLost)
			release = lockProgress(t, db, 2)
			locked, stale, err = commit(repo, 6, map[types.PartitionInfo]int64{at(1): 20, at(2): 20, at(3): 20}, map[types.PartitionInfo]int64{at(1): 8, at(2): 7}, false)
			require.NoError(t, err)
			release()
			assert.Equal(t, map[types.PartitionInfo]bool{at(2): true}, locked)
			assert.Equal(t, map[types.PartitionInfo]bool{at(1): true}, stale)
			// 实例已变化时不写入，即使进度没有变小或整行丢失
			for _, p := range []uint{0, 5} {
				for _, wait := range []bool{false, true} {
					_, err = repo.Commit(ctx, "g", 6, "another", map[types.PartitionInfo]consumerprogress.Offset{at(p): {Seq: 20, Known: -1}}, wait)
					require.ErrorIs(t, err, consumerprogress.ErrLost)
				}
			}
			for p, want := range []int64{7, 2, 7, 20, 9} {
				assert.Equal(t, want, committed(t, db, "g", "t", uint(p)), "分区 %d", p)
			}
			progress, id, err := repo.GetCommittedOffsets(ctx, "g", []types.PartitionInfo{at(5)})
			require.NoError(t, err)
			assert.Empty(t, progress)
			assert.Equal(t, server, id)
			require.NoError(t, repo.BatchCommitOffsets(bg, "", 5, map[types.PartitionInfo]int64{at(0): 1}))
			progress, _, err = repo.GetCommittedOffsets(ctx, "", []types.PartitionInfo{at(0)})
			require.NoError(t, err)
			assert.Len(t, progress, 1, "消费组名可以为空")
			require.NoError(t, repo.DeleteByGroup(ctx, ""))

			// 在事务中：等待锁；事务的快照早于数据库中的进度时，不得误判为回退
			tx := openDB(t, dbName(t, db), "transaction_isolation", "'"+level+"'").Begin()
			require.NoError(t, tx.Exec("SELECT * FROM mq_consumer_group_progress").Error)
			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 6, map[types.PartitionInfo]int64{at(0): 10}))
			release = lockProgress(t, db, 3)
			time.AfterFunc(300*time.Millisecond, release)
			txRepo := consumerprogressrepo.New(tx)
			_, stale, err = commit(txRepo, 6, map[types.PartitionInfo]int64{at(0): 11, at(1): 11, at(3): 21}, map[types.PartitionInfo]int64{at(0): 10, at(1): 10, at(3): 20}, true)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(1): true}, stale)
			_, _, err = commit(txRepo, 6, map[types.PartitionInfo]int64{at(0): 13, at(3): 22}, map[types.PartitionInfo]int64{at(0): 12, at(3): 21}, true)
			require.ErrorIs(t, err, consumerprogress.ErrLost)
			require.NoError(t, tx.Commit().Error)
			for p, want := range []int64{11, 2, 7, 22} {
				assert.Equal(t, want, committed(t, db, "g", "t", uint(p)), "分区 %d", p)
			}

			many := map[types.PartitionInfo]int64{} // 需要多条语句
			for p := range uint(1200) {
				many[at(p)] = 20
			}
			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 9, many))
			lockProgress(t, db, 700)
			for p := range many {
				many[p] = 30
			}
			locked, stale, err = commit(repo, 9, many, nil, false)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(700): true}, locked)
			var n int64
			require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_consumer_group_progress WHERE last_consumed_seq = 30").Scan(&n).Error)
			assert.EqualValues(t, 1199, n)

			// 在事务中分多条语句写入时，各条互不影响
			tx = openDB(t, dbName(t, db)).Begin()
			defer tx.Rollback()
			require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET generation_id = 10 WHERE group_id = 'g' AND topic = 't' AND `partition` IN (100, 1100)").Error)
			for p := range many {
				many[p] = 40
			}
			delete(many, at(700))
			_, stale, err = commit(consumerprogressrepo.New(tx), 9, many, nil, true)
			require.NoError(t, err)
			assert.Equal(t, map[types.PartitionInfo]bool{at(100): true, at(1100): true}, stale)
		})
	}
}

// 在事务中提交时，起点之后的消息已由其他投递处理过的分区不写入；不在事务中时照常写入，但不得掩盖其他投递写入过。
func TestProgress_CommitAdvanced(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	at := func(p uint) types.PartitionInfo { return types.PartitionInfo{Topic: "t", Partition: p} }
	var server string
	require.NoError(t, db.Raw("SELECT @@server_uuid").Scan(&server).Error)
	repo := consumerprogressrepo.New(db)
	commit := func(offsets map[types.PartitionInfo]consumerprogress.Offset, inTx bool) (advanced []uint) {
		t.Helper()
		for p, o := range offsets {
			o.Known = -1
			offsets[p] = o
		}
		tx := db
		if inTx {
			tx = db.Begin()
			defer tx.Rollback()
		}
		skipped, err := consumerprogressrepo.New(tx).Commit(bg, "g", 7, server, offsets, inTx)
		require.NoError(t, err)
		assert.Empty(t, skipped.Stale)
		assert.Empty(t, skipped.Locked)
		if inTx {
			require.NoError(t, tx.Commit().Error)
		}
		for p := range skipped.Advanced {
			advanced = append(advanced, p.Partition)
		}
		slices.Sort(advanced)
		return advanced
	}
	check := func(want ...int64) {
		t.Helper()
		for p, seq := range want {
			assert.Equal(t, seq, committed(t, db, "g", "t", uint(p)), "分区 %d", p)
		}
	}

	// 尚无进度的分区由提交登记，同样记录是哪次投递
	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): offset(10, 0, 1), at(1): offset(10, 0, 1), at(2): offset(40, 0, 1)}, true))
	require.NoError(t, repo.BatchCommitOffsets(bg, "g", 6, map[types.PartitionInfo]int64{at(3): 10}))
	assert.Equal(t, []uint{2, 3}, commit(map[types.PartitionInfo]consumerprogress.Offset{
		at(0): offset(30, 10, 2), // 起点之后没有推进
		at(1): offset(30, 0, 1),  // 由自己推进
		at(2): offset(30, 0, 2),  // 已超过要提交的位置
		at(3): offset(30, 0, 2),  // 不知道由谁推进
	}, true))
	check(30, 30, 40, 10)
	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): offset(20, 0, 2)}, true), "同一次投递中较早的消息较晚提交")
	check(30)

	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{
		at(0): offset(40, 10, 2),
		at(1): offset(5, 0, 3), // 没有前进
		at(2): offset(50, 0, 3),
	}, false))
	check(40, 30, 50)
	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{at(1): offset(20, 0, 1)}, true), "没有推进进度的提交不影响标识")
	assert.Equal(t, []uint{1, 2}, commit(map[types.PartitionInfo]consumerprogress.Offset{
		at(0): offset(60, 10, 2),
		at(1): offset(60, 0, 3),
		at(2): offset(60, 0, 3),
	}, true))
	check(60, 30, 50)

	// 直接写入的进度不属于任何投递
	require.NoError(t, repo.BatchCommitOffsets(bg, "g", 7, map[types.PartitionInfo]int64{at(0): 60, at(1): 31}))
	assert.Equal(t, []uint{1}, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): offset(70, 10, 2), at(1): offset(70, 0, 1)}, true))
	check(70, 31)

	// 一起提交的每次投递都要核对，不能只看最后一次
	with := func(o consumerprogress.Offset, others ...consumerprogress.Delivery) consumerprogress.Offset {
		o.Others = others
		return o
	}
	assert.Equal(t, []uint{0}, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): with(offset(80, 70, 4), consumerprogress.Delivery{ID: 5, Base: 60})}, true))
	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{at(1): with(offset(80, 31, 4), consumerprogress.Delivery{ID: 5, Base: 40})}, true))
	check(70, 80)

	// 此前的提交已回滚：进度小于它，不能越过
	undone := func(floor int64) bool {
		tx := db.Begin()
		defer tx.Rollback()
		o := offset(90, 70, 4)
		o.Known, o.Floor = -1, floor
		skipped, err := consumerprogressrepo.New(tx).Commit(bg, "g", 7, server, map[types.PartitionInfo]consumerprogress.Offset{at(0): o}, true)
		require.NoError(t, err)
		assert.Empty(t, skipped.Advanced)
		return skipped.Undone[at(0)]
	}
	assert.True(t, undone(75))
	assert.False(t, undone(70))
	require.NoError(t, db.Exec("DELETE FROM mq_consumer_group_progress").Error)
	assert.True(t, undone(75), "进度行被删除")
	require.NoError(t, repo.BatchCommitOffsets(bg, "g", 7, map[types.PartitionInfo]int64{at(0): 70}))

	// Topic 已用只差重音、尾部空格的名称重建，而消费者尚未得知：数据库认为行存在，名称却不相同，不得一直重试
	for _, name := range []string{"t ", "ť"} {
		tx := db.Begin()
		o := offset(90, 60, 4)
		o.Known = -1
		p := types.PartitionInfo{Topic: name}
		skipped, err := consumerprogressrepo.New(tx).Commit(bg, "g", 7, server, map[types.PartitionInfo]consumerprogress.Offset{p: o}, true)
		require.NoError(t, err)
		assert.True(t, skipped.Stale[p])
		require.NoError(t, tx.Rollback().Error)
	}

	// 分区多、一起提交的投递也多时，不得超过单条语句的参数上限
	many := make(map[types.PartitionInfo]consumerprogress.Offset)
	for p := range uint(500) {
		many[at(p)] = with(offset(100, 90, 4), lo.Times(70, func(i int) consumerprogress.Delivery { return consumerprogress.Delivery{ID: int64(i + 10), Base: 90} })...)
	}
	assert.Empty(t, commit(many, true))
	check(100, 100)

	// 一起提交的投递中，较早的已由其中最后一次投递处理过
	assert.Equal(t, []uint{0}, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): with(offset(100, 90, 4), consumerprogress.Delivery{ID: 5, Base: 80})}, true))

	// 等待行锁期间代际已增加，分区却没有移走，同一次投递中较晚的一批已用新的代际提交
	require.NoError(t, db.Exec("UPDATE mq_consumer_group_progress SET generation_id = 8").Error)
	assert.Empty(t, commit(map[types.PartitionInfo]consumerprogress.Offset{at(0): offset(95, 90, 4), at(1): offset(110, 100, 4)}, true))
	check(100, 110)
}

func offset(seq, base, delivery int64) consumerprogress.Offset {
	return consumerprogress.Offset{Seq: seq, Delivery: consumerprogress.Delivery{ID: delivery, Base: base}}
}

// 进度行尚不存在（如被人为删除）时，两次投递同时在事务中提交，只能有一个成功
func TestProgress_CommitMissingConcurrently(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	p := types.PartitionInfo{Topic: "t"}
	var server string
	require.NoError(t, db.Raw("SELECT @@server_uuid").Scan(&server).Error)
	for i, level := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead} {
		group := fmt.Sprintf("g%d", i)
		commit := func(id int64, after func()) bool {
			err := db.Transaction(func(tx *gorm.DB) error {
				o := offset(10, 0, id)
				o.Known = -1
				skipped, err := consumerprogressrepo.New(tx).Commit(bg, group, 1, server, map[types.PartitionInfo]consumerprogress.Offset{p: o}, true)
				after()
				if err == nil && len(skipped.Advanced) > 0 {
					err = errors.New("已由其他投递处理")
				}
				return err
			}, &sql.TxOptions{Isolation: level})
			return err == nil
		}
		second := make(chan bool, 1)
		first := commit(1, func() {
			go func() { second <- commit(2, func() {}) }()
			time.Sleep(300 * time.Millisecond) // 使另一个事务等待行锁
		})
		assert.True(t, first != <-second, "%s: 恰好一个成功", level)
	}
}

// 连接池被业务事务占满时，等待提交的事务与消费者不得互相等待：Poll 确认进度时也需要连接。
func TestCommit_InUserTransactionPoolSaturated(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	startCoordinator(t, db)
	small := openWith(t, db, func(*mysqldriver.Config) {})
	pool, err := small.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(4)
	pool.SetMaxIdleConns(4)
	c, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: dbOrTx{small}, GroupID: "g", HeartbeatInterval: 500 * time.Millisecond, HeartbeatOperationTimeout: time.Second})
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c.SubscribeTopics("t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 4)
	ms := pollBatch(t, c, 4)

	// 先留下一个未确认的提交，使每次 Poll 都需要确认；再占满连接池，由各事务依次提交
	tx := small.Begin()
	require.NoError(t, tx.Error)
	require.NoError(t, c.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[0]))
	require.NoError(t, tx.Rollback().Error)
	txs := lo.Times(4, func(int) *gorm.DB { return small.Begin() })
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	polling := make(chan struct{})
	go func() {
		defer close(polling)
		for ctx.Err() == nil {
			_, _ = c.Poll(ctx, 100*time.Millisecond)
		}
	}()
	time.Sleep(200 * time.Millisecond) // Poll 已在等待连接
	var slowest time.Duration
	for i, tx := range txs {
		require.NoError(t, tx.Error)
		start := time.Now()
		assert.NoError(t, c.CommitMessage(context.WithValue(ctx, txKey{}, tx), ms[i]))
		slowest = max(slowest, time.Since(start))
		require.NoError(t, tx.Rollback().Error)
	}
	cancel()
	<-polling
	assert.Less(t, slowest, 4*time.Second)
}

// 数据库往返较慢时，并发提交须合并为少量语句，否则吞吐受限于逐条提交，心跳也会被排队的提交推迟。
func TestCommit_ConcurrentMerged(t *testing.T) {
	t.Parallel()
	const n, rounds = 64, 5
	db := newDB(t)
	createTopic(t, db, "t", n, nil)
	startCoordinator(t, db)
	var writes atomic.Int64
	slow := openSlow(t, db, 10*time.Millisecond, 100<<20)
	slow.Logger = &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		if strings.HasPrefix(sql, "INSERT INTO mq_consumer_group_progress") {
			writes.Add(1)
		}
	}}
	c := startConsumer(t, dbmq.ConsumerConfig{DB: slow, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", n*rounds)
	ms := lo.GroupBy(pollBatch(t, c, n*rounds), func(m dbmq.ConsumerMessage) uint { return m.Partition })
	writes.Store(0)
	var wg sync.WaitGroup
	for _, list := range ms {
		wg.Go(func() {
			for _, m := range list {
				assert.NoError(t, c.CommitMessage(bg, m))
			}
		})
	}
	wg.Wait()
	assert.LessOrEqual(t, writes.Load(), int64(rounds*4))
	for p, list := range ms {
		assert.Equal(t, list[rounds-1].Seq, committed(t, db, "g", "t", p))
	}
}

// pollFor 在 d 内反复拉取，返回收到的全部消息
func pollFor(t *testing.T, c *dbmq.Consumer, d time.Duration) (all []dbmq.ConsumerMessage) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); {
		ms, err := c.Poll(bg, 200*time.Millisecond)
		require.NoError(t, err)
		all = append(all, ms...)
	}
	return all
}
