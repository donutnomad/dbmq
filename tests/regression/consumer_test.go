//go:build integration

package regression

import (
	"bytes"
	"context"
	"fmt"
	"io"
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

// 在业务事务中提交进度须报错且不写入：否则事务没有提交成功时，进度已前进，消息永久丢失。
func TestCommit_InUserTransactionRejected(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	send(t, newProducer(t, db), "t", 2)
	ms := pollBatch(t, c, 2)
	start := committed(t, db, "g", "t", 0)
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		ctx := context.WithValue(bg, txKey{}, tx)
		assert.ErrorContains(t, c.CommitMessages(ctx, ms...), "not inside it")
		c.Acknowledge(ms...)
		assert.ErrorContains(t, c.CommitSync(ctx), "not inside it")
		return nil
	}))
	require.Equal(t, start, committed(t, db, "g", "t", 0))
	require.NoError(t, c.CommitMessages(bg, ms...))
	require.Equal(t, ms[1].Seq, committed(t, db, "g", "t", 0))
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

// 进度只进不退；正确识别新代际的进度、整行缺失的进度、已回退的进度与已变化的数据库实例。
func TestProgress_Commit(t *testing.T) {
	t.Parallel()
	for _, param := range [][]string{{"transaction_isolation", "'REPEATABLE-READ'"}, {"transaction_isolation", "'READ-COMMITTED'"}, {"clientFoundRows", "true"}} {
		t.Run(strings.Join(param, "="), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			repo := consumerprogressrepo.New(openDB(t, dbName(t, db), param...))
			at := func(p uint) types.PartitionInfo { return types.PartitionInfo{Topic: "t", Partition: p} }
			check := func(want ...int64) {
				t.Helper()
				for p, seq := range want {
					assert.Equal(t, seq, committed(t, db, "g", "t", uint(p)), "分区 %d", p)
				}
			}
			server := serverUUID(t, db)
			commit := func(generation uint, seqs, known map[types.PartitionInfo]int64) ([]types.PartitionInfo, error) {
				return repo.Commit(bg, "g", generation, server, lo.MapValues(seqs, func(seq int64, p types.PartitionInfo) consumerprogress.Offset {
					return consumerprogress.Offset{Seq: seq, Known: lo.ValueOr(known, p, -1)}
				}))
			}

			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 5, map[types.PartitionInfo]int64{at(0): 1, at(3): 1, at(4): 9}))
			require.NoError(t, repo.BatchCommitOffsets(bg, "g", 9, map[types.PartitionInfo]int64{at(1): 2}))
			for range 2 { // 重复提交没有变化，不得误判
				stale, err := commit(6, map[types.PartitionInfo]int64{at(0): 7, at(1): 7, at(2): 7, at(3): 7, at(4): 7}, nil)
				require.NoError(t, err)
				assert.Equal(t, []types.PartitionInfo{at(1)}, stale)
				check(7, 2, 7, 7, 9)
			}

			// 数据库中的位置小于已知写入过的位置时不写入；已有新代际进度的除外
			_, err := commit(6, map[types.PartitionInfo]int64{at(0): 20, at(3): 20}, map[types.PartitionInfo]int64{at(0): 8, at(3): 7})
			require.ErrorIs(t, err, consumerprogress.ErrLost)
			stale, err := commit(6, map[types.PartitionInfo]int64{at(1): 20, at(2): 20}, map[types.PartitionInfo]int64{at(1): 8, at(2): 7})
			require.NoError(t, err)
			assert.Equal(t, []types.PartitionInfo{at(1)}, stale)
			check(7, 2, 20, 20, 9)
			// 实例已变化时不写入，即使进度没有变小或整行丢失
			for _, p := range []uint{0, 5} {
				_, err = repo.Commit(bg, "g", 6, "another", map[types.PartitionInfo]consumerprogress.Offset{at(p): {Seq: 30, Known: -1}})
				require.ErrorIs(t, err, consumerprogress.ErrLost)
			}
			check(7)
			progress, id, err := repo.GetCommittedOffsets(bg, "g", []types.PartitionInfo{at(5)})
			require.NoError(t, err)
			assert.Empty(t, progress)
			assert.Equal(t, server, id)

			require.NoError(t, repo.BatchCommitOffsets(bg, "", 5, map[types.PartitionInfo]int64{at(0): 1}))
			progress, _, err = repo.GetCommittedOffsets(bg, "", []types.PartitionInfo{at(0)})
			require.NoError(t, err)
			assert.Len(t, progress, 1, "消费组名可以为空")

			many := map[types.PartitionInfo]int64{} // 需要多条语句
			for p := range uint(1200) {
				many[at(p)] = 40
			}
			stale, err = commit(8, many, nil)
			require.NoError(t, err)
			assert.Equal(t, []types.PartitionInfo{at(1)}, stale)
			var n int64
			require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_consumer_group_progress WHERE last_consumed_seq = 40 AND generation_id = 8").Scan(&n).Error)
			assert.EqualValues(t, 1199, n)
		})
	}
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
		if strings.Contains(sql, "INTO mq_consumer_group_progress") {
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
