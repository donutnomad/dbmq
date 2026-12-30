//go:build integration

package regression

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math/big"
	mathrand "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/dbmqclient"
	"github.com/donutnomad/dbmq/dbmqserver"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// startServer 启动 dbmqserver，返回其地址与停止它的函数
func startServer(t *testing.T, cfg dbmqserver.Config) (addr string, stop func()) {
	t.Helper()
	cfg.Coordinator.HeartbeatTimeout, cfg.Coordinator.RebalanceInterval = 5*time.Second, time.Second
	server, err := dbmqserver.New(cfg)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx, listener) }()
	stop = sync.OnceFunc(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func newClient(t *testing.T, cfg dbmqclient.Config) *dbmqclient.Client {
	t.Helper()
	client, err := dbmqclient.New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	return client
}

// startRemote 启动经由 server 消费的消费者
func startRemote(t *testing.T, client *dbmqclient.Client, cfg dbmq.ConsumerConfig, topics ...string) *dbmq.Consumer {
	t.Helper()
	cfg.HeartbeatInterval = 500 * time.Millisecond
	c, err := client.NewConsumer(cfg)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c.SubscribeTopics(topics...)
	return c
}

// collector 持续消费并提交，记录收到的编号
type collector struct {
	mu      sync.Mutex
	numbers []int64
}

func collect(t *testing.T, c *dbmq.Consumer) *collector {
	r := &collector{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.PollLoop(ctx, 2*time.Second, func(ms []dbmq.ConsumerMessage) {
			r.mu.Lock()
			r.numbers = append(r.numbers, numbersOf(ms)...)
			r.mu.Unlock()
			_ = c.CommitMessages(context.Background(), ms...) // 失败的会重新投递
		})
	}()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

func (r *collector) missing(want []int64) []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return lo.Without(want, r.numbers...)
}

// 每条消息只从数据库读取一次，与消费组的数量无关；没有新消息时不查询消息。
func TestServer_ReadsEachMessageOnce(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	var bodies, positions, commits atomic.Int64
	hooked := db.Session(&gorm.Session{Logger: &sqlHook{Interface: logger.Discard, fn: func(sql string, _ time.Duration) {
		switch {
		case strings.Contains(sql, "FORCE INDEX (`idx_consume`) WHERE `topic`") && strings.Contains(sql, "UNION ALL"):
			positions.Add(1)
		case strings.Contains(sql, "LEFT JOIN mq_messages m ON FALSE"):
			bodies.Add(1)
		case strings.Contains(sql, "GREATEST(`last_consumed_seq`"):
			commits.Add(1)
		}
	}}})
	addr, _ := startServer(t, dbmqserver.Config{DB: hooked})
	client := newClient(t, dbmqclient.Config{Addrs: []string{addr}})

	const groups = 20
	var consumers []*dbmq.Consumer
	var received []*collector
	for i := range groups {
		c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: fmt.Sprintf("g%d", i)}, "t")
		consumers, received = append(consumers, c), append(received, collect(t, c))
	}
	waitReady(t, consumers...)
	time.Sleep(3 * time.Second) // 各消费者首次拉取时查询数据库

	bodies.Store(0)
	positions.Store(0)
	commits.Store(0)
	p := newProducer(t, db)
	var sent []int64
	for range 20 {
		sent = append(sent, sendBatch(t, p, "t", 10)...)
		time.Sleep(100 * time.Millisecond)
	}
	for i, r := range received {
		require.Eventually(t, func() bool { return len(r.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond, "消费组 %d 缺少消息", i)
	}
	t.Logf("20 次发送、%d 个消费组：查询消息 %d 次，查询位置 %d 次，写入进度 %d 次", groups, bodies.Load(), positions.Load(), commits.Load())
	assert.LessOrEqual(t, bodies.Load(), int64(60), "每次转发应只读取一次")
	assert.LessOrEqual(t, positions.Load(), int64(10), "从内存中拉取时不应查询位置")
	assert.Less(t, commits.Load(), int64(groups*20), "同时到达的提交应合并")
	for i := range groups {
		for partition := range uint(4) {
			require.Eventually(t, func() bool {
				seqs := seqsOf(t, db, "t", partition)
				return committed(t, db, fmt.Sprintf("g%d", i), "t", partition) == seqs[len(seqs)-1]
			}, 10*time.Second, 100*time.Millisecond)
		}
	}
}

// 停止其中一个 server 时，消费者自动改用其他的，不丢失消息。
func TestServer_SwitchesToAnother(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	first, stopFirst := startServer(t, dbmqserver.Config{DB: db})
	second, stopSecond := startServer(t, dbmqserver.Config{DB: db})
	client := newClient(t, dbmqclient.Config{Addrs: []string{first, second}})
	c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)

	p := newProducer(t, db)
	sent := send(t, p, "t", 20)
	stopFirst()
	sent = append(sent, send(t, p, "t", 20)...)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)

	// 全部停止一段时间后恢复
	stopSecond()
	sent = append(sent, send(t, p, "t", 20)...)
	time.Sleep(3 * time.Second)
	third, _ := startServer(t, dbmqserver.Config{DB: db})
	proxy, err := net.Listen("tcp", second)
	require.NoError(t, err)
	forward(t, proxy, third)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 30*time.Second, 50*time.Millisecond)
}

// 通知与拉取须经由同一个 server：各 server 读到新消息的时刻略有先后，否则可能收到通知却拉取不到，要等到下一次空闲检查。
func TestServer_NotifiedByTheSameServer(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	addrs := lo.Times(3, func(int) string { addr, _ := startServer(t, dbmqserver.Config{DB: db}); return addr })
	client := newClient(t, dbmqclient.Config{Addrs: addrs})
	c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)
	p := newProducer(t, db)
	slow := 0
	for range 30 {
		sent, start := send(t, p, "t", 1), time.Now()
		require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 10*time.Millisecond)
		if took := time.Since(start); took > 1500*time.Millisecond {
			slow++
			t.Logf("延迟 %s", took)
		}
		time.Sleep(time.Duration(mathrand.IntN(300)) * time.Millisecond)
	}
	assert.LessOrEqual(t, slow, 1, "收到通知后没有拉取到消息") // 数据库偶尔停顿
}

// server 断电或断网而连接没有断开时，消费者改用其他的。
func TestServer_Hangs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	first, _ := startServer(t, dbmqserver.Config{DB: db})
	second, _ := startServer(t, dbmqserver.Config{DB: db})
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	freeze := forward(t, proxy, first)
	client := newClient(t, dbmqclient.Config{Addrs: []string{proxy.Addr().String(), second}})
	c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)
	p := newProducer(t, db)
	sent := send(t, p, "t", 10)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)

	_ = proxy.Close()
	freeze()
	start := time.Now()
	sent = append(sent, send(t, p, "t", 10)...)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 40*time.Second, 50*time.Millisecond)
	t.Logf("%.1f 秒后恢复消费", time.Since(start).Seconds())
	for range 3 { // 此后不再使用已停止响应的
		start = time.Now()
		sent = append(sent, send(t, p, "t", 1)...)
		require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 40*time.Second, 20*time.Millisecond)
		t.Logf("延迟 %.2f 秒", time.Since(start).Seconds())
	}
}

// 使用方自己建立连接、由注册中心提供地址时，地址变化后通知与拉取都改用新的 server，即使原来的仍在运行。
func TestServer_ExistingConn(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	first, _ := startServer(t, dbmqserver.Config{DB: db, Token: "secret"})
	second, _ := startServer(t, dbmqserver.Config{DB: db, Token: "secret"})
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	freeze := forward(t, proxy, first)

	registry := manual.NewBuilderWithScheme("registry")
	registry.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: proxy.Addr().String()}}})
	conn, err := grpc.NewClient("registry:///dbmq", append(dbmqclient.DialOptions(),
		grpc.WithResolvers(registry), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close(), "Client.Close 不应关闭使用方的连接") })
	c := startRemote(t, newClient(t, dbmqclient.Config{Conn: conn, Token: "secret"}), dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)
	p := newProducer(t, db)
	sent := send(t, p, "t", 10)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)

	registry.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: second}}})
	time.Sleep(2 * time.Second)
	freeze() // 若仍在接收原来的 server 的通知，此后要等到空闲检查才发现新消息
	slow := 0
	for range 5 {
		start := time.Now()
		sent = append(sent, send(t, p, "t", 1)...)
		require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 10*time.Millisecond)
		if took := time.Since(start); took > 1500*time.Millisecond {
			slow++
			t.Logf("延迟 %s", took)
		}
	}
	assert.LessOrEqual(t, slow, 1, "没有改为接收新 server 的通知") // 数据库偶尔停顿
}

// 从任意位置拉取时，经由内存得到的消息与直接查询数据库的相同。
func TestServer_RecentMatchesDatabase(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "Order", 3, nil)
	createTopic(t, db, "quiet", 1, nil)
	p := newProducer(t, db)
	sendBatch(t, p, "Order", 50) // 启动之前已有的
	sendBatch(t, p, "quiet", 5)
	relayAll(t, db)

	ctx, cancel := context.WithCancel(context.Background())
	plain := interfaces.Plain(db)
	direct, recent := messagerepo.New(plain), messagerepo.NewRecent(plain)
	done := make(chan struct{})
	go func() { defer close(done); recent.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	stop := relayLoop(t, db, 1000)
	server := serverUUID(t, db)
	sending := make(chan struct{})
	go func() {
		defer close(sending)
		for range 40 {
			sendBatch(t, p, "Order", 1+mathrand.IntN(60))
			time.Sleep(time.Duration(mathrand.IntN(50)) * time.Millisecond)
		}
	}()

	partitions := append(lo.Times(3, func(i int) types.PartitionInfo { return types.PartitionInfo{Topic: "order", Partition: uint(i)} }), types.PartitionInfo{Topic: "quiet"})
	check := func(from func(seqs []int64) int64) (n int) {
		t.Helper()
		var requests []message.FetchRequest
		for _, partition := range partitions {
			requests = append(requests, message.FetchRequest{Topic: partition.Topic, Partition: partition.Partition, AfterSeq: from(seqsOf(t, db, partition.Topic, partition.Partition)), Limit: 1 + mathrand.IntN(100)})
		}
		got, unread, err := recent.FetchBatch(ctx, server, requests)
		require.NoError(t, err)
		want, wantUnread, err := direct.FetchBatch(ctx, server, requests)
		require.NoError(t, err)
		byPartition := func(ms []*message.Message) map[types.PartitionInfo][]string {
			return lo.GroupByMap(ms, func(m *message.Message) (types.PartitionInfo, string) {
				return m.PartitionInfo(), fmt.Sprint(m.ID, m.Seq, m.MessageKey, m.Headers, string(m.Body), m.CreatedAt.UnixMilli())
			})
		}
		a, b := byPartition(got), byPartition(want)
		for partition, list := range b { // 数据库可能多出刚刚转发的
			n += len(list) - len(a[partition])
			require.Equal(t, a[partition], append([]string(nil), list[:len(a[partition])]...))
		}
		require.LessOrEqual(t, len(a), len(b))
		if n == 0 {
			require.Equal(t, wantUnread, unread)
		}
		return n
	}
	anywhere := func(seqs []int64) int64 { return append(seqs, -1, 0)[mathrand.IntN(len(seqs)+2)] }
	newest := func(seqs []int64) int64 { return seqs[max(0, len(seqs)-1-mathrand.IntN(30))] }
	for {
		check(anywhere)
		check(newest)
		select {
		case <-sending:
		default:
			continue
		}
		break
	}
	require.Eventually(t, func() bool { return pendingIn(t, db) == 0 }, 10*time.Second, 20*time.Millisecond)
	stop()
	time.Sleep(200 * time.Millisecond)
	for range 50 {
		require.Zero(t, check(anywhere)+check(newest), "转发完成后应与数据库完全一致")
	}

	_, _, err := recent.FetchBatch(ctx, "another-server", []message.FetchRequest{{Topic: "Order", Limit: 1}})
	require.ErrorIs(t, err, message.ErrServerChanged)
}

// 数据库异常恢复后最近的批次丢失，新批次使用更小的 ID：不能遗漏。
func TestServer_LastBatchesLost(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	addr, _ := startServer(t, dbmqserver.Config{DB: db})
	client := newClient(t, dbmqclient.Config{Addrs: []string{addr}})
	c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)
	p := newProducer(t, db)
	sent := send(t, p, "t", 30)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)

	require.NoError(t, db.Exec("DELETE FROM mq_message_batches").Error)
	require.NoError(t, db.Exec("ALTER TABLE mq_message_batches AUTO_INCREMENT = 1").Error)
	sent = append(sent, send(t, p, "t", 5)...)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)
}

// 数据库的带宽较低时，出现积压后仍能读完，之后的新消息照常通知，不会一直重复读取同一页。
func TestServer_SlowDatabaseNetwork(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	slow := openWith(t, db, func(cfg *mysqldriver.Config) { cfg.Addr = throttle(t, cfg.Addr, 1<<20) })
	recent := messagerepo.NewRecent(interfaces.Plain(slow))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); recent.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	watcher := recent.Watch([]types.PartitionInfo{{Topic: "last"}})
	defer watcher.Close()
	<-watcher.C() // 已开始读取
	watcher.Take()

	p := newProducer(t, db)
	for range 10 {
		_, err := p.SendBatch(context.Background(), lo.Times(50, func(int) dbmq.ProducerMessage {
			return dbmq.ProducerMessage{Topic: "t", Value: []byte(`"` + strings.Repeat("x", 20<<10) + `"`)}
		})...)
		require.NoError(t, err)
	}
	createTopic(t, db, "last", 1, nil)
	send(t, p, "last", 1)
	relayAll(t, db)
	select {
	case <-watcher.C():
	case <-time.After(30 * time.Second): // 10MB 约需 10 秒
		t.Fatal("一直没有读到最后的消息")
	}
}

// throttle 转发到 addr，各连接合计每秒最多返回 rate 字节
func throttle(t *testing.T, addr string, rate int) string {
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = proxy.Close() })
	var mu sync.Mutex
	go func() {
		for {
			client, err := proxy.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", addr)
			if err != nil {
				_ = client.Close()
				continue
			}
			go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
			go func() {
				defer func() { _ = client.Close() }()
				for buf := make([]byte, 16<<10); ; {
					n, err := server.Read(buf)
					if err != nil {
						return
					}
					mu.Lock()
					time.Sleep(time.Duration(n) * time.Second / time.Duration(rate))
					mu.Unlock()
					if _, err := client.Write(buf[:n]); err != nil {
						_ = server.Close()
						return
					}
				}
			}()
		}
	}()
	return proxy.Addr().String()
}

// 大于 gRPC 默认上限（4MB）与内存中单次读取上限的消息也能消费，不影响其他消息。
func TestServer_LargeMessages(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	addr, _ := startServer(t, dbmqserver.Config{DB: db})
	client := newClient(t, dbmqclient.Config{Addrs: []string{addr}})
	c := startRemote(t, client, dbmq.ConsumerConfig{GroupID: "g", PollFetchTimeout: 30 * time.Second}, "t")
	received := collect(t, c)
	waitReady(t, c)
	p := newProducer(t, db)
	sent := send(t, p, "t", 3)
	for _, size := range []int{5 << 20, 9 << 20} {
		n := 1000 + lastNumber.Add(1)
		_, err := p.Send(context.Background(), dbmq.ProducerMessage{Topic: "t", Value: fmt.Appendf(nil, `{"n":%d,"pad":%q}`, n, strings.Repeat("x", size))})
		require.NoError(t, err)
		sent = append(sent, n)
	}
	sent = append(sent, send(t, p, "t", 3)...)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 60*time.Second, 100*time.Millisecond)
}

// 合并写入时，各消费组的结果互不影响。
func TestServer_CommitGroups(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	repo := consumerprogressrepo.New(interfaces.Plain(db))
	server := serverUUID(t, db)
	p := types.PartitionInfo{Topic: "t"}
	commit := func(group string, generation uint, seq, known int64) *consumerprogress.GroupCommit {
		return &consumerprogress.GroupCommit{GroupID: group, GenerationID: generation, Offsets: map[types.PartitionInfo]consumerprogress.Offset{p: {Seq: seq, Known: known}}}
	}
	for _, group := range []string{"ok", "stale", "back", "twice"} {
		require.NoError(t, registerAt(ctx, repo, group, 5, p, 10, 0))
	}
	normal, stale, back := commit("ok", 5, 20, 10), commit("stale", 4, 20, 10), commit("back", 5, 20, 15)
	newer, older := commit("twice", 6, 30, 10), commit("twice", 6, 20, 10)
	repo.CommitGroups(ctx, server, []*consumerprogress.GroupCommit{normal, stale, back, newer, older})
	for _, c := range []*consumerprogress.GroupCommit{normal, newer, older} {
		assert.NoError(t, c.Err)
		assert.Empty(t, c.Stale)
	}
	assert.NoError(t, stale.Err)
	assert.Equal(t, []types.PartitionInfo{p}, stale.Stale)
	assert.ErrorIs(t, back.Err, consumerprogress.ErrLost)
	for group, seq := range map[string]int64{"ok": 20, "stale": 10, "back": 10, "twice": 30} {
		assert.Equal(t, seq, committed(t, db, group, "t", 0), group)
	}
	other := commit("ok", 5, 40, 20)
	repo.CommitGroups(ctx, "another-server", []*consumerprogress.GroupCommit{other})
	assert.ErrorIs(t, other.Err, consumerprogress.ErrLost)
	assert.Equal(t, int64(20), committed(t, db, "ok", "t", 0))
}

// 独立运行的程序：创建表、收发消息，收到 SIGTERM 后正常退出。
func TestServerCmd(t *testing.T) {
	t.Parallel()
	db := newEmptyDB(t)
	bin := filepath.Join(t.TempDir(), "dbmq-server")
	built, err := exec.Command("go", "build", "-o", bin, "../../cmd/dbmq-server").CombinedOutput()
	require.NoError(t, err, string(built))
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&cfg.DBName).Error)
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := reserved.Addr().String()
	require.NoError(t, reserved.Close())

	cmd, out := exec.Command(bin, "-init", "-listen", addr, "-conns", "8"), new(output)
	cmd.Env = append(os.Environ(), "DBMQ_MYSQL_DSN="+cfg.FormatDSN(), "DBMQ_TOKEN=secret")
	cmd.Stdout, cmd.Stderr = out, out
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	require.Eventually(t, func() bool { return strings.Contains(out.String(), "开始服务") }, 20*time.Second, 50*time.Millisecond)
	createTopic(t, db, "t", 1, nil)
	c := startRemote(t, newClient(t, dbmqclient.Config{Addrs: []string{addr}, Token: "secret"}), dbmq.ConsumerConfig{GroupID: "g"}, "t")
	received := collect(t, c)
	waitReady(t, c)
	sent := send(t, newProducer(t, db), "t", 3)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, cmd.Wait(), out.String())
}

// 令牌不符的不能使用；TLS 可以正常收发。
func TestServer_TokenAndTLS(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(cert)

	addr, _ := startServer(t, dbmqserver.Config{DB: db, Token: "secret", TLS: &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}})
	good := startRemote(t, newClient(t, dbmqclient.Config{Addrs: []string{addr}, Token: "secret", TLS: &tls.Config{RootCAs: roots}}), dbmq.ConsumerConfig{GroupID: "good"}, "t")
	bad := startRemote(t, newClient(t, dbmqclient.Config{Addrs: []string{addr}, Token: "wrong", TLS: &tls.Config{RootCAs: roots}}), dbmq.ConsumerConfig{GroupID: "bad"}, "t")
	received := collect(t, good)
	waitReady(t, good)
	sent := send(t, newProducer(t, db), "t", 3)
	require.Eventually(t, func() bool { return len(received.missing(sent)) == 0 }, 20*time.Second, 50*time.Millisecond)
	assert.False(t, bad.IsReady())
	var groups []string
	require.NoError(t, db.Raw("SELECT DISTINCT group_id FROM mq_consumer_heartbeats").Scan(&groups).Error)
	assert.Equal(t, []string{"good"}, slices.Compact(groups))
}
