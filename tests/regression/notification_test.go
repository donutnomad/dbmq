//go:build integration

package regression

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// startNotified 启动启用通知的协调器与消费者
func startNotified(t *testing.T, db *gorm.DB, rdb redis.UniversalClient, topic string) (*dbmq.Consumer, *dbmq.Producer) {
	t.Helper()
	t.Cleanup(func() { _ = rdb.Close() })
	startCoordinatorRedis(t, db, rdb)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g", ClientID: "c"}, topic)
	return c, newProducer(t, db)
}

// assertWoken 断言空闲等待中的 Poll 会被新消息立即唤醒，而非等满 timeout
func assertWoken(t *testing.T, c *dbmq.Consumer, p *dbmq.Producer, topic string, rounds int) {
	t.Helper()
	for i := range rounds {
		require.True(t, wokenByNotification(t, c, p, topic), "第 %d 条消息未被实时唤醒", i+1)
	}
}

func wokenByNotification(t *testing.T, c *dbmq.Consumer, p *dbmq.Producer, topic string) bool {
	t.Helper()
	const timeout = 6 * time.Second
	type result struct {
		ms []dbmq.ConsumerMessage
		at time.Time
	}
	done := make(chan result, 1)
	go func() {
		ms, _ := c.Poll(bg, timeout)
		done <- result{ms, time.Now()}
	}()
	time.Sleep(300 * time.Millisecond)
	sentAt := time.Now()
	send(t, p, topic, 1) // 轮询分区，依次覆盖不同的 slot
	r := <-done
	require.Len(t, r.ms, 1)
	require.NoError(t, c.CommitMessage(bg, r.ms[0]))
	return r.at.Sub(sentAt) < timeout*2/3 // 短于收不到通知时的检查间隔 5 秒；磁盘卡顿时发送与转发可能各慢一两秒
}

// 收不到通知时，等待中的 Poll 仍须在约 5 秒内发现新消息，不能等满 timeout。
// 订阅正常也可能收不到，例如 Redis Cluster 中另一个主节点故障，使发布失败。
func TestNotification_Missed(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		createTopic(t, db, topic, 1, nil)
		startCoordinator(t, db) // 不发送通知
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: rdb != nil, GroupID: "g"}, topic)
		waitReady(t, c)
		p := newProducer(t, db)
		for range 2 {
			var sentAt time.Time
			sent := make(chan struct{})
			go func() {
				defer close(sent)
				time.Sleep(time.Second)
				sentAt = time.Now()
				send(t, p, topic, 1)
			}()
			ms, err := c.Poll(bg, 30*time.Second)
			<-sent
			require.NoError(t, err)
			require.Len(t, ms, 1)
			assert.Less(t, time.Since(sentAt), 8*time.Second)
			require.NoError(t, c.CommitMessage(bg, ms[0]))
		}
	})
}

// 数据库匹配 Topic 时不区分大小写，生产者、消费者的写法与创建时不同也须能实时唤醒；发送结果保留调用方的写法。
func TestNotification_TopicCase(t *testing.T) {
	t.Parallel()
	redisVariants(t, func(t *testing.T, db *gorm.DB, topic string, rdb redis.UniversalClient) {
		if rdb == nil {
			t.Skip("只测试通知")
		}
		createTopic(t, db, topic, 1, nil)
		c, p := startNotified(t, db, rdb, strings.ToUpper(topic))
		waitReady(t, c)
		time.Sleep(time.Second) // 等待订阅生效
		mixed := strings.ToUpper(topic[:1]) + topic[1:]
		require.NotEqual(t, topic, mixed)
		assertWoken(t, c, p, mixed, 3)
		result, err := p.Send(bg, dbmq.ProducerMessage{Topic: mixed, Value: []byte("1")})
		require.NoError(t, err)
		assert.Equal(t, mixed, result.Topic)
	})
}

// Redis Cluster 下，一个消费者的多个分区位于不同 slot，每个分区的新消息都须能唤醒它。
func TestNotification_Cluster(t *testing.T) {
	t.Parallel()
	addrs := os.Getenv(envRedisClusterAddrs)
	if addrs == "" {
		t.Skipf("%s 未设置", envRedisClusterAddrs)
	}
	db := newDB(t)
	topic := fmt.Sprintf("regression-cluster-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 6, nil)
	c, p := startNotified(t, db, redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(addrs, ",")}), topic)
	waitReady(t, c)
	time.Sleep(time.Second) // 等待订阅生效
	assertWoken(t, c, p, topic, 6)
}

// 消费者启动时 Redis 不可用，Redis 恢复后通知须自动恢复，无需重启消费者。
func TestNotification_RedisDownAtStartup(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxyAddr := reserved.Addr().String()
	require.NoError(t, reserved.Close()) // 此后连接被拒绝，直到下面启动代理

	db := newDB(t)
	topic := fmt.Sprintf("regression-down-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 2, nil)
	c, p := startNotified(t, db, redis.NewClient(&redis.Options{Addr: proxyAddr}), topic)
	waitReady(t, c)
	send(t, p, topic, 1)
	ms, err := c.Poll(bg, 3*time.Second)
	require.NoError(t, err)
	require.Len(t, ms, 1, "Redis 不可用时仍须能消费")
	require.NoError(t, c.CommitMessage(bg, ms[0]))

	proxy, err := net.Listen("tcp", proxyAddr)
	require.NoError(t, err)
	forward(t, proxy, addr)
	recovered := false
	for range 5 { // 等待重连
		if recovered = wokenByNotification(t, c, p, topic); recovered {
			break
		}
	}
	require.True(t, recovered, "Redis 恢复后通知未恢复")
	assertWoken(t, c, p, topic, 4)
}

// forward 把 proxy 收到的连接转发到 addr。返回的函数冻结已有的连接：不再转发，也不断开
func forward(t *testing.T, proxy net.Listener, addr string) (freeze func()) {
	t.Helper()
	t.Cleanup(func() { _ = proxy.Close() })
	var epoch atomic.Int64
	pipe := func(dst, src net.Conn, born int64) {
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if epoch.Load() != born {
				<-t.Context().Done()
			}
			if err != nil {
				_ = dst.Close()
				return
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
			server, err := net.Dial("tcp", addr)
			if err != nil {
				_ = client.Close()
				continue
			}
			go pipe(server, client, epoch.Load())
			go pipe(client, server, epoch.Load())
		}
	}()
	return func() { epoch.Add(1) }
}

// resetOnSubscribe 第一次写 SUBSCRIBE 时报告连接已被对端重置
type resetOnSubscribe struct {
	net.Conn
	done *atomic.Bool
}

func (c resetOnSubscribe) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("subscribe")) && c.done.CompareAndSwap(false, true) {
		_ = c.Close()
		return 0, &net.OpError{Op: "write", Err: syscall.ECONNRESET}
	}
	return c.Conn.Write(b)
}

// 写 SUBSCRIBE 时连接恰好被重置，go-redis 会重连但不再订阅，须能自行发现。
func TestNotification_ResetWhileSubscribing(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	var done atomic.Bool
	rdb := redis.NewClient(&redis.Options{Addr: addr, Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := net.Dial(network, addr)
		return resetOnSubscribe{conn, &done}, err
	}})
	t.Cleanup(func() { _ = rdb.Close() })
	n := dbmq.NewRedisNotifier(rdb)
	t.Cleanup(func() { _ = n.Close() })
	topic := fmt.Sprintf("regression-reset-%d", time.Now().UnixNano())
	require.NoError(t, n.Subscribe([]types.PartitionInfo{{Topic: topic, Partition: 0}, {Topic: topic, Partition: 1}}))
	require.Eventually(t, n.IsHealthy, 10*time.Second, 50*time.Millisecond, "订阅没有恢复")
	require.True(t, done.Load())
}

// 对端断电或挂起、连接却没有断开时，订阅须能自行发现并重连。
func TestNotification_FrozenConnection(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	freeze := forward(t, proxy, addr)
	db := newDB(t)
	topic := fmt.Sprintf("regression-frozen-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 1, nil)
	c, p := startNotified(t, db, redis.NewClient(&redis.Options{Addr: proxy.Addr().String()}), topic)
	waitReady(t, c)
	freeze()
	time.Sleep(8 * time.Second)
	recovered := false
	for range 3 {
		recovered = recovered || wokenByNotification(t, c, p, topic)
	}
	require.True(t, recovered, "连接失效后通知未恢复")
}

// Redis 宕机后，已在空闲等待的 Poll 不会再收到通知，须改为定期检查，而不是等满 timeout。
func TestNotification_RedisDownWhileIdle(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	freeze := forward(t, proxy, addr)
	db := newDB(t)
	topic := fmt.Sprintf("regression-idle-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 1, nil)
	c, _ := startNotified(t, db, redis.NewClient(&redis.Options{Addr: proxy.Addr().String()}), topic)
	waitReady(t, c)
	received := make(chan int, 1)
	go func() {
		ms, _ := c.Poll(bg, time.Minute)
		received <- len(ms)
	}()
	time.Sleep(11 * time.Second) // 订阅生效后，检查的间隔从 10 毫秒加倍到 5 秒
	require.NoError(t, proxy.Close())
	freeze()
	time.Sleep(7 * time.Second) // 等待消费者发现连接失效
	send(t, newProducer(t, db), topic, 1)
	select {
	case n := <-received:
		assert.Equal(t, 1, n)
	case <-time.After(8 * time.Second):
		t.Fatal("Redis 宕机后，空闲的 Poll 一直没有检查新消息")
	}
}

// Redis 账号没有订阅权限时收不到通知：须定期检查，而不是一直等满 timeout。
func TestNotification_SubscribeDenied(t *testing.T) {
	t.Parallel()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	admin := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = admin.Close() })
	user := fmt.Sprintf("regression-%d", time.Now().UnixNano())
	require.NoError(t, admin.ACLSetUser(bg, user, "on", ">p", "~*", "+@all", "-subscribe", "resetchannels").Err())
	t.Cleanup(func() { admin.ACLDelUser(bg, user) })
	db := newDB(t)
	createTopic(t, db, user, 1, nil)
	c, _ := startNotified(t, db, redis.NewClient(&redis.Options{Addr: addr, Username: user, Password: "p"}), user)
	waitReady(t, c)
	time.AfterFunc(time.Second, func() { send(t, newProducer(t, db), user, 1) })
	start := time.Now()
	ms, err := c.Poll(bg, 30*time.Second)
	require.NoError(t, err)
	assert.Len(t, ms, 1)
	assert.Less(t, time.Since(start), 10*time.Second)
}

// Redis 不响应但不断开时，不得推迟转发，也不得堆积 goroutine。
func TestNotification_RedisHangs(t *testing.T) {
	hang, err := net.Listen("tcp", "127.0.0.1:0") // 握手由内核完成，但永不响应
	require.NoError(t, err)
	t.Cleanup(func() { _ = hang.Close() })
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	rdb := redis.NewClient(&redis.Options{Addr: hang.Addr().String()})
	t.Cleanup(func() { _ = rdb.Close() })
	startCoordinatorRedis(t, db, rdb)
	p := newProducer(t, db)
	send(t, p, "t", 2)
	waitRelayed(t, db)
	before := runtime.NumGoroutine()
	for range 30 {
		send(t, p, "t", 2)
		start := time.Now()
		waitRelayed(t, db)
		require.Less(t, time.Since(start), 2*time.Second)
	}
	assert.Less(t, runtime.NumGoroutine()-before, 30)
}

// 未配置 Redis 时，使用方常传入没有赋值的 *redis.Client 变量，作为接口与 nil 比较并不相等：
// 须当作没有配置，否则通知的后台 goroutine 会使整个进程崩溃
func TestNotification_UnsetClient(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var rdb *redis.Client
	startCoordinatorRedis(t, db, rdb)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", Redis: rdb, NotificationEnabled: true}, "t")
	waitReady(t, c)
	want := send(t, newProducer(t, db), "t", 1)
	assert.Equal(t, want, numbersOf(pollBatch(t, c, 1)))
}

func newRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv(envRedisAddr)
	if addr == "" {
		t.Skipf("%s 未设置", envRedisAddr)
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// 消息持续到达时须合并投递，否则每条消息都会使每个消费组执行数条查询，消费组多时数据库的 CPU 是旧版的十多倍。
func TestPoll_SpacedOut(t *testing.T) {
	t.Parallel()
	db, rdb, topic := newDB(t), newRedis(t), fmt.Sprintf("regression-space-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 4, nil)
	startCoordinatorRedis(t, db, rdb)
	p := newProducer(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g"}, topic)
	waitReady(t, c)

	const n = 200
	go func() {
		for range n {
			time.Sleep(10 * time.Millisecond)
			if _, err := p.Send(bg, dbmq.ProducerMessage{Topic: topic, Value: []byte("1")}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	seen := map[int64]bool{}
	start, deliveries := time.Now(), 0
	for len(seen) < n && time.Since(start) < 30*time.Second {
		ms, err := c.Poll(bg, time.Second)
		require.NoError(t, err)
		if len(ms) == 0 {
			continue
		}
		deliveries++
		for _, m := range ms {
			require.False(t, seen[m.ID], "重复投递 %d", m.ID)
			seen[m.ID] = true
		}
		require.NoError(t, c.CommitMessages(bg, ms...))
	}
	require.Len(t, seen, n)
	t.Logf("%s 内投递 %d 次", time.Since(start), deliveries)
	require.LessOrEqual(t, deliveries, int(time.Since(start)/(50*time.Millisecond))+1)
}

// 两次投递的间隔不能影响积压的消费速度，也不能推迟较少的消息。
func TestPoll_SpacingBacklogAndSparse(t *testing.T) {
	t.Parallel()
	db, rdb, topic := newDB(t), newRedis(t), fmt.Sprintf("regression-space-%d", time.Now().UnixNano())
	createTopic(t, db, topic, 1, nil)
	startCoordinatorRedis(t, db, rdb)
	const n, interval = 200, 4 * time.Second
	send(t, newProducer(t, db), topic, n)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g", PollFetchLimit: 5, MinPollInterval: interval}, topic)
	waitReady(t, c)
	start, received := time.Now(), 0
	for received < n && time.Since(start) < 60*time.Second {
		ms, err := c.Poll(bg, 5*time.Second)
		require.NoError(t, err)
		received += len(ms)
		require.NoError(t, c.CommitMessages(bg, ms...))
	}
	require.Equal(t, n, received)
	require.Less(t, time.Since(start), 20*time.Second, "共 40 次投递，积压时不应间隔")

	_, err := c.Poll(bg, interval+time.Second) // 收下之前的通知，须长于间隔，否则不会等待通知
	require.NoError(t, err)
	time.Sleep(interval) // 收到通知也重新计算间隔
	p := newProducer(t, db)
	got := make(chan time.Time, 1)
	go func() {
		if ms, err := c.Poll(bg, 30*time.Second); err == nil && len(ms) == 1 {
			got <- time.Now()
		}
	}()
	time.Sleep(200 * time.Millisecond)
	sent := time.Now()
	send(t, p, topic, 1)
	select {
	case at := <-got:
		require.Less(t, at.Sub(sent), 3*time.Second, "距上次投递已超过间隔，应立即收到")
	case <-time.After(20 * time.Second):
		t.Fatal("没有收到消息")
	}
}

// 有积压时不得等待间隔：每批处理超过 1 秒时；因单次拉取的总字节数有限，本次没有取到的分区也算。
func TestPoll_SpacingReadableBacklog(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		partitions, size int
		process          time.Duration
	}{"事务中提交": {1, 10, 1200 * time.Millisecond}, "超过单次的字节数": {4, 5 << 20, 0}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, rdb, topic := newDB(t), newRedis(t), fmt.Sprintf("regression-space-%d", time.Now().UnixNano())
			createTopic(t, db, topic, c.partitions, nil)
			startCoordinatorRedis(t, db, rdb)
			p := newProducer(t, db)
			for range 4 {
				_, err := p.Send(bg, dbmq.ProducerMessage{Topic: topic, Value: []byte(`"` + strings.Repeat("x", c.size) + `"`)})
				require.NoError(t, err)
			}
			waitRelayed(t, db)
			consumer := startConsumer(t, dbmq.ConsumerConfig{DB: db, Redis: rdb, NotificationEnabled: true, GroupID: "g", PollFetchLimit: 1, MinPollInterval: 5 * time.Second}, topic)
			waitReady(t, consumer)
			for received := 0; received < 4; {
				start := time.Now()
				ms, err := consumer.Poll(bg, 30*time.Second)
				require.NoError(t, err)
				require.Less(t, time.Since(start), 3*time.Second)
				received += len(ms)
				time.Sleep(c.process)
				require.NoError(t, consumer.CommitMessages(bg, ms...))
			}
		})
	}
}
