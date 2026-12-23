//go:build integration

package regression

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// openLoc 以指定时区连接 db 所在的库，模拟各服务 DSN 的 loc 不一致
func openLoc(t *testing.T, db *gorm.DB, loc *time.Location) *gorm.DB {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envMySQLDSN))
	require.NoError(t, err)
	cfg.DBName, cfg.ParseTime, cfg.Loc = dbName(t, db), true, loc
	other, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: db.Logger})
	require.NoError(t, err)
	t.Cleanup(func() { closeDB(other) })
	return other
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
