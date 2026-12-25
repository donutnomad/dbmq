//go:build integration

package regression

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// handover 重现分区移交时的竞态：slow 心跳间隔长，晚得知重新均衡
type handover struct {
	t    *testing.T
	db   *gorm.DB
	biz  ledger
	slow *dbmq.Consumer
	beat time.Time // slow 最近一次心跳的时间
}

func newHandover(t *testing.T, partitions, n int) (*handover, []dbmq.ConsumerMessage) {
	t.Helper()
	db := newDB(t)
	createTopic(t, db, "t", partitions, nil)
	h := &handover{t: t, db: db, biz: newLedger(t, db)}
	startCoordinator(t, db)
	h.slow = h.join("slow", 5*time.Second)
	waitReady(t, h.slow)
	send(t, newProducer(t, db), "t", n)
	ms := pollBatch(t, h.slow, n)
	h.nextBeat()
	return h, ms
}

func (h *handover) join(id string, heartbeat time.Duration) *dbmq.Consumer {
	h.t.Helper()
	c, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: dbOrTx{h.db}, GroupID: "g", ClientID: id, HeartbeatInterval: heartbeat})
	require.NoError(h.t, err)
	h.t.Cleanup(c.Close)
	c.SubscribeTopics("t")
	return c
}

func (h *handover) lastBeat() (at time.Time) {
	require.NoError(h.t, h.db.Raw("SELECT last_heartbeat FROM mq_consumer_heartbeats WHERE consumer_id = ?", h.slow.ID()).Scan(&at).Error)
	return at
}

func (h *handover) nextBeat() {
	h.t.Helper()
	first := h.lastBeat()
	require.Eventually(h.t, func() bool { return h.lastBeat() != first }, 15*time.Second, 10*time.Millisecond)
	h.beat = h.lastBeat()
}

// unaware 确认 slow 尚未得知重新均衡
func (h *handover) unaware() {
	h.t.Helper()
	if h.lastBeat() != h.beat {
		h.t.Skip("机器过慢，slow 已得知重新均衡")
	}
}

// finish 消费完剩余的消息，每条消息的业务必须恰好执行一次
func (h *handover) finish(n int64, consumers ...*dbmq.Consumer) {
	h.t.Helper()
	h.biz.waitAll(n, func() {
		for _, c := range consumers {
			if ms, _ := c.Poll(bg, pollWait); len(ms) > 0 {
				_ = h.biz.inTx(h.db, c, ms...)
			}
		}
	})
	var times int64
	require.NoError(h.t, h.db.Raw("SELECT SUM(times) FROM biz").Scan(&times).Error)
	assert.EqualValues(h.t, n, times, "业务重复执行")
}

// 重新均衡时，新的持有者先读取进度，原持有者随后才在事务中提交：新的持有者处理同一批消息后不能再提交成功，否则业务重复执行
func TestCommit_InUserTransactionAdvanced(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 2, 20)
	fresh := h.join("fresh", 500*time.Millisecond)
	waitReady(t, fresh)
	err := h.biz.inTx(h.db, h.slow, ms[:15]...)
	h.unaware()
	require.NoError(t, err, "尚未得知重新均衡")
	moved := poll(t, fresh) // 从此前读取的位置拉取
	require.NotEmpty(t, moved)
	require.Error(t, h.biz.inTx(h.db, fresh, moved[0]), "原持有者已提交")
	require.Error(t, h.biz.inTx(h.db, fresh, moved...), "此前投递的消息")
	h.finish(20, h.slow, fresh)
}

// 同上，但新的持有者提交之前又发生一次重新均衡：重新读取的进度不能当作自己写入的
func TestCommit_InUserTransactionAdvancedThenRebalanced(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 2, 20)
	fresh := h.join("fresh", 500*time.Millisecond)
	waitReady(t, fresh)
	moved := poll(t, fresh)
	require.NotEmpty(t, moved)
	err := h.biz.inTx(h.db, h.slow, ms...)
	h.unaware()
	require.NoError(t, err)

	generation := func() (g uint) {
		require.NoError(t, h.db.Raw("SELECT generation_id FROM mq_consumer_heartbeats WHERE consumer_id = 'fresh'").Scan(&g).Error)
		return g
	}
	before := generation()
	h.join("third", 500*time.Millisecond) // 多于分区数，分不到分区
	require.Eventually(t, func() bool { return generation() > before }, 10*time.Second, 20*time.Millisecond)
	time.Sleep(time.Second) // fresh 的心跳得知新代际
	require.Error(t, h.biz.inTx(h.db, fresh, moved...), "原持有者已处理")
	h.finish(20)
}

// 同上，但新的持有者的事务先回滚，重试之前另一个 goroutine 的 Poll 已读到原持有者提交的进度
func TestCommit_InUserTransactionAdvancedThenPolled(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 2, 20)
	fresh := h.join("fresh", 500*time.Millisecond)
	waitReady(t, fresh)
	moved := poll(t, fresh)
	require.NotEmpty(t, moved)
	tx := h.db.Begin()
	require.NoError(t, fresh.CommitMessages(context.WithValue(bg, txKey{}, tx), moved...))
	require.NoError(t, tx.Rollback().Error)
	err := h.biz.inTx(h.db, h.slow, ms...)
	h.unaware()
	require.NoError(t, err)

	_, err = fresh.Poll(bg, 100*time.Millisecond)
	require.NoError(t, err)
	require.Error(t, h.biz.inTx(h.db, fresh, moved...), "原持有者已处理")
	h.finish(20)
}

// 分区移走后又回来，本实例两次心跳之间没有察觉，而中间的持有者的事务随后才提交
func TestCommit_InUserTransactionAdvancedByMissedOwner(t *testing.T) {
	t.Parallel()
	h, _ := newHandover(t, 2, 20)
	mid := h.join("mid", 300*time.Millisecond)
	waitReady(t, mid)
	moved := poll(t, mid)
	require.NotEmpty(t, moved)
	tx := h.db.Begin()
	defer tx.Rollback()
	require.NoError(t, h.biz.record(tx, moved...))
	require.NoError(t, mid.CommitMessages(context.WithValue(bg, txKey{}, tx), moved...))
	mid.Close()
	require.Eventually(t, func() bool { return len(assignment(t, h.db, "g", "slow")) == 2 }, 10*time.Second, 10*time.Millisecond)
	h.unaware()

	h.nextBeat()
	time.Sleep(300 * time.Millisecond)
	again := pollBatch(t, h.slow, 20)
	require.NoError(t, tx.Commit().Error)
	require.Error(t, h.biz.inTx(h.db, h.slow, again...), "中间的持有者已处理")
	h.finish(20, h.slow)
}

// 正在另一个 goroutine 中处理的消息，不得因为重新均衡或其他分区的提交被拒绝而提前重新投递，否则业务重复执行
func TestRebalance_InFlightNotRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c1 := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c1)
	send(t, newProducer(t, db), "t", 20)
	ms := pollBatch(t, c1, 20)
	idle := func(want string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(bg, 1500*time.Millisecond)
		defer cancel()
		for ctx.Err() == nil {
			again, _ := c1.Poll(ctx, 30*time.Second)
			require.Empty(t, again, want)
		}
	}

	c2 := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c2)
	waitOwned(t, c1, 2)
	idle("重新均衡后")
	owned := partitionsOf(poll(t, c2))
	batches := lo.PartitionBy(ms, func(m dbmq.ConsumerMessage) uint { return m.Partition })
	moved := lo.Filter(batches, func(b []dbmq.ConsumerMessage, _ int) bool { return owned[b[0].Partition] })
	kept := lo.Filter(batches, func(b []dbmq.ConsumerMessage, _ int) bool { return !owned[b[0].Partition] })
	require.Len(t, moved, 2)
	require.Len(t, kept, 2)

	require.Error(t, biz.inTx(db, c1, moved[0]...))
	idle("其他分区的提交被拒绝后")
	require.NoError(t, biz.inTx(db, c1, kept[0]...))

	// 同一批中有分区已移走：整批回滚，其余的分区须立即重新投递；同分区的下一批不能越过它
	require.Error(t, biz.inTx(db, c1, append(moved[1], kept[1][:2]...)...))
	require.Error(t, biz.inTx(db, c1, kept[1][2:]...))
	start := time.Now()
	again, err := c1.Poll(bg, 30*time.Second)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, lo.Map(kept[1], func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }), lo.Map(again, func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }))
	require.NoError(t, biz.inTx(db, c1, again...))
	biz.waitAll(20, func() {
		if ms, _ := c2.Poll(bg, pollWait); len(ms) > 0 {
			require.NoError(t, biz.inTx(db, c2, ms...))
		}
	})
	var times int64
	require.NoError(t, db.Raw("SELECT SUM(times) FROM biz").Scan(&times).Error)
	assert.EqualValues(t, 20, times, "业务重复执行")
}
