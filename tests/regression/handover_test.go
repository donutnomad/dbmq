//go:build integration

package regression

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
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
	startCoordinatorTimeout(t, db, 20*time.Second) // 须明显长于 slow 的心跳间隔，否则机器繁忙时它会被当作离线，分区反复移动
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

func lastBeat(t *testing.T, db *gorm.DB, c *dbmq.Consumer) (at time.Time) {
	t.Helper()
	require.NoError(t, db.Raw("SELECT last_heartbeat FROM mq_consumer_heartbeats WHERE consumer_id = ?", c.ID()).Scan(&at).Error)
	return at
}

// waitAssigned 等待 c 分到 n 个分区，且 c 已得知。与 waitOwned 不同，不会拉取消息
func waitAssigned(t *testing.T, db *gorm.DB, c *dbmq.Consumer, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(assignment(t, db, "g", c.ID())) == n }, readyTimeout, 20*time.Millisecond)
	for range 2 { // 先写入心跳再读取分配，因此等到再下一次心跳
		first := lastBeat(t, db, c)
		require.Eventually(t, func() bool { return lastBeat(t, db, c) != first }, 15*time.Second, 10*time.Millisecond)
	}
}

func (h *handover) lastBeat() time.Time { return lastBeat(h.t, h.db, h.slow) }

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
	waitAssigned(t, db, c1, 2)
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

// 一次 Poll 的结果分成几个事务处理，其中一个因为有分区已移走而被拒绝：只重新投递随它回滚的消息，之前的事务已提交的不得再次投递
func TestCommit_InUserTransactionChunked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c1 := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c1)
	send(t, newProducer(t, db), "t", 20)
	ms := pollBatch(t, c1, 20)
	c2 := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c2)
	waitAssigned(t, db, c1, 1)
	owned := partitionsOf(poll(t, c2))
	moved, kept := lo.FilterReject(ms, func(m dbmq.ConsumerMessage, _ int) bool { return owned[m.Partition] })
	require.NotEmpty(t, moved)
	require.Greater(t, len(kept), 5)

	require.NoError(t, biz.inTx(db, c1, kept[:5]...))
	require.Error(t, biz.inTx(db, c1, append(moved, kept[5:]...)...), "其中有分区已移走")
	start := time.Now()
	again, err := c1.Poll(bg, 30*time.Second)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	bySeq := func(m dbmq.ConsumerMessage, _ int) int64 { return m.Seq }
	require.Equal(t, lo.Map(kept[5:], bySeq), lo.Map(again, bySeq))
	require.NoError(t, biz.inTx(db, c1, again...))
	(&handover{t: t, db: db, biz: biz}).finish(20, c1, c2)
}

// 不需要业务处理的消息直接提交，不在事务中：不得掩盖原持有者已处理其余消息的事实
func TestCommit_InUserTransactionAdvancedMixed(t *testing.T) {
	t.Parallel()
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("自动提交=%v", auto), func(t *testing.T) {
			t.Parallel()
			h, ms := newHandover(t, 2, 20)
			fresh, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: dbOrTx{h.db}, GroupID: "g", ClientID: "fresh", HeartbeatInterval: 500 * time.Millisecond, EnableAutoCommit: auto, AutoCommitInterval: 50 * time.Millisecond})
			require.NoError(t, err)
			t.Cleanup(fresh.Close)
			fresh.SubscribeTopics("t")
			waitReady(t, fresh)
			moved := poll(t, fresh)
			require.Greater(t, len(moved), 1)
			err = h.biz.inTx(h.db, h.slow, ms...)
			h.unaware()
			require.NoError(t, err)

			if auto {
				fresh.Acknowledge(moved[0])
				time.Sleep(300 * time.Millisecond)
			} else {
				require.NoError(t, fresh.CommitMessage(bg, moved[0]))
			}
			require.Error(t, h.biz.inTx(h.db, fresh, moved[1:]...), "原持有者已处理")
			h.finish(20, fresh)
		})
	}
}

// 同一批消息因处理过慢而重新投递后，两次投递的处理结果只有先提交的生效；之后仍能继续消费
func TestCommit_InUserTransactionRedelivered(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	send(t, p, "t", 10)
	redeliver := func(n int) []dbmq.ConsumerMessage {
		t.Helper()
		ms, err := c.Poll(bg, 200*time.Millisecond)
		require.NoError(t, err)
		require.Len(t, ms, n)
		return ms
	}
	first := pollBatch(t, c, 10)
	second := redeliver(10)

	tx := db.Begin()
	require.NoError(t, biz.record(tx, first[:5]...))
	require.NoError(t, c.CommitMessages(context.WithValue(bg, txKey{}, tx), first[:5]...))
	done := make(chan error, 1)
	go func() { done <- biz.inTx(db, c, second...) }()
	time.Sleep(200 * time.Millisecond) // 等待行锁
	require.NoError(t, tx.Commit().Error)
	require.Error(t, <-done, "前 5 条已处理")
	require.NoError(t, biz.inTx(db, c, first[5:8]...), "先投递的仍可继续提交")

	third := redeliver(2)
	require.NoError(t, biz.inTx(db, c, third...))
	require.Error(t, biz.inTx(db, c, first[8:]...), "已由后一次投递处理")
	send(t, p, "t", 5)
	require.NoError(t, biz.inTx(db, c, pollBatch(t, c, 5)...))
	(&handover{t: t, db: db, biz: biz}).finish(15, c)
}

// 同一分区的消息由多个 goroutine 并行处理时，较早的消息可能较晚提交，此时进度已越过它，但没有其他人处理过，必须成功
func TestCommit_InUserTransactionOutOfOrder(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	send(t, p, "t", 10)
	first := pollBatch(t, c, 10)
	require.NoError(t, biz.inTx(db, c, first[5:]...))
	require.NoError(t, biz.inTx(db, c, first[4]))
	send(t, p, "t", 10)
	second := pollBatch(t, c, 10)
	require.NoError(t, biz.inTx(db, c, second[5:]...))
	require.NoError(t, biz.inTx(db, c, first[:4]...))
	send(t, p, "t", 1)
	last, err := c.Poll(bg, readyTimeout)
	require.NoError(t, err)
	require.Len(t, last, 1)
	require.NoError(t, biz.inTx(db, c, second[:5]...))
	(&handover{t: t, db: db, biz: biz}).finish(21, c)
}

// 同上，但中间的提交生效而应答丢失，使用方原样重试而被拒绝。同一次投递的其余消息正由其他 goroutine 处理，仍须成功：
// 较早的不会再投递，拒绝即永久丢失
func TestCommit_InUserTransactionOutOfOrderRetried(t *testing.T) {
	t.Parallel()
	for name, polled := range map[string]bool{"已得知进度": true, "未得知进度": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			biz := newLedger(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 10)
			waitNumbered(t, db)
			ms := pollBatch(t, c, 10)
			require.NoError(t, biz.inTx(db, c, ms[5:8]...))
			if polled { // 未提交的消息等满 timeout 才重新投递，因此只会得知进度
				ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
				defer cancel()
				_, err := c.Poll(ctx, time.Minute)
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			for range 2 {
				require.Error(t, biz.inTx(db, c, ms[5:8]...), "上一个事务已提交")
			}
			require.NoError(t, biz.inTx(db, c, ms[8:]...))
			require.NoError(t, biz.inTx(db, c, ms[:5]...))
			(&handover{t: t, db: db, biz: biz}).finish(10, c)
		})
	}
}

// 较晚的已提交，较早的 COMMIT 报错而没有生效，重试时在同一个事务中分几次提交：须成功，否则它们不会再投递，永久丢失。
// 两次提交在同一毫秒内时，已提交过的分区的进度行没有任何改变，不能因此误以为上一个事务已生效
func TestCommit_InUserTransactionOutOfOrderRolledBack(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 3, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	errLost := errors.New("连接断开")
	const rounds = 20
	for range rounds {
		send(t, p, "t", 30)
		waitNumbered(t, db)
		ms := pollBatch(t, c, 30)
		early := ms[:25]
		require.NoError(t, biz.inTx(db, c, ms[25:]...))
		work := func(steps ...int) error {
			return db.Transaction(func(tx *gorm.DB) error {
				if err := biz.record(tx, early...); err != nil {
					return err
				}
				for _, n := range steps {
					if err := c.CommitMessages(context.WithValue(bg, txKey{}, tx), early[:n]...); err != nil {
						return err
					}
				}
				if len(steps) == 1 {
					return errLost
				}
				return nil
			})
		}
		require.ErrorIs(t, work(25), errLost)
		require.NoError(t, work(10, 25), "上一个事务没有生效")
	}
	(&handover{t: t, db: db, biz: biz}).finish(30*rounds, c)
}

// 一个事务处理攒了两次 Poll 的消息，并分几次提交：没有其他投递处理过，须成功
func TestCommit_InUserTransactionAccumulatedInSteps(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 2, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	const rounds = 20
	for range rounds {
		send(t, p, "t", 10)
		waitNumbered(t, db)
		first := pollBatch(t, c, 10)
		again := pollBatch(t, c, 10) // 重新投递的同一批
		one := lo.Filter(first, func(m dbmq.ConsumerMessage, _ int) bool { return m.Partition == 0 })
		all := append(slices.Clone(first), lo.Filter(again, func(m dbmq.ConsumerMessage, _ int) bool { return m.Partition == 1 })...)
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			ctx := context.WithValue(bg, txKey{}, tx)
			return errors.Join(biz.record(tx, first...), c.CommitMessages(ctx, one...), c.CommitMessages(ctx, all...))
		}))
	}
	(&handover{t: t, db: db, biz: biz}).finish(10*rounds, c)
}

// 同上，但较早的提交之前，分区已移走。较晚的若已回滚，则较早的不能提交，由新的持有者重新处理
func TestCommit_InUserTransactionOutOfOrderReassigned(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ polled, rolledBack, advanced bool }{
		"未得知进度":    {},
		"已得知进度":    {polled: true},
		"新的持有者已提交": {advanced: true},
		"较晚的已回滚":   {rolledBack: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 2, nil)
			h := &handover{t: t, db: db, biz: newLedger(t, db)}
			startCoordinator(t, db)
			c := h.join("c", 500*time.Millisecond)
			waitReady(t, c)
			p := newProducer(t, db)
			send(t, p, "t", 40)
			waitNumbered(t, db)
			total := int64(40)
			byPartition := lo.GroupBy(pollBatch(t, c, 40), func(m dbmq.ConsumerMessage) uint { return m.Partition })
			for _, ms := range byPartition {
				if tc.rolledBack {
					errBiz := errors.New("业务失败")
					require.ErrorIs(t, db.Transaction(func(tx *gorm.DB) error {
						if err := c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms[10:]...); err != nil {
							return err
						}
						return errBiz
					}), errBiz)
				} else {
					require.NoError(t, h.biz.inTx(db, c, ms[10:]...))
				}
			}
			if tc.polled {
				again, err := c.Poll(bg, 0)
				require.NoError(t, err)
				require.Empty(t, again)
			}
			fresh := h.join("fresh", 500*time.Millisecond)
			waitReady(t, fresh)
			waitAssigned(t, db, c, 1)
			if tc.advanced {
				send(t, p, "t", 40)
				total += 40
				require.NoError(t, h.biz.inTx(db, fresh, pollBatch(t, fresh, 20)...))
			}
			kept := assignment(t, db, "g", c.ID())
			for partition, ms := range byPartition {
				err := h.biz.inTx(db, c, ms[:10]...)
				if tc.rolledBack && !slices.Contains(kept, fmt.Sprintf("t/%d", partition)) {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
			}
			h.finish(total, c, fresh)
		})
	}
}

// 事务尚未结束就关闭消费者，并以相同的 ClientID 重新启动，代际可能不变：两者处理的同一批消息只能有一方提交成功
func TestCommit_InUserTransactionAcrossRestart(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 1, 10)
	tx := h.db.Begin()
	require.NoError(t, h.biz.record(tx, ms...))
	require.NoError(t, h.slow.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...))
	h.slow.Close()
	c := h.join("slow", 500*time.Millisecond)
	waitReady(t, c)
	again := pollBatch(t, c, 10)
	require.NoError(t, tx.Commit().Error)
	require.Error(t, h.biz.inTx(h.db, c, again...))
	h.finish(10, c)
}

// 业务表有唯一键时，处理原持有者已处理的消息会先于提交进度报错、回滚。新的持有者仍须得知进度已推进，否则会一直重新投递同一批，
// 该分区不再前进。其他分区一直有新消息时也是如此：此时 Poll 总是立即返回
func TestPoll_AdvancedWithoutCommit(t *testing.T) {
	t.Parallel()
	for _, busy := range []bool{false, true} {
		t.Run(fmt.Sprintf("其他分区有新消息=%v", busy), func(t *testing.T) {
			t.Parallel()
			h, ms := newHandover(t, 4, 20)
			require.NoError(t, h.db.Exec("CREATE TABLE orders (id BIGINT PRIMARY KEY)").Error)
			handle := func(c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
				return h.db.Transaction(func(tx *gorm.DB) error {
					for _, m := range ms {
						if err := tx.Exec("INSERT INTO orders VALUES (?)", m.ID).Error; err != nil {
							return err
						}
					}
					return c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...)
				})
			}
			fresh := h.join("fresh", 500*time.Millisecond)
			waitReady(t, fresh)
			first := poll(t, fresh)
			moved := partitionsOf(first)
			require.Len(t, moved, 2)
			err := handle(h.slow, ms)
			h.unaware()
			require.NoError(t, err)
			require.Error(t, handle(fresh, first))

			p := newProducer(t, h.db)
			stuck := first[0].Partition
			sendTo := func(partition uint) int64 {
				for i := 0; ; i++ {
					h := fnv.New64a()
					_, _ = fmt.Fprint(h, i)
					if uint(h.Sum64()%4) == partition {
						r, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: strconv.Itoa(i), Value: []byte("1")})
						require.NoError(t, err)
						require.Equal(t, partition, r.Partition)
						return r.Offset
					}
				}
			}
			last := sendTo(stuck)
			require.Eventually(t, func() bool {
				if busy {
					sendTo(lo.Without(lo.Keys(moved), stuck)[0])
				}
				if ms, _ := fresh.Poll(bg, 500*time.Millisecond); len(ms) > 0 {
					for _, batch := range lo.PartitionBy(ms, func(m dbmq.ConsumerMessage) uint { return m.Partition }) {
						_ = handle(fresh, batch)
					}
				}
				var n int64
				require.NoError(t, h.db.Raw("SELECT COUNT(*) FROM orders WHERE id = ?", last).Scan(&n).Error)
				return n == 1
			}, 10*time.Second, 10*time.Millisecond, "分区不再前进")
		})
	}
}

// 攒几次 Poll 的消息，去重后在一个事务中处理并提交：其中任何一次投递的消息已由其他投递处理过，都必须报错，不能只看最后一次投递
func TestCommit_InUserTransactionAccumulated(t *testing.T) {
	t.Parallel()
	accumulate := func(batches ...[]dbmq.ConsumerMessage) []dbmq.ConsumerMessage {
		return lo.UniqBy(slices.Concat(batches...), func(m dbmq.ConsumerMessage) int64 { return m.ID })
	}
	for name, commit := range map[string]func(h *handover, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error{
		"原持有者较晚提交": func(h *handover, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			return h.biz.inTx(h.db, c, ms...)
		},
		"原持有者较晚提交，只提交最后一条": func(h *handover, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			return h.db.Transaction(func(tx *gorm.DB) error {
				if err := h.biz.record(tx, ms...); err != nil {
					return err
				}
				return c.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[len(ms)-1])
			})
		},
		"原持有者较晚提交，确认最后一条后 CommitSync": func(h *handover, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			return h.db.Transaction(func(tx *gorm.DB) error {
				if err := h.biz.record(tx, ms...); err != nil {
					return err
				}
				c.Acknowledge(ms[len(ms)-1])
				return c.CommitSync(context.WithValue(bg, txKey{}, tx))
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, ms := newHandover(t, 2, 20)
			fresh := h.join("fresh", 500*time.Millisecond)
			waitReady(t, fresh)
			first := poll(t, fresh)
			require.NotEmpty(t, first)
			err := h.biz.inTx(h.db, h.slow, ms...)
			h.unaware()
			require.NoError(t, err)
			send(t, newProducer(t, h.db), "t", 10)
			var next []dbmq.ConsumerMessage
			require.Eventually(t, func() bool { next = poll(t, fresh); return len(next) > 0 && next[0].Seq > first[0].Seq }, readyTimeout, 10*time.Millisecond)
			require.Error(t, commit(h, fresh, accumulate(first, next)))
			var again []dbmq.ConsumerMessage // 可能多于 next：当时有的尚未编号
			require.Eventually(t, func() bool { again = poll(t, fresh); return len(again) >= len(next) }, readyTimeout, 10*time.Millisecond)
			require.Equal(t, next[0].ID, again[0].ID)
			require.NoError(t, commit(h, fresh, again), "只报错一次")
			h.finish(30, h.slow, fresh)
		})
	}
	t.Run("进度随后丢失一部分，只提交最后一条", func(t *testing.T) {
		t.Parallel()
		h, ms := newHandover(t, 2, 20)
		p := newPrimary(t, h.db)
		fresh := (&handover{t: t, db: p.db}).join("fresh", 500*time.Millisecond)
		waitReady(t, fresh)
		first := poll(t, fresh)
		require.Len(t, first, 10)
		err := h.biz.inTx(h.db, h.slow, ms...)
		h.unaware()
		require.NoError(t, err)
		send(t, newProducer(t, h.db), "t", 10)
		require.Eventually(t, func() bool { ms := poll(t, fresh); return len(ms) > 0 && ms[0].Seq > first[9].Seq }, readyTimeout, 10*time.Millisecond)
		// 主库切换丢失了 slow 的后一半提交
		require.NoError(t, h.db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ? WHERE `partition` = ?", first[4].Seq, first[0].Partition).Error)
		require.NoError(t, h.db.Exec("DELETE FROM biz WHERE id IN ?", lo.Map(first[5:], func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID })).Error)
		p.failover()
		var again []dbmq.ConsumerMessage
		require.Eventually(t, func() bool { again = poll(t, fresh); return len(again) > 0 && again[0].ID == first[5].ID }, readyTimeout, 10*time.Millisecond)
		commitLast := func(ms []dbmq.ConsumerMessage) error {
			return p.db.Transaction(func(tx *gorm.DB) error {
				if err := h.biz.record(tx, ms...); err != nil {
					return err
				}
				return fresh.CommitMessage(context.WithValue(bg, txKey{}, tx), ms[len(ms)-1])
			})
		}
		require.Error(t, commitLast(accumulate(first, again)), "前 5 条已由 slow 处理")
		require.Eventually(t, func() bool { again = poll(t, fresh); return len(again) > 0 }, readyTimeout, 10*time.Millisecond)
		require.Equal(t, first[5].ID, again[0].ID)
		require.NoError(t, commitLast(again), "只报错一次")
		h.slow.Close()
		(&handover{t: t, db: p.db, biz: h.biz}).finish(30, fresh)
	})
	t.Run("回滚后分别提交", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		createTopic(t, db, "t", 1, nil)
		biz := newLedger(t, db)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
		waitReady(t, c)
		p := newProducer(t, db)
		send(t, p, "t", 10)
		first := pollBatch(t, c, 10)
		send(t, p, "t", 10)
		second := pollBatch(t, c, 20)
		require.Error(t, db.Transaction(func(tx *gorm.DB) error {
			require.NoError(t, c.CommitMessages(context.WithValue(bg, txKey{}, tx), accumulate(first, second)...))
			return errors.New("业务失败")
		}))
		require.NoError(t, biz.inTx(db, c, second...))
		require.Empty(t, poll(t, c)) // 读到进度
		require.Error(t, biz.inTx(db, c, first...), "已由另一次投递处理")
		(&handover{t: t, db: db, biz: biz}).finish(20, c)
	})
	t.Run("同一消费者", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		createTopic(t, db, "t", 1, nil)
		biz := newLedger(t, db)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
		waitReady(t, c)
		p := newProducer(t, db)
		send(t, p, "t", 10)
		first, second := pollBatch(t, c, 10), pollBatch(t, c, 10)
		require.NoError(t, biz.inTx(db, c, second...))
		send(t, p, "t", 10)
		require.Error(t, biz.inTx(db, c, accumulate(first, pollBatch(t, c, 10))...), "first 已由另一次投递处理")

		// 没有被处理过的可以一起提交
		third := pollBatch(t, c, 10)
		require.NoError(t, biz.inTx(db, c, third[:5]...))
		require.NoError(t, biz.inTx(db, c, accumulate(third[5:], pollBatch(t, c, 5))...))
		(&handover{t: t, db: db, biz: biz}).finish(20, c)
	})
}

// 一次 Poll 的消息分几个事务处理，前一个没有生效时，后一个必须报错，否则前面的消息会被越过、永久丢失；重新提交前一批则可以成功
func TestCommit_InUserTransactionAfterFailure(t *testing.T) {
	t.Parallel()
	errBiz := errors.New("业务失败")
	for name, fail := range map[string]func(db *gorm.DB, biz ledger, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error{
		"提交进度时 ctx 到期": func(db *gorm.DB, biz ledger, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			return db.Transaction(func(tx *gorm.DB) error {
				ctx, cancel := context.WithCancel(context.WithValue(bg, txKey{}, tx))
				cancel()
				return c.CommitMessages(ctx, ms...)
			})
		},
		"锁等待超时": func(db *gorm.DB, biz ledger, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			other := db.Begin()
			defer other.Rollback()
			if err := other.Exec("UPDATE mq_consumer_group_progress SET metadata = 'x'").Error; err != nil {
				return nil
			}
			return db.Transaction(func(tx *gorm.DB) error {
				tx.Exec("SET SESSION innodb_lock_wait_timeout = 1")
				defer tx.Exec("SET SESSION innodb_lock_wait_timeout = DEFAULT")
				return c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...)
			})
		},
		"提交进度后业务失败": func(db *gorm.DB, biz ledger, c *dbmq.Consumer, ms []dbmq.ConsumerMessage) error {
			return db.Transaction(func(tx *gorm.DB) error {
				if err := c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...); err != nil {
					return nil
				}
				return errBiz
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			biz := newLedger(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
			waitReady(t, c)
			p := newProducer(t, db)
			send(t, p, "t", 10)
			ms := pollBatch(t, c, 10)
			require.Error(t, fail(db, biz, c, ms[:5]))
			require.NoError(t, biz.inTx(db, c, ms[:5]...), "没有生效的一批可以重新提交")
			require.NoError(t, biz.inTx(db, c, ms[5:]...))

			send(t, p, "t", 10)
			ms = pollBatch(t, c, 10)
			require.Error(t, fail(db, biz, c, ms[:5]))
			require.Error(t, biz.inTx(db, c, ms[5:]...), "会越过前面的 5 条")
			(&handover{t: t, db: db, biz: biz}).finish(20, c)
		})
	}
}

// 一个事务中多次 Poll 并提交进度：事务结束之前不得再次投递其中的消息，否则提交会因消息已处理过而报错，每个事务都回滚
func TestPoll_NotRedeliveredDuringTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	biz := newLedger(t, db)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	total := 0
	for range 5 {
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			ctx := context.WithValue(bg, txKey{}, tx)
			for range 6 {
				send(t, p, "t", 2)
				total += 2
				ms, err := c.Poll(ctx, pollWait)
				require.NoError(t, err)
				if err := biz.record(tx, ms...); err != nil {
					return err
				}
				if err := c.CommitMessages(ctx, ms...); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	h := &handover{t: t, db: db, biz: biz}
	h.finish(int64(total), c)

	// 事务回滚后重新投递
	send(t, p, "t", 5)
	ms := pollBatch(t, c, 5)
	tx := db.Begin()
	require.NoError(t, c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...))
	require.Empty(t, poll(t, c))
	require.Empty(t, poll(t, c))
	require.NoError(t, tx.Rollback().Error)
	h.finish(int64(total)+5, c)
}

// 业务事务的 ctx 已到期，而其中不带 ctx 的语句仍在执行时，不得妨碍 Poll 收取其他分区的消息。
// Go 1.26 及更早的版本中，此时对该事务的任何调用都会阻塞到语句结束
func TestPoll_NotBlockedByExpiredTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	const partitions = 60
	createTopic(t, db, "a", partitions, nil)
	createTopic(t, db, "b", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "a", "b")
	waitReady(t, c)
	p := newProducer(t, db)
	send(t, p, "a", partitions)
	first := pollBatch(t, c, partitions)

	pool, err := db.DB()
	require.NoError(t, err)
	txCtx, cancel := context.WithTimeout(bg, 3*time.Second)
	defer cancel()
	tx, err := pool.BeginTx(txCtx, nil)
	require.NoError(t, err)
	gormTx, err := gorm.Open(mysql.New(mysql.Config{Conn: tx}), &gorm.Config{})
	require.NoError(t, err)
	for _, m := range first {
		require.NoError(t, c.CommitMessage(context.WithValue(bg, txKey{}, gormTx), m))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = tx.Exec("DO SLEEP(8)")
	}()
	<-txCtx.Done()
	time.Sleep(200 * time.Millisecond)

	ids := send(t, p, "b", 1)
	assignAll(t, db)
	start := time.Now()
	ms, err := c.Poll(bg, time.Second)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 4*time.Second)
	require.Contains(t, lo.Map(ms, func(m dbmq.ConsumerMessage, _ int) int64 { return m.ID }), ids[0])
	<-done
	require.Eventually(t, func() bool { // 事务已回滚
		ms, err := c.Poll(bg, pollWait)
		return err == nil && slices.ContainsFunc(ms, func(m dbmq.ConsumerMessage) bool { return m.ID == first[0].ID })
	}, readyTimeout, 10*time.Millisecond)
}

// 分区移走后又回来，本实例没有察觉，中间的持有者提交过，随后用 SQL 改小进度：改小之前投递的消息不能再提交，否则会越过需要重新处理的
func TestRewind_AfterMissedOwner(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 2, 20)
	require.NoError(t, h.biz.inTx(h.db, h.slow, ms...))
	send(t, newProducer(t, h.db), "t", 20)
	pending := pollBatch(t, h.slow, 20)
	h.nextBeat()

	mid := h.join("mid", 300*time.Millisecond)
	waitReady(t, mid)
	moved := poll(t, mid)
	require.NotEmpty(t, moved)
	require.NoError(t, h.biz.inTx(h.db, mid, moved[0]))
	mid.Close()
	require.Eventually(t, func() bool { return len(assignment(t, h.db, "g", "slow")) == 2 }, 10*time.Second, 10*time.Millisecond)
	inPartition := func(m dbmq.ConsumerMessage, _ int) bool { return m.Partition == moved[0].Partition }
	first := lo.Filter(ms, inPartition)[0]
	require.NoError(t, h.db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ? WHERE `partition` = ?", first.Seq, first.Partition).Error)
	h.unaware()
	h.nextBeat()
	require.Eventually(t, func() bool {
		ms, err := h.slow.Poll(bg, pollWait)
		return err == nil && lo.ContainsBy(ms, func(m dbmq.ConsumerMessage) bool {
			return m.Partition == first.Partition && m.Seq > first.Seq && m.Seq < pending[0].Seq
		})
	}, readyTimeout, 10*time.Millisecond, "从改小后的位置重新投递")
	require.Error(t, h.db.Transaction(func(tx *gorm.DB) error {
		return h.slow.CommitMessages(context.WithValue(bg, txKey{}, tx), lo.Filter(pending, inPartition)...)
	}))
}

// 使用方确认时可能用重新构造的消息（如经其他结构转交），由此写入的进度也是自己的，不得当作由其他消费者处理过
func TestCommit_InUserTransactionAfterReconstructed(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g"}, "t")
	waitReady(t, c)
	p := newProducer(t, db)
	rebuild := func(ms []dbmq.ConsumerMessage) []dbmq.ConsumerMessage {
		return lo.Map(ms, func(m dbmq.ConsumerMessage, _ int) dbmq.ConsumerMessage {
			return dbmq.ConsumerMessage{Topic: m.Topic, Partition: m.Partition, Seq: m.Seq, ID: m.ID}
		})
	}
	inTx := func(ms []dbmq.ConsumerMessage) error {
		return db.Transaction(func(tx *gorm.DB) error { return c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...) })
	}
	for name, commit := range map[string]func([]dbmq.ConsumerMessage) error{
		"事务外": func(ms []dbmq.ConsumerMessage) error { return c.CommitMessages(bg, ms...) },
		"事务中": inTx,
		"确认后提交": func(ms []dbmq.ConsumerMessage) error {
			c.Acknowledge(ms...)
			return c.CommitSync(bg)
		},
	} {
		send(t, p, "t", 3)
		require.NoError(t, commit(rebuild(pollBatch(t, c, 3))), name)
		send(t, p, "t", 3)
		require.NoError(t, inTx(pollBatch(t, c, 3)), name)
	}
}

// 在业务事务中用 Acknowledge 加 CommitSync 提交，而其中有确认因分区移走、主库切换被忽略时必须报错，否则业务随事务提交，消息又会重新投递
func TestCommit_InUserTransactionAckDropped(t *testing.T) {
	t.Parallel()
	inTx := func(h *handover, c *dbmq.Consumer, between func(), ms []dbmq.ConsumerMessage) error {
		return h.db.Transaction(func(tx *gorm.DB) error {
			if err := h.biz.record(tx, ms...); err != nil {
				return err
			}
			c.Acknowledge(ms...)
			between()
			return c.CommitSync(context.WithValue(bg, txKey{}, tx))
		})
	}
	for _, acknowledged := range []bool{false, true} {
		t.Run(fmt.Sprintf("分区移走/已确认=%v", acknowledged), func(t *testing.T) {
			t.Parallel()
			h, ms := newHandover(t, 2, 20)
			fresh := h.join("fresh", 500*time.Millisecond)
			waitReady(t, fresh)
			aware := func() { h.nextBeat(); h.nextBeat() }
			between := aware
			if !acknowledged {
				aware()
				between = func() {}
			}
			require.Error(t, inTx(h, h.slow, between, ms))
			require.NoError(t, inTx(h, h.slow, func() {}, pollBatch(t, h.slow, 10)), "只报错一次")
			h.finish(20, fresh)
		})
	}
	t.Run("事务之外提交已移走的分区", func(t *testing.T) { // 按约定忽略并返回 nil，与之后处理的消息无关
		t.Parallel()
		h, ms := newHandover(t, 2, 20)
		fresh := h.join("fresh", 500*time.Millisecond)
		waitReady(t, fresh)
		h.nextBeat()
		h.nextBeat()
		require.NoError(t, h.slow.CommitMessages(bg, ms...))
		send(t, newProducer(t, h.db), "t", 20)
		var next []dbmq.ConsumerMessage
		require.Eventually(t, func() bool { next = poll(t, h.slow); return len(next) > 0 }, readyTimeout, 10*time.Millisecond)
		require.NoError(t, inTx(h, h.slow, func() {}, next))
	})
	t.Run("主库切换", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		createTopic(t, db, "t", 1, nil)
		biz, p := newLedger(t, db), newPrimary(t, db)
		startCoordinator(t, db)
		c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{p.db}, GroupID: "g"}, "t")
		waitReady(t, c)
		send(t, newProducer(t, db), "t", 10)
		h := &handover{t: t, db: p.db, biz: biz}
		require.Error(t, inTx(h, c, func() {
			p.failover()
			waitAssigned(t, db, c, 1) // 由心跳先发现
		}, pollBatch(t, c, 10)))
		require.NoError(t, inTx(h, c, func() {}, pollBatch(t, c, 10)))
		h.finish(10, c)
	})
}

// 在业务事务中提交后、下一次 Poll 之前，分区移走又回来，其间没有其他消费者处理过消息：之后的提交不得误报
func TestCommit_InUserTransactionAfterReturn(t *testing.T) {
	t.Parallel()
	h, ms := newHandover(t, 2, 20)
	require.NoError(t, h.biz.inTx(h.db, h.slow, ms...))
	fresh := h.join("fresh", 300*time.Millisecond)
	waitAssigned(t, h.db, h.slow, 1)
	fresh.Close()
	waitAssigned(t, h.db, h.slow, 2)
	send(t, newProducer(t, h.db), "t", 20)
	got := 0
	require.Eventually(t, func() bool {
		if ms := poll(t, h.slow); len(ms) > 0 {
			got += len(ms)
			require.NoError(t, h.biz.inTx(h.db, h.slow, ms...))
		}
		return got == 20
	}, readyTimeout, 10*time.Millisecond)
	h.finish(40)
}

// COMMIT 已生效而应答丢失（如连接恰好断开）时，使用方会以为失败而重试同一批：须报错，使重试的事务回滚，否则业务重复执行。
// 确实已回滚的，重试须成功
func TestCommit_InUserTransactionRetried(t *testing.T) {
	t.Parallel()
	byMessages := func(c *dbmq.Consumer, ctx context.Context, ms []dbmq.ConsumerMessage) error {
		return c.CommitMessages(ctx, ms...)
	}
	for name, tc := range map[string]struct {
		partitions int
		commit     func(c *dbmq.Consumer, ctx context.Context, ms []dbmq.ConsumerMessage) error
		poll       bool // 重试之前先 Poll，此时消费者已得知进度
		auto       bool // 自动提交模式
	}{
		"立即重试":            {1, byMessages, false, false},
		"Poll 后重试":        {1, byMessages, true, false},
		"多个分区":            {3, byMessages, false, false},
		"自动提交模式":          {1, byMessages, false, true},
		"自动提交模式，Poll 后重试": {3, byMessages, true, true},
		"CommitSync": {1, func(c *dbmq.Consumer, ctx context.Context, ms []dbmq.ConsumerMessage) error {
			c.Acknowledge(ms...)
			return c.CommitSync(ctx)
		}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", tc.partitions, nil)
			biz := newLedger(t, db)
			startCoordinator(t, db)
			c := startConsumer(t, dbmq.ConsumerConfig{DB: dbOrTx{db}, GroupID: "g", EnableAutoCommit: tc.auto}, "t")
			waitReady(t, c)
			send(t, newProducer(t, db), "t", 12)
			waitNumbered(t, db)
			ms := pollBatch(t, c, 12)
			errBiz := errors.New("业务失败")
			work := func(fail error) error {
				return db.Transaction(func(tx *gorm.DB) error {
					if err := biz.record(tx, ms...); err != nil {
						return err
					}
					for range 2 { // 同一事务中可以重复提交
						if err := tc.commit(c, context.WithValue(bg, txKey{}, tx), ms); err != nil {
							return err
						}
					}
					return fail
				})
			}
			require.ErrorIs(t, work(errBiz), errBiz)
			require.NoError(t, work(nil), "已回滚的可以重试")
			if tc.poll {
				again, err := c.Poll(bg, 0)
				require.NoError(t, err)
				require.Empty(t, again)
			}
			assert.Error(t, work(nil), "上一个事务已提交，重试的应当回滚")
			(&handover{t: t, db: db, biz: biz}).finish(12, c)
			again, err := c.Poll(bg, pollWait)
			require.NoError(t, err)
			assert.Empty(t, again)
		})
	}
}
