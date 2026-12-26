//go:build integration

package regression

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// parallel 同一次投递的 10 条消息由两个 goroutine 并行处理：较晚的 ms[5:] 先在业务事务中提交，较早的 ms[:5] 仍在处理。
// 较早的不会再投递，因此只要较晚的没有丢失，它们就必须能提交；丢失了则会重新投递，再提交就会重复执行
type parallel struct {
	handover
	p     primary
	c     *dbmq.Consumer
	ms    []dbmq.ConsumerMessage
	start int64 // 处理之前的进度
}

func newParallel(t *testing.T, heartbeat time.Duration) *parallel {
	t.Helper()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	s := &parallel{p: newPrimary(t, db)}
	s.handover = handover{t: t, db: s.p.db, biz: newLedger(t, db)}
	startCoordinator(t, db)
	s.c = s.join("c", heartbeat)
	waitReady(t, s.c)
	send(t, newProducer(t, db), "t", 10)
	waitNumbered(t, db)
	s.ms = pollBatch(t, s.c, 10)
	s.start = committed(t, db, "g", "t", 0)
	return s
}

// learn 使 c 得知已提交的进度，不会重新投递
func (s *parallel) learn() {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	_, err := s.c.Poll(ctx, time.Minute)
	require.ErrorIs(s.t, err, context.DeadlineExceeded)
}

// revoke 使唯一的分区移到新的消费者，并等待 c 得知。handBack 使它移回
func (s *parallel) revoke() (fresh *dbmq.Consumer, handBack func()) {
	s.t.Helper()
	fresh = s.join("fresh", 300*time.Millisecond)
	require.NoError(s.t, s.db.Exec("INSERT INTO mq_manual_partition_assignments (group_id, consumer_id_pattern, topic, `partition`) VALUES ('g', 'fresh', 't', 0)").Error)
	waitAssigned(s.t, s.db, s.c, 0)
	waitReady(s.t, fresh)
	return fresh, func() {
		s.t.Helper()
		fresh.Close()
		require.NoError(s.t, s.db.Exec("DELETE FROM mq_manual_partition_assignments").Error)
		waitAssigned(s.t, s.db, s.c, 1)
	}
}

// 较早的提交之前，主库发生了切换。能否提交只取决于较晚的事务有没有丢失，与是否已得知切换、分区是否已移走无关
func TestCommit_InUserTransactionOutOfOrderFailover(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ lost, noticed, revoked, advanced, unconfirmed bool }{
		"计划内切换":        {noticed: true},
		"计划内切换尚未得知":    {},
		"同上且不知较晚的结果":   {unconfirmed: true},
		"计划内切换后又提交了新的": {noticed: true, advanced: true},
		"计划内切换前已移走":    {noticed: true, revoked: true},
		"丢失了较晚的":       {lost: true, noticed: true},
		"丢失了较晚的尚未得知":   {lost: true},
		"丢失了较晚的而已移走":   {lost: true, noticed: true, revoked: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			heartbeat := 5 * time.Second
			if tc.noticed || tc.revoked {
				heartbeat = 300 * time.Millisecond
			}
			s := newParallel(t, heartbeat)
			require.NoError(t, s.biz.inTx(s.db, s.c, s.ms[5:]...))
			if !tc.unconfirmed {
				s.learn()
			}
			owner := s.c
			if tc.revoked {
				owner, _ = s.revoke()
			}
			if tc.lost {
				require.NoError(t, s.db.Exec("DELETE FROM biz").Error)
				require.NoError(t, s.db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?, last_delivery = 0", s.start).Error)
			}
			s.p.failover()
			if tc.noticed {
				time.Sleep(time.Second)
			}
			total := int64(10)
			if tc.advanced {
				send(t, newProducer(t, s.db), "t", 5)
				waitNumbered(t, s.db)
				require.NoError(t, s.biz.inTx(s.db, s.c, pollBatch(t, s.c, 5)...))
				total += 5
			}
			err := s.biz.inTx(s.db, s.c, s.ms[:5]...)
			if tc.lost {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			s.finish(total, owner)
		})
	}
}

// 分区移走期间用 SQL 改小了进度以重新消费，再移回：改小之前投递的不能再提交，否则会越过重新投递的
func TestCommit_InUserTransactionOutOfOrderRewound(t *testing.T) {
	t.Parallel()
	s := newParallel(t, 300*time.Millisecond)
	require.NoError(t, s.biz.inTx(s.db, s.c, s.ms[5:]...))
	s.learn()
	_, handBack := s.revoke()
	require.NoError(t, s.db.Exec("DELETE FROM biz").Error)
	require.NoError(t, s.db.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = ?", s.start).Error)
	handBack()
	require.Error(t, s.biz.inTx(s.db, s.c, s.ms[:5]...))
	s.finish(10, s.c)
}

// 较晚的事务持续到分区移走之后才结束，移走时读到的进度不包含它。分区又移回的，还可能已处理了其后的消息
func TestCommit_InUserTransactionOutOfOrderOpen(t *testing.T) {
	t.Parallel()
	for name, returned := range map[string]bool{"移走": false, "移走又移回": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newParallel(t, 300*time.Millisecond)
			tx := s.db.Begin()
			defer tx.Rollback()
			require.NoError(t, s.biz.record(tx, s.ms[5:]...))
			require.NoError(t, s.c.CommitMessages(context.WithValue(bg, txKey{}, tx), s.ms[5:]...))
			owner, handBack := s.revoke()
			total := int64(10)
			if returned {
				handBack()
				owner = s.c
			}
			require.NoError(t, tx.Commit().Error)
			if returned {
				_, err := s.c.Poll(bg, 100*time.Millisecond) // 得知进度
				require.NoError(t, err)
				send(t, newProducer(t, s.db), "t", 5)
				waitNumbered(t, s.db)
				require.NoError(t, s.biz.inTx(s.db, s.c, pollBatch(t, s.c, 5)...))
				total += 5
			}
			require.NoError(t, s.biz.inTx(s.db, s.c, s.ms[:5]...))
			s.finish(total, owner)
		})
	}
}

// hold 在业务事务中提交 ms，停在写入进度之前（如等待行锁）。resume 使它继续并结束事务，返回提交的结果
func (s *parallel) hold(ms ...dbmq.ConsumerMessage) (resume func() error) {
	s.t.Helper()
	raw, err := s.db.Config.ConnPool.(primaryPool).ConnPool.(*sql.DB).BeginTx(bg, nil)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = raw.Rollback() })
	held := &heldTx{primaryPool: primaryPool{raw, s.p.id}, reached: make(chan struct{}), resume: make(chan struct{})}
	tx, err := gorm.Open(mysql.New(mysql.Config{Conn: held, SkipInitializeWithVersion: true}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent), SkipDefaultTransaction: true})
	require.NoError(s.t, err)
	result := make(chan error, 1)
	go func() {
		if err := s.biz.record(tx, ms...); err != nil {
			result <- err
			return
		}
		result <- s.c.CommitMessages(context.WithValue(bg, txKey{}, tx), ms...)
	}()
	<-held.reached
	return func() error {
		close(held.resume)
		if err := <-result; err != nil {
			_ = raw.Rollback()
			return err
		}
		return raw.Commit()
	}
}

// 代际增加而分区没有移走，如有成员启动或停止。较早的取得代际之后、写入之前，较晚的已用新的代际提交，仍须成功
func TestCommit_InUserTransactionGenerationIncreased(t *testing.T) {
	t.Parallel()
	s := newParallel(t, 300*time.Millisecond)
	createTopic(t, s.db, "other", 1, nil)
	resume := s.hold(s.ms[:5]...)
	generation := func() (g uint) {
		require.NoError(t, s.db.Raw("SELECT generation_id FROM mq_consumer_heartbeats WHERE consumer_id = 'c'").Scan(&g).Error)
		return g
	}
	before := generation()
	waitReady(t, startConsumer(t, dbmq.ConsumerConfig{DB: s.db, GroupID: "g"}, "other"))
	require.Greater(t, generation(), before)
	waitAssigned(t, s.db, s.c, 1)
	require.NoError(t, s.biz.inTx(s.db, s.c, s.ms[5:]...))
	require.NoError(t, resume())
	s.finish(10, s.c)
}

// 较早的等待行锁期间，较晚的先提交，其后的一次投递也已提交，数据库中只剩后者的标识：较早的仍须成功
func TestCommit_InUserTransactionOutOfOrderOvertaken(t *testing.T) {
	t.Parallel()
	s := newParallel(t, 300*time.Millisecond)
	resume := s.hold(s.ms[:5]...)
	require.NoError(t, s.biz.inTx(s.db, s.c, s.ms[5:]...))
	s.learn()
	send(t, newProducer(t, s.db), "t", 5)
	waitNumbered(t, s.db)
	require.NoError(t, s.biz.inTx(s.db, s.c, pollBatch(t, s.c, 5)...))
	require.NoError(t, resume())
	s.finish(15, s.c)
}

// heldTx 在第一条访问消费进度的语句执行之前等待
type heldTx struct {
	primaryPool
	reached, resume chan struct{}
	passed          bool
}

func (h *heldTx) hold(query string) {
	if !h.passed && strings.Contains(query, "mq_consumer_group_progress") {
		h.passed = true
		close(h.reached)
		<-h.resume
	}
}

func (h *heldTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	h.hold(query)
	return h.primaryPool.ExecContext(ctx, query, args...)
}

func (h *heldTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	h.hold(query)
	return h.primaryPool.QueryContext(ctx, query, args...)
}

func (h *heldTx) Commit() error   { return h.ConnPool.(*sql.Tx).Commit() }
func (h *heldTx) Rollback() error { return h.ConnPool.(*sql.Tx).Rollback() }
