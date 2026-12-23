//go:build integration

package regression

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// 长事务（如备份）期间，同一事务中先后发送的消息不得乱序，无论提交发生在编号过程中的哪一刻。
func TestSequencer_PurgeLagKeepsOrder(t *testing.T) {
	t.Parallel()
	for name, uncommitted := range map[string]int{
		"few-uncommitted":  0,
		"many-uncommitted": 25_000, // 待编号的批次多到需要分页
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 1, nil)
			blockPurge(t, db, 200_000)
			if uncommitted > 0 {
				open := db.Begin()
				require.NoError(t, open.Error)
				defer open.Rollback()
				require.NoError(t, open.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id)"+
					" SELECT 'other', 0, 0, 0 FROM digits a, digits b, digits c, digits d, digits e LIMIT ?", uncommitted).Error)
			}

			ctx, stop := context.WithCancel(bg)
			defer stop()
			var sequencers, writers sync.WaitGroup
			for range 2 {
				repo := messagerepo.New(openDB(t, dbName(t, db)))
				sequencers.Go(func() {
					for ctx.Err() == nil {
						if _, err := repo.AssignSeqs(ctx, 2000); err != nil && ctx.Err() == nil {
							t.Error(err)
							return
						}
					}
				})
			}
			const perTx = 5
			sent := make([]int, 20)
			deadline := time.Now().Add(8 * time.Second)
			writerDB := openDB(t, dbName(t, db))
			for w := range sent {
				writers.Go(func() {
					for time.Now().Before(deadline) {
						err := writerDB.Transaction(func(tx *gorm.DB) error {
							p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
							for i := 0; i < perTx && err == nil; i++ {
								_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: strconv.Itoa(w), Value: fmt.Appendf(nil, "%d", sent[w]+i)})
								time.Sleep(3 * time.Millisecond)
							}
							return err
						})
						if err != nil {
							t.Error(err)
							return
						}
						sent[w] += perTx
					}
				})
			}
			writers.Wait()
			total := 0
			for _, n := range sent {
				total += n
			}
			require.Eventually(t, func() bool {
				var pending int64
				err := db.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE topic = 't' AND last_seq IS NULL").Scan(&pending).Error
				return err == nil && pending == 0
			}, 20*time.Second, 50*time.Millisecond)
			stop()
			sequencers.Wait()

			next, received, disorder := map[string]int{}, 0, 0
			for after := int64(0); ; {
				ms, err := messagerepo.New(db).Fetch(bg, "t", 0, after, 1000)
				require.NoError(t, err)
				if len(ms) == 0 {
					break
				}
				for _, m := range ms {
					n, err := strconv.Atoi(string(m.Body))
					require.NoError(t, err)
					if n != next[m.MessageKey] {
						disorder++
					}
					next[m.MessageKey] = n + 1
				}
				received += len(ms)
				after = ms[len(ms)-1].Seq
			}
			assert.Equal(t, total, received)
			assert.Zero(t, disorder, "共 %d 条消息", total)
		})
	}
}

// 在使用方的事务中发送时 ctx 到期，已执行的写入须撤销：使用方仍可能提交该事务，
// 残留的消息没有批次，永远不会被消费和清理。
func TestProducer_ContextExpiredInUserTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var expire func()
	require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:expire", func(*gorm.DB) {
		if expire != nil {
			expire()
		}
	}))
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		p := newProducer(t, tx)
		if _, err := p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("1")}); err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(bg)
		expire = cancel // 消息写入后、批次写入前到期
		_, err := p.Send(ctx, dbmq.ProducerMessage{Topic: "t", Value: []byte("2")})
		expire = nil
		require.ErrorIs(t, err, context.Canceled)
		_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte("3")})
		return err
	}))
	assert.EqualValues(t, 2, messagesIn(t, db, "t", 0))
	assignAll(t, db)
	ms, err := messagerepo.New(db).Fetch(bg, "t", 0, 0, 10)
	require.NoError(t, err)
	require.Len(t, ms, 2)
	assert.Equal(t, []string{"1", "3"}, []string{string(ms[0].Body), string(ms[1].Body)})
}

// 消息表较小时，清理不得等待其他未提交的发送，也不得因此阻塞编号。
func TestCleanup_SmallTableNotBlocked(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "old", 1, nil)
	createTopic(t, db, "other", 1, nil)
	repo := messagerepo.New(db)
	for range 30 {
		require.NoError(t, repo.CreateBatch(bg, messagesOf("old", 100)))
	}
	assignAll(t, db)
	require.NoError(t, db.Exec("ANALYZE TABLE mq_messages, mq_message_batches").Error)

	tx := db.Begin()
	require.NoError(t, tx.Error)
	defer tx.Rollback()
	send(t, newProducer(t, tx), "other", 1)
	ctx, cancel := context.WithTimeout(bg, 5*time.Second)
	defer cancel()
	n, err := repo.DeleteExpired(ctx, "old", 0, math.MaxInt64, time.Now().Add(time.Hour), 1000)
	require.NoError(t, err)
	assert.EqualValues(t, 1000, n)
	assert.EqualValues(t, 2000, messagesIn(t, db, "old", 0))
}

// 某个 Topic 积压大量过期消息时，其他 Topic 也须及时得到清理。
func TestCleanup_TopicsTakeTurns(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "a", 1, nil)
	createTopic(t, db, "b", 1, nil)
	repo := messagerepo.New(db)
	for range 40 {
		require.NoError(t, repo.CreateBatch(bg, messagesOf("a", 1000)))
	}
	require.NoError(t, repo.CreateBatch(bg, messagesOf("b", 10)))
	assignAll(t, db)
	backdate(t, db, 8)

	done := make(chan error, 1)
	go func() { done <- newCoordinator(db).CleanupExpiredMessages(bg) }()
	require.Eventually(t, func() bool { return messagesIn(t, db, "b", 0) == 0 }, 30*time.Second, 10*time.Millisecond)
	assert.Positive(t, messagesIn(t, db, "a", 0), "b 须等 a 全部清理完")
	require.NoError(t, <-done)
	assert.Zero(t, messagesIn(t, db, "a", 0))
}

func messagesOf(topic string, n int) []*message.Message {
	ms := make([]*message.Message, n)
	for i := range ms {
		ms[i] = &message.Message{Topic: topic, Body: []byte("1")}
	}
	return ms
}
