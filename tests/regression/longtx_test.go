//go:build integration

package regression

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// blockPurge 开启一个持有快照并有未提交写入的长事务，期间编号 rows 个批次，使 idx_last_seq 累积无法 purge 的旧条目
func blockPurge(t *testing.T, db *gorm.DB, rows int) {
	t.Helper()
	require.NoError(t, db.Exec("CREATE TABLE long_tx (id INT PRIMARY KEY)").Error)
	require.NoError(t, db.Exec("CREATE TABLE digits (i INT PRIMARY KEY)").Error)
	require.NoError(t, db.Exec("INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)").Error)
	tx := db.Begin()
	require.NoError(t, tx.Error)
	t.Cleanup(func() { tx.Rollback() })
	var n int64
	require.NoError(t, tx.Raw("SELECT COUNT(*) FROM mq_message_batches").Scan(&n).Error)
	require.NoError(t, tx.Exec("INSERT INTO long_tx VALUES (1)").Error)

	const perTx = 10_000 // 分批提交：大事务写 binlog 时，整个 MySQL 的提交都会停顿数秒，干扰并行的其他用例
	for ; rows > 0; rows -= perTx {
		var last int64
		require.NoError(t, db.Raw("SELECT COALESCE(MAX(id), 0) FROM mq_message_batches").Scan(&last).Error)
		require.NoError(t, db.Exec("INSERT INTO mq_message_batches (topic, `partition`, first_id, last_id) "+
			"SELECT 'filler', 0, 0, 0 FROM digits a, digits b, digits c, digits d LIMIT ?", min(rows, perTx)).Error)
		require.NoError(t, db.Exec("UPDATE mq_message_batches SET last_seq = 0 WHERE id > ?", last).Error)
	}
}

// 备份、长报表等长事务期间，编号与新消息检查不得随写入量变慢；
// 变慢后的替代路径仍须按提交先后编号，且不受未提交的批次阻塞。
func TestSequencer_LongTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	blockPurge(t, db, 200_000)

	fastest := func(fn func()) time.Duration {
		best := time.Hour
		for range 5 {
			start := time.Now()
			fn()
			best = min(best, time.Since(start))
		}
		return best
	}
	repo := messagerepo.New(db)
	base := fastest(func() { require.NoError(t, db.Exec("DO 1").Error) })
	assert.Less(t, fastest(func() {
		n, err := repo.AssignSeqs(bg, 1000)
		require.NoError(t, err)
		require.Zero(t, n)
	}), 40*time.Millisecond+6*base, "编号器空查")
	assert.Less(t, fastest(func() {
		ms, _, err := repo.FetchBatch(bg, "", []message.FetchRequest{{Topic: "filler", Partition: 0, AfterSeq: math.MaxInt64 - 1, Limit: 100}})
		require.NoError(t, err)
		require.Empty(t, ms)
	}), 30*time.Millisecond+2*base, "新消息检查")

	// 未提交的批次多于单次编号上限时，其后已提交的批次仍须编号
	p := newProducer(t, db)
	blocker := db.Begin()
	require.NoError(t, blocker.Error)
	defer blocker.Rollback()
	uncommitted := newProducer(t, blocker)
	for range 25 {
		send(t, uncommitted, "t", 1)
	}
	send(t, p, "t", 3)
	n, err := repo.AssignSeqs(bg, 10)
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	require.NoError(t, blocker.Commit().Error)

	// 每个生产者依次提交，提交耗时随机；读到的顺序须与各自的提交顺序一致
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	var workers sync.WaitGroup
	for range 2 {
		repo := messagerepo.New(db)
		workers.Go(func() {
			for ctx.Err() == nil {
				if _, err := repo.AssignSeqs(bg, 7); err != nil {
					t.Errorf("AssignSeqs: %v", err)
					return
				}
			}
		})
	}
	const producers, each = 5, 60
	var senders sync.WaitGroup
	for w := range producers {
		senders.Go(func() {
			for i := range each {
				err := db.Transaction(func(tx *gorm.DB) error {
					p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
					if err != nil {
						return err
					}
					_, err = p.Send(bg, dbmq.ProducerMessage{Topic: "t", Key: fmt.Sprint(w), Value: fmt.Append(nil, i)})
					if i%5 == w {
						time.Sleep(30 * time.Millisecond)
					}
					return err
				})
				if err != nil {
					t.Errorf("Send: %v", err)
				}
			}
		})
	}
	next, last := map[string]int{}, seqsOf(t, db, "t", 0)
	after, got := last[len(last)-1], 0
	var pending []*message.Message
	for deadline := time.Now().Add(60 * time.Second); got < producers*each && time.Now().Before(deadline); {
		ms, err := fetchFrom(bg, repo, "t", 0, after, 100)
		require.NoError(t, err)
		for _, m := range ms {
			after = m.Seq
			if m.MessageKey == "" {
				pending = append(pending, m) // 上面 blocker 中的消息
				continue
			}
			require.Equal(t, fmt.Sprint(next[m.MessageKey]), string(m.Body), "生产者 %s 的消息乱序或被越过", m.MessageKey)
			next[m.MessageKey]++
			got++
		}
	}
	senders.Wait()
	assert.Equal(t, producers*each, got)
	assert.LessOrEqual(t, len(pending), 25)
	cancel()
	workers.Wait()
}

// 删除消费组后，恢复连接的旧消费者可能以旧代际写回进度。新一代消费者的提交不得因此被忽略。
func TestGroup_DeletedThenStaleCommit(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	groups, progress := consumergrouprepo.New(db), consumerprogressrepo.New(db)
	p := types.PartitionInfo{Topic: "t", Partition: 0}
	var stale uint
	for range 7 {
		var err error
		stale, err = groups.IncrementGenerationID(bg, "g")
		require.NoError(t, err)
	}
	require.NoError(t, groups.Delete(bg, "g"))
	require.NoError(t, commitAt(bg, progress, "g", 7, p, 10)) // 升级前的代际从 1 开始计数
	fresh, err := groups.IncrementGenerationID(bg, "g")
	require.NoError(t, err)
	require.NoError(t, commitAt(bg, progress, "g", fresh, p, 20))
	var seq int64
	require.NoError(t, db.Raw("SELECT last_consumed_seq FROM mq_consumer_group_progress WHERE group_id = 'g'").Scan(&seq).Error)
	assert.EqualValues(t, 20, seq)
	next, err := groups.IncrementGenerationID(bg, "g")
	require.NoError(t, err)
	assert.Greater(t, next, fresh)
	assert.Greater(t, fresh+7, stale)
}

// 大量时间超前的消息挡在过期消息之前时，经过若干轮清理后，过期消息须全部删除。
func TestCleanup_ManyAheadBatches(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	p, repo := newProducer(t, db), messagerepo.New(db)
	for range 3 {
		send(t, p, "t", 300)
	}
	assignAll(t, db)
	backdate(t, db, 8)
	require.NoError(t, db.Exec("UPDATE mq_message_batches SET created_at = NOW() ORDER BY id LIMIT 700").Error)

	var total int64
	for range 30 {
		n, err := repo.DeleteExpired(bg, "", "t", 0, math.MaxInt64, time.Now().Add(-24*time.Hour), 20)
		require.NoError(t, err)
		total += n
	}
	assert.EqualValues(t, 200, total)
	assert.Len(t, seqsOf(t, db, "t", 0), 700, "未过期的消息不得删除")
}

// 使用方关闭嵌套事务、且自增步长不为 1 时，重试不得残留没有批次的消息。
func TestProducer_DisableNestedTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	var name string
	require.NoError(t, db.Raw("SELECT DATABASE()").Scan(&name).Error)
	stepped := openDB(t, name, "auto_increment_increment", "3")
	defer closeDB(stepped)
	stepped.Config.DisableNestedTransaction = true
	require.NoError(t, stepped.Transaction(func(tx *gorm.DB) error {
		p, err := dbmq.NewProducer(dbmq.ProducerConfig{DB: tx})
		require.NoError(t, err)
		_, err = p.SendBatch(bg, dbmq.ProducerMessage{Topic: "t", Value: []byte(`1`)}, dbmq.ProducerMessage{Topic: "t", Value: []byte(`2`)})
		return err
	}))
	var rows int64
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM mq_messages").Scan(&rows).Error)
	assert.EqualValues(t, 2, rows)
	assignAll(t, db)
	assert.Len(t, seqsOf(t, db, "t", 0), 2)
}
