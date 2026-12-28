//go:build integration

package regression

import (
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lossySettings 是会漏读而数据库不报错的会话设置，见 interfaces.ErrBadSession
var lossySettings = [][]string{
	{"transaction_isolation", "'READ-UNCOMMITTED'"},
	{"sql_select_limit", "1"},
	{"sql_select_limit", "1000"},
}

// 连接带有这样的设置（全局变量或 DSN）时，启动时须明确报错；协调器不得编号，否则会漏掉消息。
func TestSession_LossyRejected(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings {
		t.Run(strings.Join(setting, "="), func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 1, nil)
			send(t, newProducer(t, base), "t", 1)
			db := openDB(t, dbName(t, base), setting...)
			t.Cleanup(func() { closeDB(db) })
			_, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: "g"})
			require.ErrorIs(t, err, interfaces.ErrBadSession)
			coordinator := newCoordinator(db)
			coordinator.Start()
			time.Sleep(2 * time.Second)
			coordinator.Stop()
			assert.Empty(t, seqsOf(t, base, "t", 0))
		})
	}
}

// 核对会话的条件不得误拒正常的连接。
func TestSession_Accepted(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 2, nil)
	send(t, newProducer(t, base), "t", 1)
	assignAll(t, base)
	server := serverUUID(t, base)
	requests := []message.FetchRequest{{Topic: "t", Limit: 10}, {Topic: "t", Partition: 1, Limit: 10}}
	for _, params := range [][]string{
		{"interpolateParams", "true"},
		{"charset", "utf8mb4", "collation", "utf8mb4_bin"},
		{"charset", "latin1"},
		{"clientFoundRows", "true"},
		{"sql_select_limit", "18446744073709551615"},
		{"sql_mode", "'ANSI,TRADITIONAL,NO_BACKSLASH_ESCAPES,NO_UNSIGNED_SUBTRACTION'"},
		{"sql_mode", "''", "interpolateParams", "true"},
		{"transaction_isolation", "'SERIALIZABLE'"},
		{"transaction_isolation", "'READ-COMMITTED'"},
	} {
		db := openDB(t, dbName(t, base), params...)
		defer closeDB(db)
		require.NoError(t, interfaces.CheckSession(bg, interfaces.Plain(db)), params)
		repo := messagerepo.New(interfaces.Plain(db))
		send(t, newProducer(t, base), "t", 1)
		n, err := repo.AssignSeqs(bg, 10)
		require.NoError(t, err, params)
		require.Equal(t, 1, n)
		for range 2 {
			_, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
			require.NoError(t, err, params)
		}
	}
}

// 低水位线有误会删除尚未消费的消息：截断时会漏掉消费组，READ UNCOMMITTED 会读到业务事务中未提交、随后回滚的进度。
func TestSession_CleanupKeepsUnconsumed(t *testing.T) {
	t.Parallel()
	for _, setting := range lossySettings {
		t.Run(strings.Join(setting, "="), func(t *testing.T) {
			t.Parallel()
			base := newDB(t)
			createTopic(t, base, "t", 1, nil)
			send(t, newProducer(t, base), "t", 20)
			assignAll(t, base)
			backdate(t, base, 8)
			// g 尚未消费，其他消费组订阅的是另一个 Topic
			require.NoError(t, base.Exec(`INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat)
				WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
				SELECT 'a', i, 1, '["other"]', '[]', FALSE, NOW(3) FROM n UNION ALL SELECT 'g', '1', 1, '["t"]', '[]', FALSE, NOW(3)`).Error)
			progress := consumerprogressrepo.New(base)
			require.NoError(t, progress.CommitOffset(bg, "g", 1, types.PartitionInfo{Topic: "t"}, 0))
			tx := base.Begin()
			defer tx.Rollback()
			require.NoError(t, tx.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = 1 << 62").Error)

			db := openDB(t, dbName(t, base), setting...)
			defer closeDB(db)
			require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
			require.NoError(t, tx.Rollback().Error)
			assert.EqualValues(t, 20, messagesIn(t, base, "t", 0))
		})
	}
}

// 清理时不得读到其他事务中尚未提交、随后回滚的保留时间。
func TestSession_CleanupUncommittedRetention(t *testing.T) {
	t.Parallel()
	base := newDB(t)
	createTopic(t, base, "t", 1, nil)
	send(t, newProducer(t, base), "t", 20)
	assignAll(t, base)
	backdate(t, base, 2)
	tx := base.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec("UPDATE mq_topics SET configs = JSON_SET(configs, '$.retention_ms', 86400000)").Error)
	db := openDB(t, dbName(t, base), lossySettings[0]...)
	defer closeDB(db)
	require.NoError(t, newCoordinator(db).CleanupExpiredMessages(bg))
	assert.EqualValues(t, 20, messagesIn(t, base, "t", 0))
}

// 管理接口的会话设置了 sql_select_limit 时，删除 Topic 不得残留消息；重建后，各消费组都不得漏收
func TestSession_RecreateTopicSelectLimit(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	limited := openDB(t, dbName(t, db), "sql_select_limit", "1")
	defer closeDB(limited)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 5)
	require.NoError(t, messagerepo.DeleteTopicRemainder(limited, "t"))
	require.Zero(t, countRows(t, db, "mq_messages"))
	require.Zero(t, countRows(t, db, "mq_message_batches"))

	for _, group := range []string{"g1", "g2", "g3"} {
		require.NoError(t, db.Create(&consumerprogressrepo.ProgressPO{GroupID: group, Topic: "t"}).Error)
	}
	require.NoError(t, consumerprogressrepo.FillPartitions(limited, "t", 4))
	require.EqualValues(t, 12, countRows(t, db, "mq_consumer_group_progress"))
}
