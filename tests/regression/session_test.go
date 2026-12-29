//go:build integration

package regression

import (
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lossySettings 是会漏读而数据库不报错的会话设置，见 interfaces.ErrBadSession
var lossySettings = [][]string{
	{"transaction_isolation", "'READ-UNCOMMITTED'"},
	{"sql_select_limit", "1"},
	{"sql_select_limit", "1000"},
}

// 连接带有这样的设置（全局变量或 DSN）时，启动时须明确报错；协调器不得转发与清理，否则会漏掉或误删消息。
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
			require.ErrorIs(t, coordinator.CleanupExpiredMessages(bg), interfaces.ErrBadSession)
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
	relayAll(t, base)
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
		send(t, newProducer(t, db), "t", 1)
		n, _, err := inboxrepo.New(interfaces.Plain(db)).Relay(bg, 10)
		require.NoError(t, err, params)
		require.Equal(t, 1, n)
		for range 2 {
			_, _, err := repo.FetchBatch(bg, server, requests)
			require.NoError(t, err, params)
		}
	}
}
