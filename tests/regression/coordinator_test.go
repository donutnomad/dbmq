//go:build integration

package regression

import (
	"context"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 各实例的 NodeAddr 相同或过长时仍须只有一个 Leader；Leader 正常停止后由其他实例立即接管，重新启动后可再次当选。
func TestCoordinator_LeaderElection(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	newNode := func() *dbmq.Coordinator {
		c := dbmq.NewCoordinator(dbmq.CoordinatorConfig{LockTable: "mq_coordinator_leader_lock", NodeAddr: strings.Repeat("节点.example.com", 8), DB: db})
		t.Cleanup(c.Stop)
		c.Start()
		return c
	}
	nodes := []*dbmq.Coordinator{newNode(), newNode()}
	leaders := func() (n int) {
		for _, c := range nodes {
			if c.IsLeader() {
				n++
			}
		}
		return n
	}
	require.Eventually(t, func() bool { return leaders() > 0 }, 10*time.Second, 50*time.Millisecond, "须能选出 Leader")
	time.Sleep(6 * time.Second) // 另一实例每 5 秒尝试一次
	require.Equal(t, 1, leaders())

	first := slices.IndexFunc(nodes, (*dbmq.Coordinator).IsLeader)
	nodes[first].Stop()
	start := time.Now()
	require.Eventually(t, nodes[1-first].IsLeader, 20*time.Second, 50*time.Millisecond)
	assert.Less(t, time.Since(start), 8*time.Second, "不应等待锁过期（15 秒）")

	nodes[first].Start()
	nodes[1-first].Stop()
	require.Eventually(t, nodes[first].IsLeader, 10*time.Second, 50*time.Millisecond)
}

// 同一消费组的实例使用大小写不同的组名时，成员稳定后不得反复重新均衡。
func TestCoordinator_GroupNameCase(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	// 有较多历史心跳时，活跃消费组的查询按心跳时间扫描，返回的组名大小写取决于谁的心跳更早
	for i := range 200 {
		require.NoError(t, db.Exec("INSERT INTO mq_consumer_heartbeats (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat) VALUES ('other', ?, 1, '[]', '[]', 1, NOW(3) - INTERVAL 1 DAY)", i).Error)
	}
	require.NoError(t, db.Exec("ANALYZE TABLE mq_consumer_heartbeats").Error)
	startCoordinator(t, db)
	for i, group := range []string{"Order", "order"} { // 心跳间隔不能整除协调器的检查间隔，两者的先后才会变化
		c, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: group, ClientID: strconv.Itoa(i), HeartbeatInterval: 300 * time.Millisecond})
		require.NoError(t, err)
		t.Cleanup(c.Close)
		c.SubscribeTopics("t")
		waitReady(t, c)
	}
	time.Sleep(3 * time.Second)

	generations := make(map[uint]bool)
	for range 30 { // 协调器每秒检查一次
		var id uint
		require.NoError(t, db.Raw("SELECT generation_id FROM mq_consumer_group_generations WHERE group_id = 'order'").Scan(&id).Error)
		generations[id] = true
		time.Sleep(500 * time.Millisecond)
	}
	assert.Len(t, generations, 1)
}

// 表结构已完整时，InitDB 不得执行 DDL：运行服务的账号可能没有建表权限。
func TestInitDB_NoDDLWhenComplete(t *testing.T) {
	t.Parallel()
	script, err := os.ReadFile("../../internal/migrations/create_tables.sql")
	require.NoError(t, err)
	columns := func(db *gorm.DB) (v []string) { // 不比较注释与 ON UPDATE：更新时间总由程序写入
		require.NoError(t, db.Raw("SELECT CONCAT_WS(' ', table_name, column_name, column_type, is_nullable, column_default, REPLACE(extra, ' on update CURRENT_TIMESTAMP(3)', '')) FROM information_schema.columns"+
			" WHERE table_schema = DATABASE() ORDER BY 1").Scan(&v).Error)
		return v
	}
	initialized := newDB(t)
	for name, prepare := range map[string]func(db *gorm.DB){
		"init-db": func(db *gorm.DB) { require.NoError(t, dbmq.NewAdminClient(db).InitDB()) },
		"script":  func(db *gorm.DB) { execScript(t, db, string(script)) },
		"script-old-index-name": func(db *gorm.DB) {
			execScript(t, db, strings.ReplaceAll(string(script), "`idx_unique_assignment`", "`uk_assignment`"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			db := newEmptyDB(t)
			prepare(db)
			assert.Equal(t, columns(initialized), columns(db))
			assertNoDDL(t, db)
		})
	}
	t.Run("migrated", func(t *testing.T) {
		db := newLegacyDB(t, 10, 5)
		require.NoError(t, dbmq.NewAdminClient(db).MigrateToSeq(bg, true))
		assertNoDDL(t, db)
	})
	t.Run("adds-missing", func(t *testing.T) {
		db := newDB(t)
		require.NoError(t, db.Exec("ALTER TABLE mq_consumer_heartbeats DROP COLUMN offline_at, DROP INDEX idx_last_heartbeat").Error)
		require.NoError(t, db.Exec("DROP TABLE mq_manual_partition_assignments").Error)
		require.NoError(t, dbmq.NewAdminClient(db).InitDB())
		assert.Equal(t, columns(initialized), columns(db))
		assert.Equal(t, indexes(t, initialized, "mq_consumer_heartbeats"), indexes(t, db, "mq_consumer_heartbeats"))
	})
}

func assertNoDDL(t *testing.T, db *gorm.DB) {
	t.Helper()
	recorder := &ddlRecorder{Interface: db.Logger}
	require.NoError(t, dbmq.NewAdminClient(db.Session(&gorm.Session{Logger: recorder})).InitDB())
	assert.Empty(t, recorder.ddl)
}

type ddlRecorder struct {
	logger.Interface
	ddl []string
}

func (r *ddlRecorder) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	sql, _ := fc()
	if word, _, _ := strings.Cut(strings.TrimSpace(sql), " "); slices.Contains([]string{"CREATE", "ALTER", "DROP"}, strings.ToUpper(word)) {
		r.ddl = append(r.ddl, sql)
	}
}
