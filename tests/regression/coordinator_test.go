//go:build integration

package regression

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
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

// 服务运行时升级表结构，而有事务修改过进度、长时间没有结束：初始化须尽快放弃，否则排在它后面的所有提交都会一直等待
func TestInitDB_BlockedByTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	repo := consumerprogressrepo.New(db)
	commit := func(group string) error {
		ctx, cancel := context.WithTimeout(bg, 10*time.Second)
		defer cancel()
		return commitAll(ctx, repo, group, 1, map[types.PartitionInfo]int64{{Topic: "t"}: 1})
	}
	require.NoError(t, commit("g"))
	require.NoError(t, commit("other"))
	require.NoError(t, db.Exec("ALTER TABLE mq_consumer_group_progress DROP COLUMN metadata").Error)
	tx := db.Begin()
	defer tx.Rollback()
	require.NoError(t, tx.Exec("UPDATE mq_consumer_group_progress SET last_consumed_seq = 2 WHERE group_id = 'g' AND topic = 't' AND `partition` = 0").Error)
	done := make(chan error, 1)
	for _, run := range []func() error{dbmq.NewAdminClient(db).InitDB, func() error { return dbmq.NewAdminClient(db).MigrateToSeq(bg, true) }} {
		go func() { done <- run() }()
		time.Sleep(time.Second)
		require.NoError(t, commit("other"))
		require.ErrorContains(t, <-done, "未结束的事务")
	}
	require.NoError(t, tx.Rollback().Error)
	require.NoError(t, dbmq.NewAdminClient(db).InitDB())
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

// 成员很多时分配须以少量语句完成：期间只要有成员下线就须放弃，逐个更新耗时长，滚动发布时会一再失败。
func TestCoordinator_AssignManyMembers(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1) // 会话状态变量只统计当前连接
	heartbeats, groups := heartbeatrepo.New(db), consumergrouprepo.New(db)
	const members = 450
	assignments := map[string][]types.PartitionInfo{}
	for i := range members {
		id := fmt.Sprintf(`成员'"\%d%%?`, i)
		require.NoError(t, heartbeats.Upsert(bg, "g", id, []string{"t"}))
		if i%10 != 0 { // 部分成员没有分到分区
			assignments[id] = []types.PartitionInfo{{Topic: `主题'"\?`, Partition: uint(2 * i)}, {Topic: "t", Partition: uint(2*i + 1)}}
		} else {
			assignments[id] = []types.PartitionInfo{}
		}
	}
	require.NoError(t, heartbeats.Upsert(bg, "g", "gone", []string{"t"}))
	require.NoError(t, heartbeats.Upsert(bg, "other", "c", []string{"t"}))
	require.NoError(t, db.Exec(`UPDATE mq_consumer_heartbeats SET assigned_partitions = '[{"Topic":"t","Partition":1}]', generation_id = 7 WHERE consumer_id IN ('gone', 'c')`).Error)
	statements := func() (n int64) {
		require.NoError(t, db.Raw("SELECT VARIABLE_VALUE FROM performance_schema.session_status WHERE VARIABLE_NAME = 'Questions'").Scan(&n).Error)
		return n
	}

	before := statements()
	generation, err := groups.IncrementAndUpdateAssignments(bg, "g", assignments)
	require.NoError(t, err)
	assert.Less(t, statements()-before, int64(40))
	check := func() {
		var rows []heartbeatrepo.HeartbeatPO
		require.NoError(t, db.Where("group_id = 'g'").Find(&rows).Error)
		all := heartbeatrepo.ToDomainSlice(rows)
		require.Len(t, all, members+1)
		for _, hb := range all {
			assert.Equal(t, generation, hb.GenerationID, hb.ConsumerID)
			assert.ElementsMatch(t, assignments[hb.ConsumerID], hb.AssignedPartitions, hb.ConsumerID)
		}
		other, err := heartbeats.Get(bg, "other", "c")
		require.NoError(t, err)
		assert.EqualValues(t, 7, other.GenerationID, "不得影响其他消费组")
		assert.Len(t, other.AssignedPartitions, 1)
	}
	check()

	// 有成员已下线时放弃整次分配，保持原状
	next := maps.Clone(assignments)
	for id := range next {
		next[id] = nil
	}
	next["gone"] = nil
	require.NoError(t, heartbeats.MarkOffline(bg, "g", "gone"))
	_, err = groups.IncrementAndUpdateAssignments(bg, "g", next)
	require.Error(t, err)
	check()

	// 读取成员之后消费组可能被删除，不得重新写入它的代际
	require.NoError(t, groups.Delete(bg, "g"))
	_, err = groups.IncrementAndUpdateAssignments(bg, "g", nil)
	require.NoError(t, err)
	gen, err := groups.GetGeneration(bg, "g")
	require.NoError(t, err)
	assert.Nil(t, gen)
}

// 手动触发清理时，失败须返回错误，不能误报为成功。
func TestCleanup_ReturnsError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 1)
	relayAll(t, db)
	backdate(t, db, 30)
	c := newCoordinator(db)
	canceled, cancel := context.WithCancel(bg)
	cancel()
	require.ErrorIs(t, c.CleanupExpiredMessages(canceled), context.Canceled)
	require.NoError(t, db.Exec("RENAME TABLE mq_message_batches TO x").Error)
	require.Error(t, c.CleanupExpiredMessages(bg))
	require.NoError(t, db.Exec("RENAME TABLE x TO mq_message_batches").Error)
	require.NoError(t, c.CleanupExpiredMessages(bg))
	assert.Zero(t, countRows(t, db, "mq_messages"))
}

// 以相同的 ClientID 再次启动时，分区已被收回的，在重新分配之前 Poll 不得返回空：
// 定时任务读到空就退出，会一直认为没有消息。
func TestRebalance_RestartAfterRevoked(t *testing.T) {
	for _, crashed := range []bool{false, true} {
		t.Run(fmt.Sprintf("crashed=%v", crashed), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			createTopic(t, db, "t", 2, nil)
			startCoordinator(t, db)
			cfg := dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "job"}
			if crashed { // 只有还有成员在线，崩溃的才会被收回
				waitReady(t, startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t"))
			}
			for range 2 {
				c := startConsumer(t, cfg, "t")
				require.Eventually(t, func() bool {
					ms, err := c.Poll(bg, 100*time.Millisecond)
					if err != nil {
						require.ErrorAs(t, err, new(*dbmq.ErrRebalanceInProgress))
						return false
					}
					require.Empty(t, ms)
					require.True(t, c.IsReady(), "尚未分到分区")
					return true
				}, readyTimeout, time.Millisecond)
				c.Close()
				if crashed {
					require.NoError(t, db.Exec("UPDATE mq_consumer_heartbeats SET offline = FALSE, offline_at = NULL, last_heartbeat = NOW(3) - INTERVAL 1 HOUR WHERE consumer_id = 'job'").Error)
				}
				require.Eventually(t, func() bool { return len(assignment(t, db, "g", "job")) == 0 }, readyTimeout, 50*time.Millisecond)
			}
		})
	}
}

// 成员多于分区时，分配的就是空的，再次启动不得一再触发重新均衡。
func TestRebalance_SpareMemberRestart(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	startCoordinator(t, db)
	waitReady(t, startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g"}, "t"))
	generation := func() (g int64) {
		require.NoError(t, db.Raw("SELECT generation_id FROM mq_consumer_group_generations WHERE group_id = 'g'").Scan(&g).Error)
		return g
	}
	for range 2 {
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: "spare"}, "t")
		require.Eventually(t, func() bool { return c.State() == dbmq.StateReady }, readyTimeout, 20*time.Millisecond)
		before := generation()
		time.Sleep(3 * time.Second)
		require.Equal(t, before, generation())
		require.False(t, c.IsReady())
		c.Close()
	}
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

// 消费途中由 1 个消费者扩容到 3 个，再依次停止，所有消息都要收到。
func TestRebalance_NoLossWhileScaling(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 4, nil)
	startCoordinator(t, db)
	var mu sync.Mutex
	got := map[int64]bool{}
	start := func(id string) (stop func()) {
		c := startConsumer(t, dbmq.ConsumerConfig{DB: db, GroupID: "g", ClientID: id}, "t")
		ctx, cancel := context.WithCancel(bg)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = c.PollLoop(ctx, pollWait, func(ms []dbmq.ConsumerMessage) {
				mu.Lock()
				for _, n := range numbersOf(ms) {
					got[n] = true
				}
				mu.Unlock()
				_ = c.CommitMessages(bg, ms...) // 失败的会再次投递
			})
		}()
		waitReady(t, c)
		stop = sync.OnceFunc(func() { cancel(); <-done; c.Close() })
		t.Cleanup(stop)
		return stop
	}

	var sent []int64
	p := newProducer(t, db)
	sending := func() { sent = append(sent, sendBatch(t, p, "t", 200)...) }
	sending()
	stopA := start("a")
	sending()
	stopB := start("b")
	sending()
	start("c")
	sending()
	stopA()
	sending()
	stopB()
	sending()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return lo.EveryBy(sent, func(n int64) bool { return got[n] })
	}, readyTimeout, 100*time.Millisecond, "有消息没有收到")
}
