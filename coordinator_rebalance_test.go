package dbmq

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
)

// rebalanceDB 是 tryRebalance 读写的数据
type rebalanceDB struct {
	members    []*heartbeat.Heartbeat
	topics     []*topic.Topic
	manual     map[string][]types.PartitionInfo
	generation uint // 0 表示还没有
	serverID   string
	rebalances int
}

func (d *rebalanceDB) repos() repos {
	return repos{
		topicRepo:            rebalanceTopicRepo{rebalanceDB: d},
		heartbeatRepo:        rebalanceHeartbeatRepo{rebalanceDB: d},
		groupRepo:            rebalanceGroupRepo{rebalanceDB: d},
		manualAssignmentRepo: rebalanceManualRepo{rebalanceDB: d},
	}
}

type rebalanceTopicRepo struct {
	topic.Repo
	*rebalanceDB
}

func (r rebalanceTopicRepo) FindByNames(_ context.Context, names []string) ([]*topic.Topic, error) {
	return lo.Filter(r.topics, func(t *topic.Topic, _ int) bool { return slices.Contains(names, t.Name) }), nil
}

type rebalanceHeartbeatRepo struct {
	heartbeat.Repo
	*rebalanceDB
}

func (r rebalanceHeartbeatRepo) ServerID(context.Context) (string, error) { return r.serverID, nil }
func (r rebalanceHeartbeatRepo) FindActive(context.Context, string, time.Duration) ([]*heartbeat.Heartbeat, error) {
	return r.members, nil
}

type rebalanceManualRepo struct {
	manualassignment.Repo
	*rebalanceDB
}

func (r rebalanceManualRepo) GetMatching(context.Context, string, []string) (map[string][]types.PartitionInfo, error) {
	return r.manual, nil
}

type rebalanceGroupRepo struct {
	consumergroup.Repo
	*rebalanceDB
}

func (r rebalanceGroupRepo) GetGeneration(_ context.Context, groupID string) (*consumergroup.Generation, error) {
	if r.generation == 0 {
		return nil, nil
	}
	return &consumergroup.Generation{GroupID: groupID, GenerationID: r.generation, ServerID: r.serverID}, nil
}

func (r rebalanceGroupRepo) IncrementAndUpdateAssignments(context.Context, string, map[string][]types.PartitionInfo) (uint, error) {
	r.rebalances++
	r.assign()
	return r.generation, nil
}

// assign 递增代际并写入所有成员的心跳行
func (d *rebalanceDB) assign() {
	d.generation++
	for _, m := range d.members {
		m.GenerationID = d.generation
	}
}

// 分配的输入变化时重新均衡一次，没有变化时不能重新均衡
func TestTryRebalance(t *testing.T) {
	member := func(id string, topics ...string) *heartbeat.Heartbeat {
		return &heartbeat.Heartbeat{ConsumerID: id, SubscribedTopics: topics}
	}
	p0, p1 := types.PartitionInfo{Topic: "t"}, types.PartitionInfo{Topic: "t", Partition: 1}
	manual := func(id string, partitions ...types.PartitionInfo) map[string][]types.PartitionInfo {
		return map[string][]types.PartitionInfo{id: partitions}
	}
	db := &rebalanceDB{serverID: "a", topics: []*topic.Topic{{Name: "t", PartitionCount: 2}}}
	task := newCoordinatorTask(&CoordinatorConfig{HeartbeatTimeout: 30 * time.Second, RebalanceTimeout: time.Second}, db.repos())
	// 原有的成员保留代际，新成员的代际为 0
	set := func(members ...*heartbeat.Heartbeat) {
		for _, m := range members {
			for _, old := range db.members {
				if old.ConsumerID == m.ConsumerID {
					m.GenerationID = old.GenerationID
				}
			}
		}
		db.members = members
	}

	const changed, same = 1, 0
	for _, step := range []struct {
		name string
		want int
		do   func()
	}{
		{"没有成员", same, func() {}},
		{"首个成员", changed, func() { set(member("a", "t")) }},
		{"新增成员", changed, func() { set(member("a", "t"), member("b", "t")) }},
		{"成员的顺序不同", same, func() { set(member("b", "t"), member("a", "t")) }},
		{"成员离开", changed, func() { set(member("a", "t")) }},
		{"替换成员", changed, func() { set(member("c", "t")) }},
		{"订阅增加", changed, func() { set(member("c", "t", "x")) }},
		{"订阅的顺序不同", same, func() { set(member("c", "x", "t")) }},
		{"创建了订阅的 Topic", changed, func() { db.topics = append(db.topics, &topic.Topic{Name: "x", PartitionCount: 1}) }},
		{"重建为不同的分区数", changed, func() { db.topics[1] = &topic.Topic{Name: "x", PartitionCount: 3} }},
		{"新增手动规则", changed, func() { db.manual = manual("c", p0, p1) }},
		{"手动规则的顺序不同", same, func() { db.manual = manual("c", p1, p0) }},
		{"手动规则减少", changed, func() { db.manual = manual("c", p1) }},
		{"手动规则改给其他成员", changed, func() { db.manual = manual("d", p1) }},
		{"手动规则删除", changed, func() { db.manual = nil }},
		{"外部递增代际", changed, func() { db.generation++ }},
		{"心跳行被删除后以代际 0 重建", changed, func() { db.members[0].GenerationID = 0 }},
		{"数据库实例变化", changed, func() { db.serverID = "b" }},
		// 本实例失去 Leader 期间，另一个实例把分区分给了 e，随后 e 离开：成员与上次相同，但 e 的分区没有人消费
		{"另一个实例重新均衡过", changed, func() {
			mine := db.members
			set(append([]*heartbeat.Heartbeat{member("e", "t")}, mine...)...)
			db.assign()
			set(mine...)
		}},
		{"全部离开", changed, func() { set() }},
		{"重新加入", changed, func() { set(member("c", "t")) }},
		{"协调器重启", changed, func() { task = newCoordinatorTask(task.cfg, task.repos) }},
	} {
		step.do()
		for i, want := range []int{step.want, 0} { // 重新均衡后应恢复稳定
			before := db.rebalances
			// 同组消费者的组名大小写可能不同
			if err := task.tryRebalance(context.Background(), []string{"g", "G"}[i]); err != nil {
				t.Fatalf("%s: %v", step.name, err)
			}
			if got := db.rebalances - before; got != want {
				t.Fatalf("%s: 第 %d 次检查应重新均衡 %d 次，实际 %d 次", step.name, i+1, want, got)
			}
		}
	}
}

// 首次分配时还没有代际，同样要记住所在的数据库实例
func TestTryRebalance_ServerChangedAfterFirst(t *testing.T) {
	db := &rebalanceDB{serverID: "a", topics: []*topic.Topic{{Name: "t", PartitionCount: 1}},
		members: []*heartbeat.Heartbeat{{ConsumerID: "a", SubscribedTopics: []string{"t"}}}}
	task := newCoordinatorTask(&CoordinatorConfig{HeartbeatTimeout: 30 * time.Second, RebalanceTimeout: time.Second}, db.repos())
	for i, step := range []struct {
		serverID string
		want     int
	}{{"a", 1}, {"a", 1}, {"b", 2}, {"b", 2}, {"a", 3}} {
		db.serverID = step.serverID
		if err := task.tryRebalance(context.Background(), "g"); err != nil {
			t.Fatal(err)
		}
		if db.rebalances != step.want {
			t.Fatalf("第 %d 步应共重新均衡 %d 次，实际 %d 次", i+1, step.want, db.rebalances)
		}
	}
}
