package dbmq

import (
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"

	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
)

// Helper function to create a slice of consumer heartbeats for testing.
func makeTestConsumers(ids ...string) []*heartbeat.Heartbeat {
	consumers := make([]*heartbeat.Heartbeat, len(ids))
	for i, id := range ids {
		consumers[i] = &heartbeat.Heartbeat{ConsumerID: id, SubscribedTopics: []string{"topic-1", "topic-2"}}
	}
	return consumers
}

// Helper function to create a slice of partition infos for testing.
func makeTestPartitions(topic string, count uint) []types.PartitionInfo {
	partitions := make([]types.PartitionInfo, count)
	for i := uint(0); i < count; i++ {
		partitions[i] = types.PartitionInfo{Topic: topic, Partition: i}
	}
	return partitions
}

// Helper function to sort the results for consistent comparison.
func sortAssignments(assignments map[string][]types.PartitionInfo) map[string][]types.PartitionInfo {
	for cid := range assignments {
		utils.SortPartitionsByTopicAndPartition(assignments[cid])
	}
	return assignments
}

func TestCalculateAssignments_IsDeterministic(t *testing.T) {
	// Setup: Define a set of consumers and partitions
	consumers := makeTestConsumers("consumer-c", "consumer-a", "consumer-b")
	partitions := makeTestPartitions("topic-1", 5)

	// Run the assignment calculation multiple times
	firstRun := calculateAssignments(consumers, partitions, nil)
	secondRun := calculateAssignments(consumers, partitions, nil)

	// Sort the results to ensure deep equality check is consistent
	firstRun = sortAssignments(firstRun)
	secondRun = sortAssignments(secondRun)

	if !reflect.DeepEqual(firstRun, secondRun) {
		t.Errorf("Assignment calculation is not deterministic!\nFirst run: %v\nSecond run: %v", firstRun, secondRun)
	}
}

func TestCalculateAssignments_Stability(t *testing.T) {
	// Setup: Initial state with 3 consumers
	consumers1 := makeTestConsumers("consumer-a", "consumer-b", "consumer-c")
	partitions := makeTestPartitions("topic-1", 6)

	// Calculate initial assignment
	initialAssignment := calculateAssignments(consumers1, partitions, nil)
	initialAssignment = sortAssignments(initialAssignment)

	// Expected initial assignment:
	// a: [topic-1:0, topic-1:3]
	// b: [topic-1:1, topic-1:4]
	// c: [topic-1:2, topic-1:5]
	expectedInitial := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 3}},
		"consumer-b": {{Topic: "topic-1", Partition: 1}, {Topic: "topic-1", Partition: 4}},
		"consumer-c": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 5}},
	}
	if !reflect.DeepEqual(initialAssignment, expectedInitial) {
		t.Errorf("Initial assignment was not as expected.\nGot: %v\nWant: %v", initialAssignment, expectedInitial)
	}

	// Scenario: One consumer leaves ("consumer-c")
	consumers2 := makeTestConsumers("consumer-a", "consumer-b")
	newAssignment := calculateAssignments(consumers2, partitions, nil)
	newAssignment = sortAssignments(newAssignment)

	// The 2 partitions from consumer-c should be redistributed to a and b.
	// a gets partition 2, b gets partition 5
	expectedNew := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 4}},
		"consumer-b": {{Topic: "topic-1", Partition: 1}, {Topic: "topic-1", Partition: 3}, {Topic: "topic-1", Partition: 5}},
	}

	// Verify that the new assignment is as expected and stable
	if !reflect.DeepEqual(newAssignment, expectedNew) {
		t.Errorf("Assignment after consumer loss was not stable or correct.\nGot: %v\nWant: %v", newAssignment, expectedNew)
	}

	// Verify that consumer-a and consumer-b kept their original partitions as much as possible
	if newAssignment["consumer-a"][0].Partition != 0 || newAssignment["consumer-b"][0].Partition != 1 {
		t.Errorf("Assignment was not stable. consumer-a or consumer-b lost original partitions without need.")
	}
}

func TestCalculateAssignments_EmptyInputs(t *testing.T) {
	// Test with no consumers
	noConsumers := calculateAssignments(makeTestConsumers(), makeTestPartitions("topic-1", 5), nil)
	if len(noConsumers) != 0 {
		t.Errorf("Expected empty assignment for no consumers, got %v", noConsumers)
	}

	// Test with no partitions
	noPartitions := calculateAssignments(makeTestConsumers("consumer-a"), makeTestPartitions("topic-1", 0), nil)
	if len(noPartitions["consumer-a"]) != 0 {
		t.Errorf("Expected empty assignment for no partitions, got %v", noPartitions)
	}
}

// TestCalculateAssignments_ManualOnly tests the case where all consumers have manual partition assignments.
func TestCalculateAssignments_ManualOnly(t *testing.T) {
	// Setup: 3 consumers with manual assignments
	consumers := makeTestConsumers("consumer-a", "consumer-b", "consumer-c")
	partitions := makeTestPartitions("topic-1", 6)

	// Manual assignments: each consumer gets specific partitions
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
		"consumer-b": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 3}},
		"consumer-c": {{Topic: "topic-1", Partition: 4}, {Topic: "topic-1", Partition: 5}},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// Verify each consumer gets exactly their manual assignment
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
		"consumer-b": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 3}},
		"consumer-c": {{Topic: "topic-1", Partition: 4}, {Topic: "topic-1", Partition: 5}},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Manual-only assignment failed.\nGot: %v\nWant: %v", result, expected)
	}
}

// TestCalculateAssignments_AutoOnly tests the case where no consumers have manual assignments (original behavior).
func TestCalculateAssignments_AutoOnly(t *testing.T) {
	// Setup: 3 consumers without manual assignments
	consumers := makeTestConsumers("consumer-a", "consumer-b", "consumer-c")
	partitions := makeTestPartitions("topic-1", 6)

	// No manual assignments (nil)
	result := calculateAssignments(consumers, partitions, nil)
	result = sortAssignments(result)

	// Expected round-robin distribution:
	// partition 0 -> consumer-a, partition 1 -> consumer-b, partition 2 -> consumer-c
	// partition 3 -> consumer-a, partition 4 -> consumer-b, partition 5 -> consumer-c
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 3}},
		"consumer-b": {{Topic: "topic-1", Partition: 1}, {Topic: "topic-1", Partition: 4}},
		"consumer-c": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 5}},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Auto-only assignment failed.\nGot: %v\nWant: %v", result, expected)
	}
}

// TestCalculateAssignments_Mixed tests the case where some consumers have manual assignments and others don't.
func TestCalculateAssignments_Mixed(t *testing.T) {
	// Setup: 3 consumers, only consumer-a has manual assignment
	consumers := makeTestConsumers("consumer-a", "consumer-b", "consumer-c")
	partitions := makeTestPartitions("topic-1", 6)

	// consumer-a has manual assignment for partitions 0 and 1
	// consumer-b and consumer-c should get the remaining partitions via round-robin
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// consumer-a gets manual partitions (0, 1)
	// Remaining partitions (2, 3, 4, 5) are distributed to consumer-b and consumer-c via round-robin
	// partition 2 -> consumer-b, partition 3 -> consumer-c
	// partition 4 -> consumer-b, partition 5 -> consumer-c
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
		"consumer-b": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 4}},
		"consumer-c": {{Topic: "topic-1", Partition: 3}, {Topic: "topic-1", Partition: 5}},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Mixed assignment failed.\nGot: %v\nWant: %v", result, expected)
	}
}

// TestCalculateAssignments_ManualPartitionExcluded tests that manually assigned partitions
// are excluded from automatic distribution to other consumers.
func TestCalculateAssignments_ManualPartitionExcluded(t *testing.T) {
	// Setup: 2 consumers, one with manual assignment
	consumers := makeTestConsumers("consumer-a", "consumer-b")
	partitions := makeTestPartitions("topic-1", 4)

	// consumer-a manually gets partitions 0 and 2
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 2}},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// consumer-a gets manual partitions (0, 2)
	// consumer-b should only get remaining partitions (1, 3), NOT partitions 0 or 2
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 2}},
		"consumer-b": {{Topic: "topic-1", Partition: 1}, {Topic: "topic-1", Partition: 3}},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Manual partition exclusion failed.\nGot: %v\nWant: %v", result, expected)
	}

	// Additional verification: ensure no partition appears in both assignments
	aPartitions := make(map[types.PartitionInfo]bool)
	for _, p := range result["consumer-a"] {
		aPartitions[p] = true
	}
	for _, p := range result["consumer-b"] {
		if aPartitions[p] {
			t.Errorf("Partition %v is assigned to both consumers", p)
		}
	}
}

// TestCalculateAssignments_ManualWithEmptySlice tests that an empty manual assignment slice
// means the consumer participates in automatic assignment.
func TestCalculateAssignments_ManualWithEmptySlice(t *testing.T) {
	consumers := makeTestConsumers("consumer-a", "consumer-b")
	partitions := makeTestPartitions("topic-1", 4)

	// consumer-a has an empty manual assignment (should be treated as auto)
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// Both consumers should participate in round-robin
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 2}},
		"consumer-b": {{Topic: "topic-1", Partition: 1}, {Topic: "topic-1", Partition: 3}},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Empty manual slice should trigger auto assignment.\nGot: %v\nWant: %v", result, expected)
	}
}

// TestCalculateAssignments_ManualWithMultipleTopics tests manual assignment across multiple topics.
func TestCalculateAssignments_ManualWithMultipleTopics(t *testing.T) {
	consumers := makeTestConsumers("consumer-a", "consumer-b")

	// Create partitions for two topics
	partitions := []types.PartitionInfo{
		{Topic: "topic-1", Partition: 0},
		{Topic: "topic-1", Partition: 1},
		{Topic: "topic-2", Partition: 0},
		{Topic: "topic-2", Partition: 1},
	}

	// consumer-a manually gets topic-1:0 and topic-2:0
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {
			{Topic: "topic-1", Partition: 0},
			{Topic: "topic-2", Partition: 0},
		},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// consumer-b should get the remaining partitions
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {
			{Topic: "topic-1", Partition: 0},
			{Topic: "topic-2", Partition: 0},
		},
		"consumer-b": {
			{Topic: "topic-1", Partition: 1},
			{Topic: "topic-2", Partition: 1},
		},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("Multi-topic manual assignment failed.\nGot: %v\nWant: %v", result, expected)
	}
}

// TestCalculateAssignments_AllManualNoRemainingPartitions tests the case where
// all partitions are manually assigned, leaving nothing for auto-assignment.
func TestCalculateAssignments_AllManualNoRemainingPartitions(t *testing.T) {
	consumers := makeTestConsumers("consumer-a", "consumer-b", "consumer-c")
	partitions := makeTestPartitions("topic-1", 4)

	// consumer-a and consumer-b get all partitions manually
	// consumer-c has no manual assignment but no partitions remain
	manualAssignments := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
		"consumer-b": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 3}},
	}

	result := calculateAssignments(consumers, partitions, manualAssignments)
	result = sortAssignments(result)

	// consumer-c should have an empty assignment (no partitions left)
	expected := map[string][]types.PartitionInfo{
		"consumer-a": {{Topic: "topic-1", Partition: 0}, {Topic: "topic-1", Partition: 1}},
		"consumer-b": {{Topic: "topic-1", Partition: 2}, {Topic: "topic-1", Partition: 3}},
		"consumer-c": {},
	}

	if !reflect.DeepEqual(result, expected) {
		t.Errorf("All-manual no remaining partitions failed.\nGot: %v\nWant: %v", result, expected)
	}
}

func TestCalculateAssignments_RespectsSubscription(t *testing.T) {
	consumers := []*heartbeat.Heartbeat{
		{ConsumerID: "a", SubscribedTopics: []string{"orders"}},
		{ConsumerID: "b", SubscribedTopics: []string{"Payments"}}, // Topic 名不区分大小写
		{ConsumerID: "c", SubscribedTopics: []string{"orders", "payments"}},
	}
	partitions := append(makeTestPartitions("orders", 3), makeTestPartitions("payments", 3)...)
	partitions = append(partitions, types.PartitionInfo{Topic: "unsubscribed", Partition: 0})

	got := sortAssignments(calculateAssignments(consumers, partitions, nil))

	want := map[string][]types.PartitionInfo{
		"a": {{Topic: "orders", Partition: 0}, {Topic: "orders", Partition: 2}},
		"b": {{Topic: "payments", Partition: 0}, {Topic: "payments", Partition: 2}},
		"c": {{Topic: "orders", Partition: 1}, {Topic: "payments", Partition: 1}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// 手动规则重叠时分区仍须独占，且规则不得把分区交给未订阅的消费者。
func TestCalculateAssignments_ManualExclusive(t *testing.T) {
	p := func(topic string, n uint) types.PartitionInfo { return types.PartitionInfo{Topic: topic, Partition: n} }
	for name, tt := range map[string]struct {
		consumers []*heartbeat.Heartbeat
		manual    map[string][]types.PartitionInfo
		want      map[string][]types.PartitionInfo
	}{
		"重叠规则只有一个命中者获得分区，其余参与自动分配": {
			makeTestConsumers("a", "b"),
			map[string][]types.PartitionInfo{"a": {p("topic-1", 0)}, "b": {p("topic-1", 0)}},
			map[string][]types.PartitionInfo{"a": {p("topic-1", 0)}, "b": {p("topic-1", 1), p("topic-1", 2)}},
		},
		"手动消费者只消费指定的分区": {
			makeTestConsumers("a"),
			map[string][]types.PartitionInfo{"a": {p("topic-1", 1)}},
			map[string][]types.PartitionInfo{"a": {p("topic-1", 1)}},
		},
		"规则命中未订阅的消费者时不生效": {
			[]*heartbeat.Heartbeat{{ConsumerID: "a", SubscribedTopics: []string{"other"}}, {ConsumerID: "b", SubscribedTopics: []string{"topic-1"}}},
			map[string][]types.PartitionInfo{"a": {p("topic-1", 0)}},
			map[string][]types.PartitionInfo{"a": {}, "b": {p("topic-1", 0), p("topic-1", 1), p("topic-1", 2)}},
		},
		"规则的 Topic 不区分大小写": {
			makeTestConsumers("a", "b"),
			map[string][]types.PartitionInfo{"b": {p("Topic-1", 0)}},
			map[string][]types.PartitionInfo{"a": {p("topic-1", 1), p("topic-1", 2)}, "b": {p("topic-1", 0)}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := sortAssignments(calculateAssignments(tt.consumers, makeTestPartitions("topic-1", 3), tt.manual))
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// Topic 与成员都很多时，计算分配的耗时不得接近 RebalanceTimeout，否则永远分配不了。
func TestCalculateAssignments_ManyTopicsAndMembers(t *testing.T) {
	topics := make([]string, 1000)
	var partitions []types.PartitionInfo
	for i := range topics {
		topics[i] = fmt.Sprintf("order-service.events.tenant-%04d", i)
		partitions = append(partitions, makeTestPartitions(topics[i], 8)...)
	}
	topics = append(topics, "big") // 其中一个 Topic 的分区特别多
	partitions = append(partitions, makeTestPartitions("big", 2000)...)
	consumers := make([]*heartbeat.Heartbeat, 100)
	for i := range consumers {
		consumers[i] = &heartbeat.Heartbeat{ConsumerID: fmt.Sprintf("c%03d", i), SubscribedTopics: topics}
	}
	for name, owned := range map[string][]types.PartitionInfo{"首次分配": nil, "原先全部由一个成员持有": partitions} {
		consumers[0].AssignedPartitions = owned
		start := time.Now()
		assignments := calculateAssignments(consumers, partitions, nil)
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("%s：耗时 %v", name, elapsed)
		}
		for id, assigned := range assignments {
			if len(assigned) != 100 {
				t.Errorf("%s：%s 分到 %d 个分区", name, id, len(assigned))
			}
		}
	}
}

// 成员加入或退出时只移动必要的分区，每移动一个都会造成重复投递；移动后每个 Topic 的分区仍须分散。
func TestCalculateAssignments_KeepsOwners(t *testing.T) {
	const members, perTopic = 10, 50
	partitions := append(makeTestPartitions("topic-1", perTopic), makeTestPartitions("topic-2", perTopic)...)
	consumers := makeTestConsumers(lo.Times(members, func(i int) string { return fmt.Sprintf("c%02d", i) })...)
	assign := func(consumers []*heartbeat.Heartbeat) (moved int) {
		t.Helper()
		owners := make(map[types.PartitionInfo]string)
		for _, c := range consumers {
			for _, p := range c.AssignedPartitions {
				owners[p] = c.ConsumerID
			}
		}
		assignments := calculateAssignments(consumers, partitions, nil)
		for _, c := range consumers {
			c.AssignedPartitions = assignments[c.ConsumerID]
			if n := len(c.AssignedPartitions); n < len(partitions)/len(consumers) || n > len(partitions)/len(consumers)+1 {
				t.Errorf("%s 分到 %d 个分区", c.ConsumerID, n)
			}
			byTopic := lo.CountValuesBy(c.AssignedPartitions, func(p types.PartitionInfo) string { return p.Topic })
			if diff := byTopic["topic-1"] - byTopic["topic-2"]; diff < -3 || diff > 3 {
				t.Errorf("%s 的分区集中在一个 Topic：%v", c.ConsumerID, byTopic)
			}
			moved += lo.CountBy(c.AssignedPartitions, func(p types.PartitionInfo) bool { return owners[p] != c.ConsumerID })
		}
		return moved
	}
	if moved := assign(consumers); moved != len(partitions) {
		t.Fatalf("首次分配了 %d 个", moved)
	}
	for i := range 30 { // 某个成员反复以新的 ID 重启
		i := i % members
		left := consumers[i]
		consumers = append(consumers[:i:i], consumers[i+1:]...)
		if moved := assign(consumers); moved != len(left.AssignedPartitions) {
			t.Errorf("退出的成员持有 %d 个分区，移动了 %d 个", len(left.AssignedPartitions), moved)
		}
		joined := makeTestConsumers(fmt.Sprintf("n%x", rand.Uint32()))[0]
		consumers = append(consumers, joined)
		if moved := assign(consumers); moved != len(joined.AssignedPartitions) {
			t.Errorf("加入的成员分到 %d 个分区，移动了 %d 个", len(joined.AssignedPartitions), moved)
		}
	}
	if moved := assign(consumers); moved != 0 {
		t.Errorf("成员未变时移动了 %d 个", moved)
	}
}

// 增加 Topic 时，新 Topic 不得全部分给新成员，否则原有 Topic 的分区仍集中在原来的成员上，扩容不能加快其消费。
func TestCalculateAssignments_NewTopicWhileMembersChange(t *testing.T) {
	hot, added := makeTestPartitions("hot", 12), makeTestPartitions("new", 32)
	check := func(consumers []*heartbeat.Heartbeat) {
		t.Helper()
		for _, c := range consumers {
			byTopic := lo.CountValuesBy(c.AssignedPartitions, func(p types.PartitionInfo) string { return p.Topic })
			if ideal := len(hot) / len(consumers); byTopic["hot"] < ideal || byTopic["hot"] > ideal+1 {
				t.Errorf("%s 分到 %v，hot 平均每个成员 %d 个", c.ConsumerID, byTopic, ideal)
			}
		}
	}
	assign := func(consumers []*heartbeat.Heartbeat, partitions []types.PartitionInfo) {
		assignments := calculateAssignments(consumers, slices.Clone(partitions), nil)
		for _, c := range consumers {
			c.AssignedPartitions = assignments[c.ConsumerID]
		}
	}
	t.Run("同时扩容", func(t *testing.T) {
		consumers := makeTestConsumers("a", "b", "c")
		for _, c := range consumers {
			c.SubscribedTopics = []string{"hot", "new"}
		}
		assign(consumers, hot)
		for _, id := range []string{"d", "e", "f"} {
			consumers = append(consumers, &heartbeat.Heartbeat{ConsumerID: id, SubscribedTopics: []string{"hot", "new"}})
		}
		assign(consumers, append(slices.Clone(hot), added...))
		check(consumers)
	})
	t.Run("滚动发布", func(t *testing.T) { // 新版本多订阅一个 Topic，每次先启动一个新的，再停止一个旧的
		consumers := makeTestConsumers("a0", "a1", "a2", "a3", "a4", "a5")
		for _, c := range consumers {
			c.SubscribedTopics = []string{"hot"}
		}
		all := append(slices.Clone(hot), added...)
		assign(consumers, all)
		for i := range 6 {
			consumers = append(consumers, &heartbeat.Heartbeat{ConsumerID: fmt.Sprintf("b%d", i), SubscribedTopics: []string{"hot", "new"}})
			assign(consumers, all)
			consumers = slices.DeleteFunc(consumers, func(c *heartbeat.Heartbeat) bool { return c.ConsumerID == fmt.Sprintf("a%d", i) })
			assign(consumers, all)
		}
		check(consumers)
	})
}

// 订阅、手动规则与原持有者任意组合时：每个有人订阅的分区恰好分给一个合格的成员，且移动任何一个分区都不能更均衡。
func TestCalculateAssignments_Random(t *testing.T) {
	pick := func(n int) bool { return rand.IntN(n) == 0 }
	for range 5000 {
		var partitions []types.PartitionInfo
		for i := range 1 + rand.IntN(5) {
			partitions = append(partitions, makeTestPartitions(fmt.Sprintf("topic-%d", i), uint(1+rand.IntN(8)))...)
		}
		consumers := makeTestConsumers(lo.Times(1+rand.IntN(6), func(i int) string { return fmt.Sprintf("c%d", i) })...)
		manual := make(map[string][]types.PartitionInfo)
		withRules, sameTopics := pick(2), pick(3)
		for _, c := range consumers {
			c.SubscribedTopics = nil
			for i := range 6 {
				if sameTopics || pick(2) {
					c.SubscribedTopics = append(c.SubscribedTopics, fmt.Sprintf("Topic-%d", i))
				}
			}
			for _, p := range partitions {
				if pick(4) { // 可能与其他成员重复，或已不再订阅
					c.AssignedPartitions = append(c.AssignedPartitions, p)
				}
				if withRules && pick(8) {
					manual[c.ConsumerID] = append(manual[c.ConsumerID], p)
				}
			}
		}
		eligible := func(p types.PartitionInfo, rule bool) (ids []string) {
			for _, c := range consumers {
				subscribed := lo.ContainsBy(c.SubscribedTopics, func(name string) bool { return strings.EqualFold(name, p.Topic) })
				if subscribed && (!rule || lo.Contains(manual[c.ConsumerID], p)) {
					ids = append(ids, c.ConsumerID)
				}
			}
			return ids
		}

		got := calculateAssignments(consumers, partitions, manual)
		if again := calculateAssignments(consumers, partitions, manual); !reflect.DeepEqual(got, again) {
			t.Fatalf("结果不确定：%v 与 %v", got, again)
		}
		if sameTopics && len(manual) == 0 {
			for i := range 6 {
				held := lo.Map(consumers, func(c *heartbeat.Heartbeat, _ int) int {
					return lo.CountBy(got[c.ConsumerID], func(p types.PartitionInfo) bool { return p.Topic == fmt.Sprintf("topic-%d", i) })
				})
				if lo.Max(held)-lo.Min(held) > 1 {
					t.Fatalf("topic-%d 的分区不够分散：%v", i, got)
				}
			}
		}
		owner := make(map[types.PartitionInfo]string)
		pinned := make(map[string]bool)
		for id, assigned := range got {
			for _, p := range assigned {
				if owner[p] != "" {
					t.Fatalf("%v 同时分给了 %s 和 %s", p, owner[p], id)
				}
				owner[p] = id
				pinned[id] = pinned[id] || len(eligible(p, true)) > 0
			}
		}
		for _, p := range partitions {
			candidates := eligible(p, true)
			if len(candidates) == 0 {
				candidates = lo.Filter(eligible(p, false), func(id string, _ int) bool { return !pinned[id] })
			}
			if len(candidates) == 0 {
				if owner[p] != "" {
					t.Fatalf("%v 分给了不合格的 %s", p, owner[p])
				}
				continue
			}
			if !lo.Contains(candidates, owner[p]) {
				t.Fatalf("%v 分给了 %q，合格的成员 %v", p, owner[p], candidates)
			}
			for _, id := range candidates {
				if len(got[owner[p]])-len(got[id]) > 1 {
					t.Fatalf("把 %v 从 %s 移到 %s 会更均衡：%v", p, owner[p], id, got)
				}
			}
		}
	}
}

func TestMissingTopics(t *testing.T) {
	consumers := []*heartbeat.Heartbeat{
		{ConsumerID: "a", SubscribedTopics: []string{"orders", "paymens"}},
		{ConsumerID: "b", SubscribedTopics: []string{"Orders", "paymens", "payments "}},
	}
	partitions := []types.PartitionInfo{{Topic: "orders"}, {Topic: "orders", Partition: 1}, {Topic: "payments"}}
	require.Equal(t, []string{"paymens", "payments "}, missingTopics(consumers, partitions))
	require.Empty(t, missingTopics(consumers[:1], append(partitions, types.PartitionInfo{Topic: "PAYMENS"})))
}
