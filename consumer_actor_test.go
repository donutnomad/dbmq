package dbmq

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// ========== Mock Heartbeat Repo Implementation ==========

// mockHeartbeatRepo implements heartbeat.Repo for testing
type mockHeartbeatRepo struct {
	mu sync.Mutex

	// Call records
	upsertCalls      []heartbeatUpsertCall
	getCalls         []heartbeatGetCall
	markOfflineCalls []markOfflineCall

	// Return value controls
	upsertErr      error
	heartbeat      *heartbeat.Heartbeat
	getErr         error
	markOfflineErr error
	upsertFn       func(context.Context, string, string, []string) error
	getFn          func(context.Context, string, string) (*heartbeat.Heartbeat, error)
}

type heartbeatUpsertCall struct {
	groupID    string
	consumerID string
	topics     []string
}

type heartbeatGetCall struct {
	groupID    string
	consumerID string
}

type markOfflineCall struct {
	groupID    string
	consumerID string
}

func newMockHeartbeatRepo() *mockHeartbeatRepo {
	return &mockHeartbeatRepo{}
}

func (m *mockHeartbeatRepo) Get(ctx context.Context, groupID, consumerID string) (*heartbeat.Heartbeat, error) {
	m.mu.Lock()
	m.getCalls = append(m.getCalls, heartbeatGetCall{groupID: groupID, consumerID: consumerID})
	fn := m.getFn
	hb := m.heartbeat
	err := m.getErr
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, groupID, consumerID)
	}
	return hb, err
}

func (m *mockHeartbeatRepo) Register(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	return m.Upsert(ctx, groupID, consumerID, subscribedTopics)
}

func (m *mockHeartbeatRepo) Upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	m.mu.Lock()
	m.upsertCalls = append(m.upsertCalls, heartbeatUpsertCall{groupID: groupID, consumerID: consumerID, topics: subscribedTopics})
	fn := m.upsertFn
	err := m.upsertErr
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, groupID, consumerID, subscribedTopics)
	}
	return err
}

func (m *mockHeartbeatRepo) MarkOffline(ctx context.Context, groupID, consumerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markOfflineCalls = append(m.markOfflineCalls, markOfflineCall{groupID: groupID, consumerID: consumerID})
	return m.markOfflineErr
}

func (m *mockHeartbeatRepo) Delete(ctx context.Context, groupID, consumerID string) error {
	return nil
}

func (m *mockHeartbeatRepo) ServerID(context.Context) (string, error) { return "", nil }

func (m *mockHeartbeatRepo) FindActive(ctx context.Context, groupID string, timeout time.Duration) ([]*heartbeat.Heartbeat, error) {
	return nil, nil
}

func (m *mockHeartbeatRepo) FindAll(ctx context.Context, groupID string, timeout time.Duration) ([]*heartbeat.Heartbeat, error) {
	return nil, nil
}

func (m *mockHeartbeatRepo) DeleteExpired(ctx context.Context, _ string, age time.Duration, limit int) (int64, error) {
	return 0, nil
}

func (m *mockHeartbeatRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return nil
}

func (m *mockHeartbeatRepo) setHeartbeat(hb *heartbeat.Heartbeat) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.heartbeat = hb
}

func (m *mockHeartbeatRepo) getMarkOfflineCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.markOfflineCalls)
}

func (m *mockHeartbeatRepo) getUpsertCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.upsertCalls)
}

// ========== Mock Progress Repo Implementation ==========

// mockProgressRepo implements consumerprogress.Repo for testing
type mockProgressRepo struct {
	mu sync.Mutex

	// Call records
	getCommittedOffsetsCalls []getCommittedOffsetsCall
	batchCommitCalls         []batchCommitCall

	// Return value controls
	committedOffsets    []*consumerprogress.Progress
	serverID            string
	getCommittedErr     error
	batchCommitErr      error
	batchCommitWaterErr error
	onGetCommitted      func(ctx context.Context) error // 不为空时，在 GetCommittedOffsets 返回前调用
	onCommit            func() error                    // 不为空时，在 Commit 写入前调用
}

type getCommittedOffsetsCall struct {
	groupID    string
	partitions []types.PartitionInfo
}

type batchCommitCall struct {
	groupID      string
	generationID uint
	consumedIds  map[types.PartitionInfo]int64
}

func newMockProgressRepo() *mockProgressRepo {
	return &mockProgressRepo{}
}

func (m *mockProgressRepo) GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*consumerprogress.Progress, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getCommittedOffsetsCalls = append(m.getCommittedOffsetsCalls, getCommittedOffsetsCall{groupID: groupID, partitions: partitions})
	if m.onGetCommitted != nil {
		if err := m.onGetCommitted(ctx); err != nil {
			return nil, "", err
		}
	}
	return m.committedOffsets, m.serverID, m.getCommittedErr
}

func (m *mockProgressRepo) CommitOffset(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedSeq int64) error {
	return nil
}

func (m *mockProgressRepo) BatchCommitOffsets(ctx context.Context, groupID string, generationID uint, consumedIDs map[types.PartitionInfo]int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batchCommitCalls = append(m.batchCommitCalls, batchCommitCall{groupID: groupID, generationID: generationID, consumedIds: maps.Clone(consumedIDs)})
	return m.batchCommitErr
}

func (m *mockProgressRepo) Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset, _ bool) (consumerprogress.Skipped, error) {
	m.mu.Lock()
	lost := serverID != m.serverID
	m.mu.Unlock()
	if lost {
		return consumerprogress.Skipped{}, consumerprogress.ErrLost
	}
	if m.onCommit != nil {
		if err := m.onCommit(); err != nil {
			return consumerprogress.Skipped{}, err
		}
	}
	return consumerprogress.Skipped{}, m.BatchCommitOffsets(ctx, groupID, generationID, lo.MapValues(offsets, func(o consumerprogress.Offset, _ types.PartitionInfo) int64 { return o.Seq }))
}

func (m *mockProgressRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.batchCommitWaterErr
}

func (m *mockProgressRepo) CommitWithSubscriptionRegistration(ctx context.Context, groupID string, generationID uint, partition types.PartitionInfo, lastConsumedSeq, subscriptionStartWatermark int64) error {
	return nil
}

func (m *mockProgressRepo) GetLowWatermarks(ctx context.Context, _ []*topic.Topic) (map[types.PartitionInfo]int64, string, error) {
	return nil, "", nil
}

func (m *mockProgressRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return nil
}

func (m *mockProgressRepo) setCommittedOffsets(offsets []*consumerprogress.Progress) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.committedOffsets = offsets
}

func (m *mockProgressRepo) DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error {
	return nil
}

// ========== Mock Message Repo Implementation ==========

// mockMessageRepo implements message.Repo for testing
type mockMessageRepo struct {
	mu sync.Mutex

	// Call records
	fetchBatchCalls     []fetchBatchCall
	latestSeqsCallCount int

	// Return value controls
	latestSeqs       map[types.PartitionInfo]int64
	latestSeqsErr    error
	fetchedMessages  []*message.Message
	fetchMessagesErr error
	hasNew           bool
	hasNewCalls      int
	fetchBatchFn     func(context.Context, []message.FetchRequest) ([]*message.Message, error)
}

type fetchBatchCall struct {
	requests []message.FetchRequest
}

func newMockMessageRepo() *mockMessageRepo {
	return &mockMessageRepo{
		latestSeqs: make(map[types.PartitionInfo]int64),
	}
}

func (m *mockMessageRepo) CreateBatch(ctx context.Context, messages []*message.Message) error {
	return nil
}

func (m *mockMessageRepo) Fetch(ctx context.Context, topic string, partition uint, afterSeq int64, limit int) ([]*message.Message, error) {
	return nil, nil
}

func (m *mockMessageRepo) FetchBatch(ctx context.Context, _ string, _ []types.PartitionInfo, requests []message.FetchRequest) ([]*message.Message, map[types.PartitionInfo]bool, error) {
	m.mu.Lock()
	m.fetchBatchCalls = append(m.fetchBatchCalls, fetchBatchCall{requests: requests})
	fn := m.fetchBatchFn
	fetchedMessages := m.fetchedMessages
	fetchMessagesErr := m.fetchMessagesErr
	m.mu.Unlock()

	if fn != nil {
		messages, err := fn(ctx, requests)
		unread := make(map[types.PartitionInfo]bool)
		for _, r := range requests {
			unread[types.PartitionInfo{Topic: r.Topic, Partition: r.Partition}] = r.Limit <= lo.CountBy(messages, func(m *message.Message) bool { return m.Topic == r.Topic && m.Partition == r.Partition })
		}
		return messages, unread, err
	}
	return fetchedMessages, nil, fetchMessagesErr
}

func (m *mockMessageRepo) GetLatestSeq(ctx context.Context, topic string, partition uint) (int64, error) {
	return 0, nil
}

func (m *mockMessageRepo) getFetchBatchCalls() []fetchBatchCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]fetchBatchCall(nil), m.fetchBatchCalls...)
}

func (m *mockMessageRepo) GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.latestSeqsCallCount++
	return m.latestSeqs, m.latestSeqsErr
}

func (m *mockMessageRepo) getLatestSeqsCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.latestSeqsCallCount
}

func (m *mockMessageRepo) HasNew(ctx context.Context, requests []message.FetchRequest) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hasNewCalls++
	return m.hasNew, nil
}

func (m *mockMessageRepo) AssignSeqs(ctx context.Context, limit int) (int, error) {
	return 0, nil
}

func (m *mockMessageRepo) DeleteExpired(ctx context.Context, _, topic string, partition uint, maxSeq int64, retentionDate time.Time, limit int) (int64, error) {
	return 0, nil
}

// ========== Combined Mock for backward compatibility ==========

type mockConsumerRepos struct {
	heartbeat *mockHeartbeatRepo
	progress  *mockProgressRepo
	message   *mockMessageRepo
}

func newMockConsumerRepos() *mockConsumerRepos {
	return &mockConsumerRepos{
		heartbeat: newMockHeartbeatRepo(),
		progress:  newMockProgressRepo(),
		message:   newMockMessageRepo(),
	}
}

// Compile-time check that mocks implement interfaces
var (
	_ heartbeat.Repo        = (*mockHeartbeatRepo)(nil)
	_ consumerprogress.Repo = (*mockProgressRepo)(nil)
	_ message.Repo          = (*mockMessageRepo)(nil)
)

// ========== Test Cases ==========

func TestConsumerActor_NewConsumerActor(t *testing.T) {
	t.Run("creates actor with default values", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		require.NotNil(t, actor)
		assert.NotEmpty(t, actor.ID())
		// Check internal state directly since State() requires actor to be started
		assert.Equal(t, StateUninitialized, actor.stateMachine.Get())
	})

	t.Run("creates actor with custom clock and notifier", func(t *testing.T) {
		fakeClock := NewFakeClock(time.Now())
		fakeNotifier := NewFakeNotifier()
		mocks := newMockConsumerRepos()

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithNotifier(fakeNotifier))

		require.NotNil(t, actor)
		// Check internal state directly since State() requires actor to be started
		assert.Equal(t, StateUninitialized, actor.stateMachine.Get())
	})

	t.Run("sets default auto commit interval when enabled", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{
			GroupID:          "test-group",
			EnableAutoCommit: true,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		require.NotNil(t, actor)
		assert.Equal(t, 5*time.Second, actor.config.AutoCommitInterval)
	})

	t.Run("preserves custom auto commit interval", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{
			GroupID:            "test-group",
			EnableAutoCommit:   true,
			AutoCommitInterval: 10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		require.NotNil(t, actor)
		assert.Equal(t, 10*time.Second, actor.config.AutoCommitInterval)
	})
}

func TestConsumerActor_Start_Stop(t *testing.T) {
	t.Run("start and stop without subscription", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		assert.Equal(t, StateUninitialized, actor.State())

		actor.Stop()
		// After stop, actor should no longer respond
	})

	t.Run("stop is idempotent", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()

		// Multiple stops should not panic
		actor.Stop()
		actor.Stop()
		actor.Stop()
	})

	t.Run("stop before start is safe", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		actor.Stop()
		actor.Start()

		require.Equal(t, StateStopped, actor.State())
		require.Equal(t, 0, mocks.heartbeat.getMarkOfflineCallCount())
	})

	t.Run("concurrent start and stop is safe", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		const callers = 32
		start := make(chan struct{})
		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(callers)
		for i := range callers {
			go func(callStart bool) {
				defer wg.Done()
				<-start
				if callStart {
					actor.Start()
					return
				}
				actor.Stop()
			}(i%2 == 0)
		}
		close(start)
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("并发 Start/Stop 未在期限内完成")
		}
		require.Equal(t, StateStopped, actor.State())
	})
}

func TestConsumerActor_SubscribeTopics(t *testing.T) {
	t.Run("subscribing transitions state to Joining", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		// Setup mock to return nil heartbeat initially
		mocks.heartbeat.heartbeat = nil

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		assert.Equal(t, StateUninitialized, actor.State())

		actor.SubscribeTopics("test-topic")

		// State should be Joining after subscription
		assert.Equal(t, StateJoining, actor.State())
	})

	t.Run("subscribing multiple times does not change state", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		actor.SubscribeTopics("test-topic-1")
		assert.Equal(t, StateJoining, actor.State())

		// Second subscription should not restart heartbeat loop
		actor.SubscribeTopics("test-topic-2")
		assert.Equal(t, StateJoining, actor.State())
	})
}

func TestConsumerActor_State(t *testing.T) {
	t.Run("returns current state", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		assert.Equal(t, StateUninitialized, actor.State())

		actor.SubscribeTopics("test-topic")
		assert.Equal(t, StateJoining, actor.State())
	})

	t.Run("returns Stopped after stop", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		actor.Stop()

		// After stop, State() should return StateStopped
		assert.Equal(t, StateStopped, actor.State())
	})
}

func TestConsumerActor_Heartbeat_StateTransition(t *testing.T) {
	t.Run("heartbeat triggers state transition to Ready", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())
		fakeNotifier := NewFakeNotifier()

		// Setup mock to return heartbeat with assignment
		mocks.heartbeat.heartbeat = &heartbeat.Heartbeat{
			GenerationID: 1,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
			},
		}
		mocks.progress.committedOffsets = []*consumerprogress.Progress{
			{
				Topic:           "test-topic",
				Partition:       0,
				LastConsumedSeq: 100,
			},
		}

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithNotifier(fakeNotifier))

		actor.Start()
		defer actor.Stop()

		// Subscribe to start heartbeat loop
		actor.SubscribeTopics("test-topic")

		// After subscription, state should be Joining or Ready (if heartbeat already processed)
		initialState := actor.State()
		assert.True(t, initialState == StateJoining || initialState == StateReady,
			"Initial state should be Joining or Ready, got %s", initialState)

		// Advance clock to trigger heartbeat
		fakeClock.Advance(2 * time.Second)

		// Wait a bit for the heartbeat to process
		time.Sleep(50 * time.Millisecond)

		// State should transition based on heartbeat response
		// Since GenerationID changed from 0 to 1, rebalance should occur
		state := actor.State()
		assert.True(t, state == StateReady || state == StateJoining,
			"State should be Ready or Joining, got %s", state)
	})

	t.Run("heartbeat error does not crash actor", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		// Setup mock to return error on heartbeat
		mocks.heartbeat.upsertErr = errors.New("database connection lost")

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		actor.SubscribeTopics("test-topic")

		// Advance clock to trigger heartbeat
		fakeClock.Advance(2 * time.Second)
		time.Sleep(50 * time.Millisecond)

		// Actor should still be running, state should still be Joining
		assert.Equal(t, StateJoining, actor.State())
	})
}

func TestConsumerActor_HeartbeatOperationTimeoutKeepsActorResponsive(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	upsertStarted := make(chan struct{})
	var startedOnce sync.Once
	mocks.heartbeat.upsertFn = func(ctx context.Context, _, _ string, _ []string) error {
		startedOnce.Do(func() { close(upsertStarted) })
		<-ctx.Done()
		return ctx.Err()
	}

	actor := NewConsumerActor(ConsumerConfig{
		GroupID:                   "test-group",
		HeartbeatInterval:         time.Second,
		HeartbeatOperationTimeout: 20 * time.Millisecond,
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))
	actor.Start()
	t.Cleanup(actor.Close)
	actor.SubscribeTopics("test-topic")

	select {
	case <-upsertStarted:
	case <-time.After(time.Second):
		t.Fatal("心跳 Upsert 未开始")
	}
	require.Eventually(t, func() bool {
		return actor.State() == StateJoining
	}, time.Second, 10*time.Millisecond, "心跳超时后 actor 应继续响应命令")
}

func TestConsumerActor_CloseCancelsBlockedHeartbeat(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	upsertStarted := make(chan struct{})
	mocks.heartbeat.upsertFn = func(ctx context.Context, _, _ string, _ []string) error {
		close(upsertStarted)
		<-ctx.Done()
		return ctx.Err()
	}

	actor := NewConsumerActor(ConsumerConfig{
		GroupID:                   "test-group",
		HeartbeatInterval:         time.Second,
		HeartbeatOperationTimeout: time.Hour,
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))
	actor.Start()
	actor.SubscribeTopics("test-topic")

	select {
	case <-upsertStarted:
	case <-time.After(time.Second):
		t.Fatal("心跳 Upsert 未开始")
	}

	closeDone := make(chan struct{})
	go func() {
		actor.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second): // 语句可能已发出，先等待片刻，见 handleHeartbeat
		t.Fatal("Close 未取消阻塞的心跳")
	}
	require.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
}

func TestConsumerActor_Poll_NotReady(t *testing.T) {
	t.Run("Poll returns error when state is Uninitialized", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		messages, err := actor.Poll(ctx, 50*time.Millisecond)
		require.Error(t, err)
		assert.Nil(t, messages)

		var rebalanceErr *ErrRebalanceInProgress
		assert.True(t, errors.As(err, &rebalanceErr))
	})

	t.Run("Poll returns error when state is Joining", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		actor.SubscribeTopics("test-topic")
		assert.Equal(t, StateJoining, actor.State())

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		messages, err := actor.Poll(ctx, 50*time.Millisecond)
		require.Error(t, err)
		assert.Nil(t, messages)

		var rebalanceErr *ErrRebalanceInProgress
		assert.True(t, errors.As(err, &rebalanceErr))
	})

	t.Run("Poll returns error when state is Rebalancing", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Manually set state to Rebalancing for testing
		actor.stateMachine.forceSetState(StateRebalancing)

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()

		messages, err := actor.Poll(ctx, 50*time.Millisecond)
		require.Error(t, err)
		assert.Nil(t, messages)

		var rebalanceErr *ErrRebalanceInProgress
		assert.True(t, errors.As(err, &rebalanceErr))
	})

	t.Run("Poll returns error when context is cancelled", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		messages, err := actor.Poll(ctx, 50*time.Millisecond)
		require.Error(t, err)
		assert.Nil(t, messages)
		assert.True(t, errors.Is(err, context.Canceled))
	})
}

func TestConsumerActor_Poll_Ready(t *testing.T) {
	t.Run("Poll returns empty when no messages", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())
		fakeNotifier := NewFakeNotifier()
		fakeNotifier.SetHealthy(false) // Disable notifier to avoid blocking

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithNotifier(fakeNotifier))

		actor.Start()
		defer actor.Stop()

		// Manually set up Ready state with assignment
		actor.stateMachine.forceSetState(StateReady)

		actor.assignment = []types.PartitionInfo{
			{Topic: "test-topic", Partition: 0},
		}
		actor.generationID = 1

		// Setup mock to return empty messages
		mocks.message.fetchedMessages = []*message.Message{}

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		// Advance clock to trigger timeout in waitForNotification
		go func() {
			time.Sleep(10 * time.Millisecond)
			fakeClock.Advance(100 * time.Millisecond)
		}()

		messages, err := actor.Poll(ctx, 50*time.Millisecond)
		require.NoError(t, err)
		assert.Empty(t, messages)
	})
}

func TestConsumerActor_Close(t *testing.T) {
	t.Run("close transitions through Stopping to Stopped", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()

		actor.Close()

		assert.Equal(t, StateStopped, actor.State())
		assert.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
	})

	t.Run("close with auto commit performs final commit", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		mocks.progress.committedOffsets = []*consumerprogress.Progress{}

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:            "test-group",
			EnableAutoCommit:   true,
			AutoCommitInterval: 10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()

		// Manually set up Ready state with some offsets to commit
		actor.stateMachine.forceSetState(StateReady)

		actor.offsetsToCommit = map[types.PartitionInfo]position{
			{Topic: "test-topic", Partition: 0}: {seq: 100},
		}
		actor.generationID = 1

		actor.Close()

		// Check that commit was called
		mocks.progress.mu.Lock()
		commitCalls := len(mocks.progress.batchCommitCalls)
		mocks.progress.mu.Unlock()

		assert.GreaterOrEqual(t, commitCalls, 1, "should have called commit at least once")
	})

	t.Run("close is idempotent", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()

		// First close
		actor.Close()

		// Wait a bit to ensure stopCh is fully closed
		time.Sleep(10 * time.Millisecond)

		// Subsequent Close() calls should return immediately (stopCh is closed)
		// Use goroutines with timeout to ensure we don't block forever
		done := make(chan struct{})
		go func() {
			actor.Close()
			close(done)
		}()

		select {
		case <-done:
			// OK, Close returned
		case <-time.After(100 * time.Millisecond):
			t.Fatal("Second Close() call blocked")
		}

		// Use internal state machine since State() would return StateStopped via stopCh select
		assert.Equal(t, StateStopped, actor.stateMachine.Get())
		// MarkConsumerOffline should only be called once
		assert.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
	})

	t.Run("close from Joining state", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()

		actor.SubscribeTopics("test-topic")
		assert.Equal(t, StateJoining, actor.State())

		actor.Close()

		assert.Equal(t, StateStopped, actor.State())
	})
}

func TestConsumerActor_Close_ConcurrentCalls(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{
		GroupID: "test-group",
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	actor.Start()

	const callers = 32
	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			<-start
			actor.Close()
		}()
	}
	close(start)
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("并发 Close 未在期限内完成")
	}
	require.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
}

func TestConsumerActor_Stop_ConcurrentCalls(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{
		GroupID: "test-group",
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	actor.Start()

	const callers = 32
	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			<-start
			actor.Stop()
		}()
	}
	close(start)
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("并发 Stop 未在期限内完成")
	}
	require.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
}

func TestConsumerActor_CloseAndStopShareShutdown(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{
		GroupID: "test-group",
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	actor.Start()

	const callers = 32
	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := range callers {
		go func(useClose bool) {
			defer wg.Done()
			<-start
			if useClose {
				actor.Close()
				return
			}
			actor.Stop()
		}(i%2 == 0)
	}
	close(start)
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("混合 Close/Stop 未在期限内完成")
	}
	require.Equal(t, 1, mocks.heartbeat.getMarkOfflineCallCount())
}

func TestConsumerActor_Acknowledge(t *testing.T) {
	t.Run("acknowledge updates offsets to commit", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		p0 := types.PartitionInfo{Topic: "test-topic", Partition: 0}
		p1 := types.PartitionInfo{Topic: "test-topic", Partition: 1}
		actor.assignment = []types.PartitionInfo{p0, p1}
		actor.Start()
		defer actor.Stop()

		messages := []ConsumerMessage{
			{Topic: "test-topic", Partition: 0, ID: 30, Seq: 10},
			{Topic: "test-topic", Partition: 0, ID: 3, Seq: 20},
			{Topic: "test-topic", Partition: 1, ID: 50, Seq: 5},
			{Topic: "test-topic", Partition: 2, ID: 60, Seq: 9}, // 未分配的分区应被忽略
		}

		actor.Acknowledge(messages...)

		// Allow time for the command to be processed
		time.Sleep(50 * time.Millisecond)

		// Verify offsets are tracked (max per partition)
		assert.Equal(t, map[types.PartitionInfo]position{p0: {seq: 20}, p1: {seq: 5}}, actor.offsetsToCommit)
		assert.Empty(t, actor.consumedSeqs, "手动提交模式下，提交前拉取位置不前进")
	})

	t.Run("acknowledge ignores messages without seq", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		actor := NewConsumerActor(ConsumerConfig{GroupID: "test-group"},
			WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(NewFakeClock(time.Now())))
		actor.Start()

		actor.Acknowledge(ConsumerMessage{Topic: "test-topic", Partition: 0, ID: 10})
		actor.Stop()

		assert.Empty(t, actor.offsetsToCommit)
	})

	t.Run("acknowledge with empty messages does nothing", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Should not panic or block
		actor.Acknowledge()

		time.Sleep(50 * time.Millisecond)
		assert.Empty(t, actor.offsetsToCommit)
	})
}

// 数据库可能丢失了最近的事务时，内存中的位置不再可信，一律退回数据库中的进度。没有新消息时不会有提交，因此心跳时也须核对。
func TestConsumerActor_ProgressLost(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	mocks := newMockConsumerRepos()
	server := func(id string, generation uint, seq int64) {
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 5, AssignedPartitions: []types.PartitionInfo{p}, ServerID: id})
		mocks.progress.setCommittedOffsets([]*consumerprogress.Progress{{Topic: "t", LastConsumedSeq: seq, GenerationID: generation}})
		mocks.progress.mu.Lock()
		defer mocks.progress.mu.Unlock()
		mocks.progress.serverID = id
	}
	server("a", 5, 100)
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Hour, EnableAutoCommit: true, AutoCommitInterval: time.Hour}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	actor.Start()
	defer actor.Stop()
	actor.SubscribeTopics("t")
	require.Eventually(t, actor.IsReady, time.Second, 5*time.Millisecond)
	beat := func() {
		cmd := NewHeartbeatCmd(context.Background())
		result, err := sendCmd(actor, cmd, cmd.ResultChan())
		require.NoError(t, errors.Join(result, err))
	}
	rebalance := func(partitions ...types.PartitionInfo) {
		cmd := NewRebalanceCmd(context.Background(), 5, partitions)
		result, err := sendCmd(actor, cmd, cmd.ResultChan())
		require.NoError(t, errors.Join(result, err))
	}
	snapshot := func() PollSnapshotResult {
		cmd := NewPollSnapshotCmd(context.Background(), nil, 0)
		snap, err := sendCmd(actor, cmd, cmd.ResultChan())
		require.NoError(t, err)
		return snap
	}
	reads := func() int {
		mocks.progress.mu.Lock()
		defer mocks.progress.mu.Unlock()
		return len(mocks.progress.getCommittedOffsetsCalls)
	}
	message := func(seq int64) ConsumerMessage {
		return ConsumerMessage{Topic: "t", Seq: seq, delivery: &delivery{epoch: snapshot().Epoch}}
	}

	before := reads()
	beat()
	require.Equal(t, before, reads(), "实例不变时不应重复读取进度")

	actor.Acknowledge(message(110)) // 尚未写入，其处理结果可能已随切换丢失
	late, stale := message(120), snapshot()
	server("b", 5, 100)
	beat()
	require.EqualValues(t, 100, snapshot().Offsets[p])
	actor.Acknowledge(late)
	require.EqualValues(t, 100, snapshot().Offsets[p], "切换之前投递的消息不能再确认")
	cmd := NewPollSnapshotCmd(context.Background(), []*consumerprogress.Progress{{Topic: "t", LastConsumedSeq: 110, GenerationID: 5}}, stale.Epoch)
	snap, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)
	require.EqualValues(t, 100, snap.Offsets[p], "切换之前读到的进度不能再使用")
	require.NoError(t, actor.CommitSync(context.Background()))
	mocks.progress.mu.Lock()
	require.Empty(t, mocks.progress.batchCommitCalls)
	mocks.progress.mu.Unlock()
	actor.Acknowledge(message(130), ConsumerMessage{Topic: "t", Seq: 140, delivery: late.delivery})
	require.EqualValues(t, 130, snapshot().Offsets[p])

	server("c", 5, 100) // 由提交发现，即使数据库中的进度没有变小
	require.ErrorIs(t, actor.CommitSync(context.Background()), consumerprogress.ErrLost)
	require.EqualValues(t, 100, snapshot().Offsets[p])
	require.NoError(t, actor.CommitSync(context.Background()))

	// 同一实例上进度变小，如崩溃后丢失了最近的事务
	epoch := snapshot().Epoch
	server("c", 5, 50)
	rebalance(p)
	require.Equal(t, epoch+1, snapshot().Epoch)

	// 没有分区时不核对，但之后分到分区时须能发现
	rebalance()
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 5, ServerID: "d"})
	before = reads()
	beat()
	beat()
	require.LessOrEqual(t, reads(), before)
	server("d", 5, 50)
	beat()
	epoch = snapshot().Epoch
	actor.Stop()
	require.Equal(t, epoch, actor.validEpoch[p])
}

// 事务中的提交被拒绝后，涉及的投递全部作废，其中的消息重新投递；此前投递的不能再提交，否则会越过随事务回滚的消息。
func TestConsumerActor_RejectedCommit(t *testing.T) {
	p, q, r := types.PartitionInfo{Topic: "t"}, types.PartitionInfo{Topic: "t", Partition: 1}, types.PartitionInfo{Topic: "t", Partition: 2}
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	assign := func(generation uint, partitions ...types.PartitionInfo) {
		t.Helper()
		require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), generation, partitions))
	}
	deliver := func() *delivery { return &delivery{id: rand.Int64(), epoch: actor.epoch} }
	rejected := func(offsets acked) error { return actor.handlePrepareCommit(prepare(true, offsets)).Rejected }
	assign(5, q, r)
	dp, dq, dr := deliver(), deliver(), deliver()
	require.NoError(t, rejected(acked{{q, dq}: 5}))
	actor.delivered[q] = deliveredState{maxSeq: 20, last: dq}
	before := actor.handlePollSnapshot(nil, 0)
	require.ErrorIs(t, rejected(acked{{p, dp}: 10, {q, dq}: 10}), errPartitionRevoked)
	require.ErrorIs(t, rejected(acked{{q, dq}: 20}), errOutdated, "同一次投递中的下一批")
	require.NoError(t, rejected(acked{{r, dr}: 10}), "不影响其他分区")

	// 立即重新投递，并先查询已提交到哪里：同一次投递中较早的一批可能已提交
	after := actor.handlePollSnapshot(nil, 0)
	_, ok := actor.uncommitted(before, q)
	require.True(t, ok, "作废之前的快照")
	_, ok = actor.uncommitted(after, q)
	require.False(t, ok)
	require.Contains(t, after.Unconfirmed, q)

	again := deliver()
	require.ErrorIs(t, rejected(acked{{q, dq}: 20}), errOutdated)
	require.NoError(t, rejected(acked{{q, again}: 10}), "已作废的再次提交，不得使重新投递的也作废")

	assign(6, q, r)
	require.NoError(t, rejected(acked{{q, again}: 20, {r, dr}: 20}), "一直持有")
	assign(7, q)
	assign(8, q, r)
	require.ErrorIs(t, rejected(acked{{r, dr}: 20}), errOutdated, "曾移走")
}

// 分区已移走而无法得知新的分配时（如心跳写不进去），被拒绝的消息不得立即重新投递，否则会不停地处理、被拒绝
func TestConsumerActor_StaleCommitThrottled(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	for name, unreachable := range map[string]bool{"无法得知": true, "已得知": false} {
		t.Run(name, func(t *testing.T) {
			mocks := newMockConsumerRepos()
			actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
			require.NoError(t, actor.stateMachine.Transition(StateJoining))
			actor.topics = []string{"t"}
			mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 5, AssignedPartitions: []types.PartitionInfo{p}})
			require.NoError(t, actor.handleHeartbeat(context.Background()))
			require.True(t, actor.stateMachine.Is(StateReady))
			d := &delivery{id: 1, epoch: actor.epoch}
			actor.delivered[p] = deliveredState{maxSeq: 10, last: d}
			offsets := acked{{p, d}: 10}
			pending := actor.handlePrepareCommit(prepare(true, offsets))
			require.NoError(t, pending.Rejected)

			mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 6, AssignedPartitions: []types.PartitionInfo{p}})
			if unreachable {
				mocks.heartbeat.upsertErr = errors.New("心跳写入失败")
			}
			cmd := NewCommitFailedCmd(context.Background(), pending, offsets)
			cmd.Stale = true
			_ = actor.handleCommitFailed(context.Background(), cmd)
			require.ErrorIs(t, actor.handlePrepareCommit(prepare(true, offsets)).Rejected, errOutdated)
			_, waiting := actor.uncommitted(actor.handlePollSnapshot(nil, 0), p)
			require.Equal(t, unreachable, waiting)
		})
	}
}

// 同一次投递中较早的消息较晚处理完，此时进度已由它自己写入，必须接受，否则业务会丢失，但仍须由数据库核对进度没有变小；
// 已由其他投递写入的则由数据库判断。
func TestConsumerActor_LateCommitInTx(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	for name, advance := range map[string]func(*ConsumerActor, *delivery, int64){
		"事务中提交": func(actor *ConsumerActor, d *delivery, seq int64) {
			require.Contains(t, actor.handlePrepareCommit(prepare(true, acked{{p, d}: seq})).Offsets, p)
			actor.handlePollSnapshot([]*consumerprogress.Progress{{Topic: "t", LastConsumedSeq: seq, LastDelivery: d.id}}, actor.epoch)
		},
		"重新均衡时读到": func(actor *ConsumerActor, d *delivery, seq int64) {
			require.Contains(t, actor.handlePrepareCommit(prepare(true, acked{{p, d}: seq})).Offsets, p)
			actor.progressRepo.(*mockProgressRepo).setCommittedOffsets([]*consumerprogress.Progress{{Topic: "t", LastConsumedSeq: seq, LastDelivery: d.id}})
			require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), actor.generationID+1, []types.PartitionInfo{p}))
		},
		"事务外提交": func(actor *ConsumerActor, d *delivery, seq int64) {
			actor.handleUpdateOffsets(acked{{p, d}: seq}, false)
			actor.handleCommitted(actor.handlePrepareCommit(prepare(false, acked{{p, d}: seq})))
		},
	} {
		t.Run(name, func(t *testing.T) {
			mocks := newMockConsumerRepos()
			actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
			require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), 5, []types.PartitionInfo{p}))
			slow := &delivery{id: 1, epoch: actor.epoch}
			redelivered := &delivery{id: 2, epoch: actor.epoch}
			advance(actor, redelivered, 10)
			next := &delivery{id: 3, base: 10, epoch: actor.epoch}
			advance(actor, next, 20)
			require.EqualValues(t, 20, actor.consumedSeqs[p])

			for d, seq := range map[*delivery]int64{redelivered: 5, next: 15} {
				pending := actor.handlePrepareCommit(prepare(true, acked{{p, d}: seq}))
				require.NoError(t, pending.Rejected)
				require.True(t, pending.Offsets[p].written)
				require.EqualValues(t, seq, pending.Offsets[p].floor)
			}
			pending := actor.handlePrepareCommit(prepare(true, acked{{p, slow}: 5}))
			require.NoError(t, pending.Rejected)
			require.EqualValues(t, 5, pending.Offsets[p].seq)
			require.False(t, pending.Offsets[p].written)

			// 投递已作废或分区已移走，同样必须接受；此前提交过较晚的而不知结果的，由数据库中的标识判断
			unsure := &delivery{id: 4, base: 20, epoch: actor.epoch}
			require.Contains(t, actor.handlePrepareCommit(prepare(true, acked{{p, unsure}: 40})).Offsets, p)
			late := func(written bool) {
				t.Helper()
				for d, seq := range map[*delivery]int64{next: 15, unsure: 30} {
					pending := actor.handlePrepareCommit(prepare(true, acked{{p, d}: seq}))
					require.NoError(t, pending.Rejected)
					require.Equal(t, written && d == next, pending.Offsets[p].written)
					require.EqualValues(t, seq, pending.Offsets[p].floor)
					require.Error(t, pending.Offsets[p].late)
				}
				require.Error(t, actor.handlePrepareCommit(prepare(true, acked{{p, next}: 25})).Rejected, "没有提交过较晚的")
			}
			actor.reject(acked{{p, next}: 20, {p, unsure}: 40}, false)
			late(true)
			assign := func(partitions ...types.PartitionInfo) {
				t.Helper()
				require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), actor.generationID+1, partitions))
			}
			progress := func(seq int64, by *delivery) {
				mocks.progress.setCommittedOffsets([]*consumerprogress.Progress{{Topic: "t", LastConsumedSeq: seq, LastDelivery: by.id}})
			}
			other := &delivery{id: 99}
			progress(20, other)
			assign()
			late(true)
			assign(p)
			late(true)
			// 进度可能已随故障切换丢失，或已改小，此前写入过也不算数，除非重新读到的进度仍是它写入的
			mocks.progress.serverID = "b"
			assign(p)
			late(false)
			progress(20, next)
			assign(p)
			late(true)
			progress(10, other)
			assign(p)
			late(false)
		})
	}
}

// 数据库只是偶尔很慢时，前面的写入失败不得使其他排队的提交也失败。
func TestConsumerActor_Commit_QueuedAfterSlowFailures(t *testing.T) {
	mocks := newMockConsumerRepos()
	started := make(chan struct{})
	writes := 0
	mocks.progress.onCommit = func() error { // 同时只有一个在写入
		if writes++; writes > 2 {
			return nil
		}
		if writes == 1 {
			close(started)
		}
		time.Sleep(1200 * time.Millisecond)
		return errors.New("invalid connection")
	}
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(NewFakeClock(time.Now())))
	for p := range uint(5) {
		actor.assignment = append(actor.assignment, types.PartitionInfo{Topic: "t", Partition: p})
	}
	actor.generationID = 1
	actor.Start()
	defer actor.Stop()
	var failed atomic.Int32
	commit := func(p uint) {
		if actor.commitMessages(context.Background(), []ConsumerMessage{{Topic: "t", Partition: p, Seq: 1}}) != nil {
			failed.Add(1)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { commit(0) })
	<-started
	for p := uint(1); p < 5; p++ {
		wg.Go(func() { commit(p) })
	}
	wg.Wait()
	assert.EqualValues(t, 2, failed.Load(), "只有执行写入的两个提交应失败")
}

// 使用自定义 Waiter 且已等满 timeout 时，若重新均衡一直失败，Poll 不得空转。
func TestConsumerActor_Poll_CustomWaiterNoSpin(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Hour}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithWaiter(NoopWaiter{}))
	actor.Start()
	defer actor.Stop()
	actor.SubscribeTopics("t")
	rebalance := func(generation uint) {
		cmd := NewRebalanceCmd(context.Background(), generation, []types.PartitionInfo{{Topic: "t"}})
		_, _ = sendCmd(actor, cmd, cmd.ResultChan())
	}
	poll := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := actor.Poll(ctx, timeout)
		return err
	}
	rebalance(1)
	require.ErrorIs(t, poll(time.Hour), context.DeadlineExceeded) // 已累计等待 200ms

	mocks.progress.onGetCommitted = func(context.Context) error { return errors.New("db down") }
	rebalance(2)
	polls := 0
	for start := time.Now(); time.Since(start) < 500*time.Millisecond; polls++ {
		require.Error(t, poll(200*time.Millisecond))
	}
	assert.LessOrEqual(t, polls, 6)
}

// 回调内与另一个 goroutine 同时调用 Close 时，不得互相等待。
func TestConsumerActor_Close_InsideAndOutsideCallback(t *testing.T) {
	mocks := newMockConsumerRepos()
	for range 2000 {
		actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
		actor.Start()
		inCallback, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			actor.deliver(nil, func([]ConsumerMessage) {
				close(inCallback)
				actor.Close()
			})
		}()
		<-inCallback
		closed := make(chan struct{})
		go func() { defer close(closed); actor.Close() }()
		for _, ch := range []chan struct{}{done, closed} {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Fatal("死锁")
			}
		}
		require.Equal(t, StateStopped, actor.State())
	}
}

func TestConsumerActor_CommitSync(t *testing.T) {
	t.Run("commit sync commits pending offsets", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Setup offsets to commit
		actor.assignment = []types.PartitionInfo{{Topic: "test-topic", Partition: 0}}
		actor.offsetsToCommit = map[types.PartitionInfo]position{
			{Topic: "test-topic", Partition: 0}: {seq: 100},
		}
		actor.generationID = 1

		err := actor.CommitSync(context.Background())
		require.NoError(t, err)

		// Verify commit was called
		mocks.progress.mu.Lock()
		require.Len(t, mocks.progress.batchCommitCalls, 1)
		assert.Equal(t, "test-group", mocks.progress.batchCommitCalls[0].groupID)
		assert.Equal(t, uint(1), mocks.progress.batchCommitCalls[0].generationID)
		mocks.progress.mu.Unlock()
	})

	t.Run("commit sync with no pending offsets succeeds", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		err := actor.CommitSync(context.Background())
		require.NoError(t, err)

		// No commit should be called
		mocks.progress.mu.Lock()
		assert.Empty(t, mocks.progress.batchCommitCalls)
		mocks.progress.mu.Unlock()
	})

	t.Run("commit sync returns error on failure", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		mocks.progress.batchCommitErr = errors.New("commit failed")
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		actor.assignment = []types.PartitionInfo{{Topic: "test-topic", Partition: 0}}
		actor.offsetsToCommit = map[types.PartitionInfo]position{
			{Topic: "test-topic", Partition: 0}: {seq: 100},
		}

		err := actor.CommitSync(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "commit failed")
	})
}

func TestConsumerActor_IsReady(t *testing.T) {
	t.Run("returns false when not in Ready state", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		assert.False(t, actor.IsReady())
	})

	t.Run("returns false when Ready but no partitions assigned", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Manually set state to Ready without assignments
		actor.stateMachine.forceSetState(StateReady)

		assert.False(t, actor.IsReady())
	})

	t.Run("returns true when Ready with partitions assigned", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Manually set state to Ready with assignments
		actor.stateMachine.forceSetState(StateReady)

		actor.assignment = []types.PartitionInfo{
			{Topic: "test-topic", Partition: 0},
			{Topic: "test-topic", Partition: 1},
		}

		assert.True(t, actor.IsReady())
	})
}

func TestConsumerActor_Rebalance(t *testing.T) {
	t.Run("rebalance updates generation and assignment", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())
		fakeNotifier := NewFakeNotifier()

		// Setup mock for rebalance - start with generation 1
		mocks.heartbeat.heartbeat = &heartbeat.Heartbeat{
			GenerationID: 1,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
			},
		}
		mocks.progress.committedOffsets = []*consumerprogress.Progress{
			{Topic: "test-topic", Partition: 0, LastConsumedSeq: 100},
		}

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithNotifier(fakeNotifier))

		actor.Start()
		defer actor.Stop()

		// Subscribe to trigger first heartbeat
		actor.SubscribeTopics("test-topic")
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// Verify state is Ready after first heartbeat with assignment
		state := actor.State()
		assert.Equal(t, StateReady, state)

		// Now update mock to return generation 2
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
			GenerationID: 2,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
				{Topic: "test-topic", Partition: 1},
			},
		})
		mocks.progress.setCommittedOffsets([]*consumerprogress.Progress{
			{Topic: "test-topic", Partition: 0, LastConsumedSeq: 100},
			{Topic: "test-topic", Partition: 1, LastConsumedSeq: 200},
		})

		// Trigger another heartbeat to detect generation change
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// Verify state is still Ready after rebalance
		state = actor.State()
		assert.Equal(t, StateReady, state)

		// Verify notifier received unsubscribe and subscribe calls during rebalance
		// This indirectly verifies that rebalance occurred
		assert.GreaterOrEqual(t, len(fakeNotifier.GetSubscribeCalls()), 2)
	})

	t.Run("rebalance failure restores state and allows retry", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		// Setup mock - 第一次心跳成功，获得分配
		mocks.heartbeat.heartbeat = &heartbeat.Heartbeat{
			GenerationID: 1,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
			},
		}
		mocks.progress.committedOffsets = []*consumerprogress.Progress{
			{Topic: "test-topic", Partition: 0, LastConsumedSeq: 100},
		}

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		// Subscribe 并等待第一次心跳完成，进入 Ready 状态
		actor.SubscribeTopics("test-topic")
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		require.Equal(t, StateReady, actor.State())
		require.Equal(t, uint(1), actor.generationID)

		// 设置 generation 2，但让 GetCommittedOffsets 失败
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
			GenerationID: 2,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
				{Topic: "test-topic", Partition: 1},
			},
		})
		mocks.progress.mu.Lock()
		mocks.progress.getCommittedErr = errors.New("database connection lost")
		mocks.progress.mu.Unlock()

		// 触发心跳，重平衡应该失败
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// 重平衡失败后进入 Joining，暂停旧分区消费并等待心跳重试。
		assert.Equal(t, StateJoining, actor.State())
		// generation 应该保持不变，因为重平衡失败了
		assert.Equal(t, uint(1), actor.generationID, "generation 应该保持不变")
		pollCtx, cancelPoll := context.WithTimeout(context.Background(), time.Second)
		_, pollErr := actor.Poll(pollCtx, 0)
		cancelPoll()
		var rebalanceErr *ErrRebalanceInProgress
		require.ErrorAs(t, pollErr, &rebalanceErr)

		// 现在修复错误，让重平衡成功
		mocks.progress.mu.Lock()
		mocks.progress.getCommittedErr = nil
		mocks.progress.committedOffsets = []*consumerprogress.Progress{
			{Topic: "test-topic", Partition: 0, LastConsumedSeq: 100},
			{Topic: "test-topic", Partition: 1, LastConsumedSeq: 200},
		}
		mocks.progress.mu.Unlock()

		// 再次触发心跳，这次重平衡应该成功
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// 验证重平衡成功
		assert.Equal(t, StateReady, actor.State())
		assert.Equal(t, uint(2), actor.generationID, "generation 应该更新为 2")
		assert.Len(t, actor.assignment, 2, "应该有 2 个分区分配")
	})
}

func TestConsumerActor_ConsumeFromLatestPausesWhenLatestIDLookupFails(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	partition := types.PartitionInfo{Topic: "test-topic", Partition: 0}
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       1,
		AssignedPartitions: []types.PartitionInfo{partition},
	})
	mocks.message.latestSeqsErr = errors.New("latest ID query failed")

	actor := NewConsumerActor(ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: time.Second,
		ConsumeStrategy:   ConsumeFromLatest,
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))
	actor.Start()
	defer actor.Close()
	actor.SubscribeTopics("test-topic")

	require.Eventually(t, func() bool {
		return mocks.message.getLatestSeqsCallCount() > 0 && actor.State() == StateJoining
	}, time.Second, 10*time.Millisecond)
	pausedState := getActorState(t, actor)
	require.Equal(t, uint(0), pausedState.GenerationID)
	require.Empty(t, pausedState.Assignment)

	mocks.message.mu.Lock()
	mocks.message.latestSeqsErr = nil
	mocks.message.latestSeqs[partition] = 42
	mocks.message.mu.Unlock()

	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.State == StateReady && state.GenerationID == 1
	}, 3*time.Second, 50*time.Millisecond)

	_, err := actor.Poll(context.Background(), 0)
	require.NoError(t, err)
	requests := mocks.message.getFetchBatchCalls()
	require.NotEmpty(t, requests)
	require.Equal(t, int64(42), requests[len(requests)-1].requests[0].AfterSeq, "seq=42 是历史消息，不应投递")
}

// TestBug_CoordinatorRaceWindow 复现 coordinator 两阶段提交竞态导致消费者永久卡死的 bug。
//
// Bug 根因：coordinator 的 rebalance 分两个独立事务执行：
//
//	事务1: IncrementGenerationID (generation 508 → 509)
//	事务2: UpdateAssignments    (写入分区分配)
//
// 消费者心跳恰好落在事务1和事务2之间的窗口时：
//   - Get() 读到 generation_id=509（事务1已提交）
//   - 但 assigned_partitions=[]（事务2还没提交）
//   - doRebalance(509, []) 成功执行：generationID=509, assignment=[], state=Ready
//   - 事务2之后提交，数据库里有分区，但消费者内存里分区为空
//   - 此后每次心跳: dbGen(509) == currentGen(509) → 直接 return，永远不再触发 rebalance
//   - IsReady() 永远返回 false（state=Ready 但 assignment 为空）
func TestBug_CoordinatorRaceWindow(t *testing.T) {
	t.Run("heartbeat with empty partitions during coordinator two-phase commit self-heals", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		// 初始状态：消费者刚订阅，数据库里 generation=0，分区为空
		mocks.heartbeat.heartbeat = &heartbeat.Heartbeat{
			GenerationID:       0,
			AssignedPartitions: []types.PartitionInfo{},
		}

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 1 * time.Second,
			ConsumeStrategy:   ConsumeFromEarliest,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()
		actor.SubscribeTopics("test-topic")

		// 首次心跳：dbGen=0 == currentGen=0，不触发 rebalance，消费者保持 Joining
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)
		require.Equal(t, StateJoining, getActorState(t, actor).State, "首次心跳后应仍在 Joining 状态")

		// ====== 模拟 coordinator 竞态窗口 ======
		// 事务1完成：IncrementGenerationID，generation 0→509
		// 事务2未完成：UpdateAssignments 还没执行
		// 此时消费者心跳读到：generation_id=509 但 assigned_partitions=[]
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
			GenerationID:       509,
			AssignedPartitions: []types.PartitionInfo{}, // 竞态窗口：分区还未写入
		})

		// 触发心跳：dbGen=509 != currentGen=0 → 触发 doRebalance(509, [])
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// doRebalance 使用空分区成功完成：state=Ready，但 assignment=[]
		midState := getActorState(t, actor)
		require.Equal(t, StateReady, midState.State, "doRebalance(509,[]) 后状态变为 Ready")
		require.Equal(t, uint(509), midState.GenerationID, "generationID 已更新为 509")
		require.Empty(t, midState.Assignment, "分区为空（竞态窗口中拿到的是空分区）")

		// ====== 事务2完成：coordinator 写入了实际的分区分配 ======
		// 数据库：generation_id=509, assigned_partitions=[p0]
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
			GenerationID: 509, // generation 没有再次变化
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
			},
		})

		// ====== 验证自愈：generation 未变但 assignment 与数据库不一致时，心跳触发自愈同步 ======
		// （历史 bug：旧实现只比较 generation，此场景会永久卡死在空 assignment，需重启恢复）
		require.Eventually(t, func() bool {
			fakeClock.Advance(2 * time.Second)
			state := getActorState(t, actor)
			return state.State == StateReady && state.GenerationID == 509 && len(state.Assignment) == 1
		}, 3*time.Second, 50*time.Millisecond, "同代际 assignment 偏差应通过心跳自愈，恢复 [p0]")
		assert.True(t, actor.IsReady(), "自愈后 IsReady() 应返回 true")

		// ====== 验证修复：当 coordinator 再次触发 rebalance（gen 变化），消费者能正常恢复 ======
		// 修复后，coordinator 端合并了两个事务，不再出现 gen 增加但 partition 未更新的中间态。
		// 这里模拟正常的下一次 rebalance（gen 510，有分区）
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
			GenerationID: 510,
			AssignedPartitions: []types.PartitionInfo{
				{Topic: "test-topic", Partition: 0},
			},
		})
		mocks.progress.setCommittedOffsets([]*consumerprogress.Progress{
			{Topic: "test-topic", Partition: 0, LastConsumedSeq: 0},
		})

		// 触发心跳：gen=510 != currentGen=509，触发 doRebalance(510, [p0])
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// 修复后验证：消费者能通过下一次 rebalance 自愈
		finalState := getActorState(t, actor)
		assert.Equal(t, StateReady, finalState.State, "下一次 rebalance 后应恢复 Ready")
		assert.Equal(t, uint(510), finalState.GenerationID, "generation 更新为 510")
		assert.Len(t, finalState.Assignment, 1, "分区分配已恢复")
		assert.True(t, actor.IsReady(), "IsReady() 应返回 true")
	})
}

// blockingWaiter 测试用 Waiter：Wait() 被调用时向 waitCalled 发信号（用于确认
// Poll 已进入等待，消除 sleep 竞态），返回的 channel 由测试通过 release 控制
type blockingWaiter struct {
	waitCalled chan struct{}
	release    chan struct{}
}

func newBlockingWaiter() *blockingWaiter {
	return &blockingWaiter{
		waitCalled: make(chan struct{}, 10),
		release:    make(chan struct{}),
	}
}

func (w *blockingWaiter) Wait(ctx context.Context, timeout time.Duration) <-chan struct{} {
	select {
	case w.waitCalled <- struct{}{}:
	default:
	}
	ch := make(chan struct{})
	if timeout <= 0 {
		close(ch)
		return ch
	}
	go func() {
		select {
		case <-w.release:
		case <-ctx.Done():
		}
		close(ch)
	}()
	return ch
}

// startReadyActorWithConfig 创建并驱动一个消费者到 Ready(gen=1, [test-topic:0]) 状态。
func startReadyActorWithConfig(t *testing.T, mocks *mockConsumerRepos, fakeClock *FakeClock, waiter Waiter, config ConsumerConfig) *ConsumerActor {
	t.Helper()

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID: 1,
		AssignedPartitions: []types.PartitionInfo{
			{Topic: "test-topic", Partition: 0},
		},
	})

	actor := NewConsumerActor(config, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithWaiter(waiter))

	actor.Start()
	actor.SubscribeTopics("test-topic")

	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.State == StateReady && len(state.Assignment) == 1
	}, 3*time.Second, 50*time.Millisecond, "消费者应进入 Ready 且持有分区")

	return actor
}

// startReadyActorWithWaiter 使用默认测试配置创建 Ready actor。
func startReadyActorWithWaiter(t *testing.T, mocks *mockConsumerRepos, fakeClock *FakeClock, waiter Waiter) *ConsumerActor {
	t.Helper()
	return startReadyActorWithConfig(t, mocks, fakeClock, waiter, ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: time.Second,
		ConsumeStrategy:   ConsumeFromEarliest,
	})
}

// TestConsumerActor_HeartbeatNotBlockedByPoll Poll 等待期间心跳必须照常执行。
// 历史 bug：handlePoll 在 actor 单线程内阻塞等待长达整个 Poll timeout，
// 心跳命令排队等待，实际心跳间隔 = HeartbeatInterval + 阻塞时间，
// 超过 HeartbeatTimeout 后消费者被协调器误判死亡并清空分区。
func TestConsumerActor_HeartbeatNotBlockedByPoll(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()

	// 启动一个长时间等待的 Poll
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		_, _ = actor.Poll(context.Background(), 1*time.Hour)
	}()

	// 等待 Poll 进入等待状态
	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未进入等待状态")
	}

	baseline := mocks.heartbeat.getUpsertCallCount()

	// Poll 等待期间推进时钟触发心跳，Upsert 必须照常发生
	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		return mocks.heartbeat.getUpsertCallCount() > baseline
	}, 3*time.Second, 50*time.Millisecond, "Poll 等待期间心跳 Upsert 应照常执行")

	// 清理：释放 waiter 让 Poll 结束
	close(waiter.release)
	select {
	case <-pollDone:
	case <-time.After(2 * time.Second):
		t.Fatal("释放 waiter 后 Poll 未返回")
	}
}

// TestConsumerActor_Close_NotBlockedByPoll Poll 等待期间 Close 必须能及时完成。
// 历史 bug：CloseCmd 排在阻塞的 PollCmd 之后，若 waiter 长时间不触发，
// Close 会阻塞整个 Poll timeout（waiter 永不触发时死锁）。
func TestConsumerActor_Close_NotBlockedByPoll(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)

	pollResult := make(chan error, 1)
	go func() {
		_, err := actor.Poll(context.Background(), 1*time.Hour)
		pollResult <- err
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未进入等待状态")
	}

	// waiter 永不释放，Close 必须仍能在限定时间内完成
	closeDone := make(chan struct{})
	go func() {
		actor.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 等待期间 Close 超时（被阻塞的 Poll 卡住）")
	}

	select {
	case err := <-pollResult:
		assert.ErrorIs(t, err, context.Canceled, "Close 后等待中的 Poll 应返回 context.Canceled")
	case <-time.After(2 * time.Second):
		t.Fatal("Close 后 Poll 未返回")
	}
}

// TestConsumerActor_Poll_RebalanceDuringWait 等待期间 generation 变化应返回 ErrRebalanceInProgress
func TestConsumerActor_Poll_RebalanceDuringWait(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()
	defer close(waiter.release)

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()

	pollResult := make(chan error, 1)
	go func() {
		_, err := actor.Poll(context.Background(), 1*time.Hour)
		pollResult <- err
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未进入等待状态")
	}

	// 等待期间发生 generation 变化的重平衡
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       2,
		AssignedPartitions: []types.PartitionInfo{{Topic: "test-topic", Partition: 0}},
	})
	cmd := NewRebalanceCmd(context.Background(), 2, []types.PartitionInfo{{Topic: "test-topic", Partition: 0}})
	_, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)

	select {
	case err := <-pollResult:
		var rebalanceErr *ErrRebalanceInProgress
		assert.True(t, errors.As(err, &rebalanceErr), "等待期间 generation 变化应返回 ErrRebalanceInProgress，实际: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未返回")
	}
}

// TestConsumerActor_WaitForNotification_AllWaitersWakeOnRebalance 验证
// rebalance channel 的广播语义。Poll 入口会在此层之上串行化。
func TestConsumerActor_WaitForNotification_AllWaitersWakeOnRebalance(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()
	defer close(waiter.release)

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()
	rebalanceCh := actor.currentRebalanceCh()

	waitResults := make(chan error, 2)
	for range 2 {
		go func() {
			waitResults <- actor.waitForNotification(context.Background(), time.Hour, rebalanceCh, nil, nil)
		}()
	}

	for range 2 {
		select {
		case <-waiter.waitCalled:
		case <-time.After(2 * time.Second):
			t.Fatal("Poll 未进入等待状态")
		}
	}

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       2,
		AssignedPartitions: []types.PartitionInfo{{Topic: "test-topic", Partition: 0}},
	})
	cmd := NewRebalanceCmd(context.Background(), 2, []types.PartitionInfo{{Topic: "test-topic", Partition: 0}})
	_, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)

	for range 2 {
		select {
		case err := <-waitResults:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("rebalance 未唤醒全部 waiter")
		}
	}
}

func TestConsumerActor_Poll_SerializesConcurrentCalls(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()
	defer close(waiter.release)

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()

	firstResult := make(chan error, 1)
	go func() {
		_, err := actor.Poll(context.Background(), time.Hour)
		firstResult <- err
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("第一个 Poll 未进入等待状态")
	}

	secondCtx, cancelSecond := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelSecond()
	_, err := actor.Poll(secondCtx, time.Hour)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	select {
	case <-waiter.waitCalled:
		t.Fatal("并发 Poll 进入了第二个等待流程")
	default:
	}

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       2,
		AssignedPartitions: []types.PartitionInfo{{Topic: "test-topic", Partition: 0}},
	})
	cmd := NewRebalanceCmd(context.Background(), 2, []types.PartitionInfo{{Topic: "test-topic", Partition: 0}})
	_, err = sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)

	select {
	case err := <-firstResult:
		var rebalanceErr *ErrRebalanceInProgress
		require.ErrorAs(t, err, &rebalanceErr)
	case <-time.After(2 * time.Second):
		t.Fatal("第一个 Poll 未在 rebalance 后返回")
	}
}

func TestConsumerActor_Poll_CloseCancelsActiveAndQueuedCalls(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()
	defer close(waiter.release)

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)

	results := make(chan error, 2)
	go func() {
		_, err := actor.Poll(context.Background(), time.Hour)
		results <- err
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("第一个 Poll 未进入等待状态")
	}

	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		_, err := actor.Poll(context.Background(), time.Hour)
		results <- err
	}()
	<-secondStarted

	actor.Close()

	for range 2 {
		select {
		case err := <-results:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("Consumer Close 未取消全部 Poll")
		}
	}
}

// Poll 正在确认使用方事务中提交的进度时关闭消费者：应返回 context.Canceled，不能当作数据库故障返回 ErrFailedFetchMessage。
func TestConsumerActor_Poll_CloseWhileConfirming(t *testing.T) {
	for range 20 {
		mocks := newMockConsumerRepos()
		actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), newBlockingWaiter())
		p := types.PartitionInfo{Topic: "test-topic", Partition: 0}
		cmd := NewPrepareCommitCmd(context.Background(), true, ackedOf([]ConsumerMessage{{Topic: p.Topic, Partition: p.Partition, Seq: 5}}))
		_, err := sendCmd(actor, cmd, cmd.ResultChan())
		require.NoError(t, err)

		reading := make(chan struct{})
		mocks.progress.mu.Lock()
		mocks.progress.onGetCommitted = func(ctx context.Context) error {
			close(reading)
			<-ctx.Done()
			return ctx.Err()
		}
		mocks.progress.mu.Unlock()
		result := make(chan error, 1)
		go func() {
			_, err := actor.Poll(context.Background(), time.Hour)
			result <- err
		}()
		<-reading
		actor.Close()
		err = <-result
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, errors.As(err, new(*ErrFailedFetchMessage)))
	}
}

// TestConsumer_PollLoop_RetriesInternalFetchTimeout 复现生产问题：一次内部
// FetchBatch 超时后 PollLoop 仍应保活，并在下一次尝试中消费积压消息。
func TestConsumer_PollLoop_RetriesInternalFetchTimeout(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithConfig(t, mocks, fakeClock, NoopWaiter{}, ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: time.Second,
		PollFetchTimeout:  20 * time.Millisecond,
		ConsumeStrategy:   ConsumeFromEarliest,
	})
	defer actor.Stop()

	var attempt int
	mocks.message.fetchBatchFn = func(ctx context.Context, _ []message.FetchRequest) ([]*message.Message, error) {
		attempt++
		if attempt == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return []*message.Message{{ID: 42, Topic: "test-topic", Partition: 0}}, nil
	}

	consumer := &Consumer{
		config: actor.config,
		actor:  actor,
		fetchRetryDelay: func(int) time.Duration {
			return 0
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	received := make(chan []ConsumerMessage, 1)
	go func() {
		errCh <- consumer.PollLoop(ctx, 0, func(messages []ConsumerMessage) {
			received <- messages
			cancel()
		})
	}()

	select {
	case messages := <-received:
		require.Len(t, messages, 1)
		assert.Equal(t, int64(42), messages[0].ID)
	case err := <-errCh:
		t.Fatalf("PollLoop 在恢复前退出: %v", err)
	case <-time.After(4 * time.Second):
		t.Fatal("PollLoop 未从内部拉取超时中恢复")
	}

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("PollLoop 未在消费到消息后退出")
	}
	require.Len(t, mocks.message.getFetchBatchCalls(), 2)
	require.True(t, consumer.IsReady())
}

func TestDefaultFetchRetryDelayBounds(t *testing.T) {
	for attempt := 1; attempt <= 10; attempt++ {
		nominal := fetchRetryBaseDelay << min(attempt-1, 5)
		if nominal > fetchRetryMaxDelay {
			nominal = fetchRetryMaxDelay
		}
		for range 100 {
			delay := defaultFetchRetryDelay(attempt)
			require.GreaterOrEqual(t, delay, nominal-nominal/5)
			require.LessOrEqual(t, delay, nominal)
		}
	}
}

func TestConsumer_PollLoop_FetchBackoffResetsAfterSuccess(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithWaiter(t, mocks, fakeClock, NoopWaiter{})
	defer actor.Close()

	var fetchAttempt int
	mocks.message.fetchBatchFn = func(context.Context, []message.FetchRequest) ([]*message.Message, error) {
		fetchAttempt++
		switch fetchAttempt {
		case 1, 2, 4:
			return nil, errors.New("temporary database failure")
		case 3:
			return []*message.Message{}, nil
		default:
			return []*message.Message{{ID: 46, Topic: "test-topic", Partition: 0}}, nil
		}
	}

	var retryAttempts []int
	consumer := &Consumer{
		config: actor.config,
		actor:  actor,
		fetchRetryDelay: func(attempt int) time.Duration {
			retryAttempts = append(retryAttempts, attempt)
			return 0
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumer.PollLoop(ctx, 0, func([]ConsumerMessage) {
			cancel()
		})
	}()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("PollLoop 未完成退避复位场景")
	}
	require.Equal(t, []int{1, 2, 1}, retryAttempts)
}

func TestConsumerActor_Poll_InternalFetchTimeoutPreservesCause(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithConfig(t, mocks, fakeClock, NoopWaiter{}, ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: time.Second,
		PollFetchTimeout:  20 * time.Millisecond,
		ConsumeStrategy:   ConsumeFromEarliest,
	})
	defer actor.Stop()

	mocks.message.fetchBatchFn = func(ctx context.Context, _ []message.FetchRequest) ([]*message.Message, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	_, err := actor.Poll(context.Background(), 0)
	var fetchErr *ErrFailedFetchMessage
	require.ErrorAs(t, err, &fetchErr)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// 无法连接数据库时查询立即失败，Poll 须稍等再报错，否则使用方直接循环调用 Poll 时会空转
func TestConsumerActor_Poll_PausesOnError(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), NoopWaiter{})
	defer actor.Stop()
	mocks.message.fetchBatchFn = func(context.Context, []message.FetchRequest) ([]*message.Message, error) {
		return nil, errors.New("connection refused")
	}
	start := time.Now()
	for range 3 {
		_, err := actor.Poll(context.Background(), time.Second)
		require.ErrorAs(t, err, new(*ErrFailedFetchMessage))
	}
	require.GreaterOrEqual(t, time.Since(start), 3*pollErrorDelay)

	ctx, cancel := context.WithTimeout(context.Background(), pollErrorDelay/5)
	defer cancel()
	start = time.Now()
	_, err := actor.Poll(ctx, time.Second)
	require.Error(t, err)
	require.Less(t, time.Since(start), pollErrorDelay)
}

func TestConsumer_PollLoop_StopsOnParentCancellation(t *testing.T) {
	t.Run("before poll", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())
		actor := startReadyActorWithWaiter(t, mocks, fakeClock, NoopWaiter{})
		defer actor.Stop()

		consumer := &Consumer{config: actor.config, actor: actor}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := consumer.PollLoop(ctx, time.Hour, func([]ConsumerMessage) {})
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, mocks.message.getFetchBatchCalls())
	})

	t.Run("during fetch", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())
		actor := startReadyActorWithConfig(t, mocks, fakeClock, NoopWaiter{}, ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: time.Second,
			PollFetchTimeout:  time.Hour,
			ConsumeStrategy:   ConsumeFromEarliest,
		})
		defer actor.Stop()

		fetchStarted := make(chan struct{})
		mocks.message.fetchBatchFn = func(ctx context.Context, _ []message.FetchRequest) ([]*message.Message, error) {
			close(fetchStarted)
			<-ctx.Done()
			return nil, ctx.Err()
		}

		consumer := &Consumer{config: actor.config, actor: actor}
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- consumer.PollLoop(ctx, 0, func([]ConsumerMessage) {})
		}()

		select {
		case <-fetchStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("FetchBatch 未开始")
		}
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("PollLoop 未在父 context 取消后退出")
		}
		require.Len(t, mocks.message.getFetchBatchCalls(), 1)
	})
}

// TestConsumer_PollLoop_RebalanceFetchesWithoutLongWait 覆盖 actor 收到
// rebalance 后的恢复链：唤醒长等待 Poll，随后立即查询数据库积压。
func TestConsumer_PollLoop_RebalanceFetchesWithoutLongWait(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()
	defer close(waiter.release)

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()
	mocks.message.fetchedMessages = []*message.Message{{ID: 43, Topic: "test-topic", Partition: 0}}

	consumer := &Consumer{config: actor.config, actor: actor}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	received := make(chan []ConsumerMessage, 1)
	go func() {
		errCh <- consumer.PollLoop(ctx, time.Hour, func(messages []ConsumerMessage) {
			received <- messages
			cancel()
		})
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("PollLoop 未进入长等待")
	}

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       2,
		AssignedPartitions: []types.PartitionInfo{{Topic: "test-topic", Partition: 0}},
	})
	cmd := NewRebalanceCmd(context.Background(), 2, []types.PartitionInfo{{Topic: "test-topic", Partition: 0}})
	_, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)

	select {
	case messages := <-received:
		require.Len(t, messages, 1)
		assert.Equal(t, int64(43), messages[0].ID)
	case <-time.After(3 * time.Second): // 不同时等待 errCh：收到消息后 PollLoop 随即退出，两者可能同时就绪
		t.Fatal("PollLoop 未在 rebalance 后及时拉取积压消息")
	}

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("PollLoop 未在 rebalance 恢复后退出")
	}
}

// timeout 为 0 且没有消息时，PollLoop 不得不停地查询数据库。
func TestConsumer_PollLoop_ZeroTimeoutDoesNotSpin(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), NoopWaiter{})
	defer actor.Stop()
	mocks.message.fetchBatchFn = func(context.Context, []message.FetchRequest) ([]*message.Message, error) {
		return []*message.Message{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := (&Consumer{config: actor.config, actor: actor}).PollLoop(ctx, 0, func([]ConsumerMessage) {})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	mocks.message.mu.Lock()
	defer mocks.message.mu.Unlock()
	assert.NotEmpty(t, mocks.message.fetchBatchCalls)
	assert.LessOrEqual(t, len(mocks.message.fetchBatchCalls), 12)
}

// newSpacedActor 返回已分到 Topic t 的两个分区、启用通知的消费者。last 为各分区最后一条消息的 seq，从 1 开始，调用期间不能并发修改
func newSpacedActor(t *testing.T, interval time.Duration) (c *Consumer, mocks *mockConsumerRepos, last map[types.PartitionInfo]int64) {
	mocks, last = newMockConsumerRepos(), make(map[types.PartitionInfo]int64)
	fakeClock := NewFakeClock(time.Now())
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Second, PollFetchLimit: 5, MinPollInterval: interval},
		WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock), WithNotifier(NewFakeNotifier()))
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 1, AssignedPartitions: []types.PartitionInfo{{Topic: "t"}, {Topic: "t", Partition: 1}}})
	actor.Start()
	t.Cleanup(actor.Stop)
	actor.SubscribeTopics("t")
	require.Eventually(t, func() bool { fakeClock.Advance(2 * time.Second); return getActorState(t, actor).State == StateReady }, 3*time.Second, 20*time.Millisecond)
	mocks.message.fetchBatchFn = func(_ context.Context, requests []message.FetchRequest) (ret []*message.Message, _ error) {
		for _, r := range requests {
			for seq := r.AfterSeq + 1; seq <= min(r.AfterSeq+int64(r.Limit), last[types.PartitionInfo{Topic: r.Topic, Partition: r.Partition}]); seq++ {
				ret = append(ret, &message.Message{ID: seq, Seq: seq, Topic: r.Topic, Partition: r.Partition})
			}
		}
		return ret, nil
	}
	return &Consumer{config: actor.config, actor: actor}, mocks, last
}

// 攒几次 Poll 再一起提交时，之后的 Poll 只读取其他分区，不能因此忘记前面的分区还有积压而等待间隔。
func TestConsumer_Poll_BacklogNotSpacedOut(t *testing.T) {
	c, mocks, last := newSpacedActor(t, time.Hour)
	poll := func() []ConsumerMessage {
		t.Helper()
		start := time.Now()
		ms, err := c.Poll(t.Context(), 5*time.Second)
		require.NoError(t, err)
		require.Less(t, time.Since(start), 2*time.Second, "有积压时不应等待间隔")
		return ms
	}
	last[types.PartitionInfo{Topic: "t"}] = 15
	mocks.message.hasNew = true
	first := poll()
	require.Len(t, first, 5)
	last[types.PartitionInfo{Topic: "t", Partition: 1}] = 1
	second := poll()
	require.Len(t, second, 1)
	require.NoError(t, c.CommitMessages(t.Context(), append(first, second...)...))
	require.Len(t, poll(), 5)
}

// 一个分区处理一直失败、其后积压满一批时，积压在它成功之前投递不了，其他分区的间隔须照常生效
func TestConsumer_Poll_FailingBacklogSpacedOut(t *testing.T) {
	c, mocks, last := newSpacedActor(t, time.Hour)
	const timeout = 300 * time.Millisecond
	last[types.PartitionInfo{Topic: "t"}] = 15
	mocks.message.hasNew = true
	for range 2 { // 第二次为重新投递
		ms, err := c.Poll(t.Context(), timeout)
		require.NoError(t, err)
		require.Len(t, ms, 5)
	}
	last[types.PartitionInfo{Topic: "t", Partition: 1}] = 1
	start := time.Now()
	ms, err := c.Poll(t.Context(), timeout)
	require.NoError(t, err)
	require.NotEmpty(t, ms)
	assert.GreaterOrEqual(t, time.Since(start), timeout-10*time.Millisecond)
}

// 间隔不超过 timeout，每次 Poll 的 ctx 都先于 timeout 到期时同样如此，不能每次重新计时
func TestConsumer_Poll_SpacingLimitedByTimeout(t *testing.T) {
	c, mocks, last := newSpacedActor(t, time.Hour)
	const timeout = 300 * time.Millisecond
	mocks.message.hasNew = true
	for i := range int64(3) {
		last[types.PartitionInfo{Topic: "t"}] = i + 1
		var ms []ConsumerMessage
		start := time.Now()
		for len(ms) == 0 && time.Since(start) < 5*time.Second {
			ctx, cancel := context.WithTimeout(t.Context(), timeout/3)
			ms, _ = c.Poll(ctx, timeout)
			cancel()
		}
		require.Len(t, ms, 1, "等待的时间超过了 timeout")
		if i > 0 {
			assert.GreaterOrEqual(t, time.Since(start), timeout-10*time.Millisecond)
		}
		require.NoError(t, c.CommitMessages(t.Context(), ms...))
	}
}

// 通知早于编号，且只有一次：编号推迟时须持续检查，不能等到 idleRecheck
func TestConsumer_Poll_NumberingDelayed(t *testing.T) {
	c, mocks, last := newSpacedActor(t, -1)
	last[types.PartitionInfo{Topic: "t"}] = 1
	fetch := mocks.message.fetchBatchFn
	var numbered atomic.Bool
	mocks.message.fetchBatchFn = func(ctx context.Context, requests []message.FetchRequest) ([]*message.Message, error) {
		if !numbered.Load() {
			return nil, nil
		}
		return fetch(ctx, requests)
	}
	var numbering sync.WaitGroup
	defer numbering.Wait()
	numbering.Go(func() {
		time.Sleep(100 * time.Millisecond)
		c.actor.notifier.(*FakeNotifier).Notify(types.PartitionInfo{Topic: "t"})
		time.Sleep(3 * time.Second)
		mocks.message.mu.Lock()
		defer mocks.message.mu.Unlock()
		mocks.message.hasNew = true
		numbered.Store(true)
	})
	start := time.Now()
	ms, err := c.Poll(t.Context(), time.Minute)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	assert.Less(t, time.Since(start), 3*time.Second+unnumberedRecheck+500*time.Millisecond)
}

// 有积压的分区在另一个 goroutine 中处理很久而未提交时，其他分区的间隔同样须生效，不能等到它重新投递
func TestConsumer_Poll_SlowBacklogSpacedOut(t *testing.T) {
	const interval = 300 * time.Millisecond
	c, mocks, last := newSpacedActor(t, interval)
	last[types.PartitionInfo{Topic: "t"}] = 15
	mocks.message.hasNew = true
	poll := func() ([]ConsumerMessage, time.Duration) {
		t.Helper()
		start := time.Now()
		ms, err := c.Poll(t.Context(), time.Minute)
		require.NoError(t, err)
		return ms, time.Since(start)
	}
	slow, _ := poll()
	require.Len(t, slow, 5)
	time.Sleep(backlogHold)
	for i := range int64(3) {
		last[types.PartitionInfo{Topic: "t", Partition: 1}] = i + 1
		ms, took := poll()
		require.Len(t, ms, 1)
		if i > 0 { // 第一次距上次投递已超过间隔
			assert.GreaterOrEqual(t, took, interval-10*time.Millisecond)
		}
		require.NoError(t, c.CommitMessages(t.Context(), ms...))
	}
	require.NoError(t, c.CommitMessages(t.Context(), slow...))
	ms, _ := poll()
	require.Len(t, ms, 5, "提交后须继续读取其余的积压")
}

// 其余的积压在提交后即可读取，此时不得等待间隔：处理一批的时间再长，或重新投递过一次才成功，都是如此
func TestConsumer_Poll_CommittedBacklogNotSpacedOut(t *testing.T) {
	const timeout = 4 * time.Second
	for name, c := range map[string]struct {
		process time.Duration // 处理一批的时间
		fail    bool          // 首次处理失败，重新投递后才提交
		async   bool          // 在另一个 goroutine 中处理，下一次 Poll 等待间隔期间才提交
	}{
		"处理较慢":  {process: backlogHold + 100*time.Millisecond},
		"重新投递过": {fail: true},
		"异步提交":  {process: backlogHold + 100*time.Millisecond, async: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			consumer, mocks, last := newSpacedActor(t, time.Hour)
			last[types.PartitionInfo{Topic: "t"}] = 15
			mocks.message.hasNew = true
			ms, err := consumer.Poll(t.Context(), timeout)
			require.NoError(t, err)
			require.Len(t, ms, 5)
			if c.fail {
				ms, err = consumer.Poll(t.Context(), 100*time.Millisecond)
				require.NoError(t, err)
				require.Len(t, ms, 5)
			}
			time.Sleep(c.process)
			if c.async {
				time.AfterFunc(200*time.Millisecond, func() { _ = consumer.CommitMessages(t.Context(), ms...) })
			} else {
				require.NoError(t, consumer.CommitMessages(t.Context(), ms...))
			}
			start := time.Now()
			next, err := consumer.Poll(t.Context(), timeout)
			require.NoError(t, err)
			require.Len(t, next, 5)
			require.EqualValues(t, 6, next[0].Seq)
			require.Less(t, time.Since(start), timeout/2, "有积压时不应等待间隔")
		})
	}
}

// 等满间隔后拉取扑空时，重置合并状态之前不必再检查一次：两条消息的间隔较长时，每条消息都会多一次查询
func TestConsumer_Poll_SparseChecksOnce(t *testing.T) {
	c, mocks, last := newSpacedActor(t, 50*time.Millisecond)
	n := &flakyNotifier{FakeNotifier: NewFakeNotifier()}
	n.resets.Store(1)
	c.actor.notifier, c.actor.waiter = n, n
	last[types.PartitionInfo{Topic: "t"}] = 1
	mocks.message.hasNew = true
	ms, err := c.Poll(t.Context(), time.Second)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	require.NoError(t, c.CommitMessages(t.Context(), ms...))
	mocks.message.hasNew, mocks.message.hasNewCalls = false, 0
	ms, err = c.Poll(t.Context(), 200*time.Millisecond)
	require.NoError(t, err)
	require.Empty(t, ms)
	assert.EqualValues(t, 2, n.resets.Load(), "须重置合并状态")
	assert.Equal(t, 1, mocks.message.hasNewCalls, "重置之后仍须检查")
}

// ctx 的期限很短时（定时任务、单个请求中调用），PollLoop 也能收到积压的消息。
func TestConsumer_PollLoop_ShortContext(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
	defer actor.Stop()
	mocks.message.mu.Lock()
	mocks.message.hasNew = true
	mocks.message.fetchedMessages = []*message.Message{{ID: 1, Seq: 1, Topic: "test-topic", Partition: 0}}
	mocks.message.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	received := 0
	err := (&Consumer{config: actor.config, actor: actor}).PollLoop(ctx, time.Minute, func(ms []ConsumerMessage) {
		received += len(ms)
		cancel()
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, received)
}

// 数据库不响应时，主循环被心跳占用，CommitMessage 与 PollLoop 仍须在 ctx 到期时返回。
func TestConsumer_ContextHonoredWhileActorBusy(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithWaiter(t, mocks, fakeClock, nil)
	defer actor.Stop()
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var once sync.Once
	mocks.heartbeat.mu.Lock()
	mocks.heartbeat.upsertFn = func(context.Context, string, string, []string) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	}
	mocks.heartbeat.mu.Unlock()
	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		select {
		case <-entered:
			return true
		default:
			return false
		}
	}, 2*time.Second, 10*time.Millisecond)

	consumer := &Consumer{config: actor.config, actor: actor}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	loop := make(chan error, 1)
	go func() { loop <- consumer.PollLoop(ctx, time.Second, func([]ConsumerMessage) {}) }()
	assert.ErrorIs(t, consumer.CommitMessage(ctx, ConsumerMessage{Topic: "test-topic", ID: 1, Seq: 1}), context.DeadlineExceeded)
	assert.ErrorIs(t, <-loop, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestConsumer_PollLoop_StopsWhenConsumerClosesDuringTimer(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithWaiter(t, mocks, fakeClock, NoopWaiter{})
	consumer := &Consumer{config: actor.config, actor: actor}
	t.Cleanup(consumer.Close)

	errCh := make(chan error, 1)
	delivered := make(chan struct{}, 1)
	go func() {
		errCh <- consumer.PollLoop(context.Background(), time.Hour, func([]ConsumerMessage) {
			delivered <- struct{}{}
		})
	}()

	consumer.Close()

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Consumer Close 后 PollLoop 仍在 timer 中等待")
	}
	select {
	case <-delivered:
		t.Fatal("Consumer Close 后仍投递了消息")
	default:
	}
}

func TestConsumer_PollLoop_CloseDuringFetchPreventsDelivery(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithConfig(t, mocks, fakeClock, NoopWaiter{}, ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: time.Second,
		PollFetchTimeout:  time.Hour,
		ConsumeStrategy:   ConsumeFromEarliest,
	})
	consumer := &Consumer{config: actor.config, actor: actor}
	t.Cleanup(consumer.Close)

	fetchStarted := make(chan struct{})
	releaseFetch := make(chan struct{})
	mocks.message.fetchBatchFn = func(context.Context, []message.FetchRequest) ([]*message.Message, error) {
		close(fetchStarted)
		<-releaseFetch
		return []*message.Message{{ID: 44, Topic: "test-topic", Partition: 0}}, nil
	}

	errCh := make(chan error, 1)
	delivered := make(chan []ConsumerMessage, 1)
	go func() {
		errCh <- consumer.PollLoop(context.Background(), 0, func(messages []ConsumerMessage) {
			delivered <- messages
		})
	}()

	select {
	case <-fetchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("FetchBatch 未开始")
	}

	consumer.Close()
	close(releaseFetch)

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Consumer Close 后 PollLoop 未退出")
	}
	select {
	case messages := <-delivered:
		t.Fatalf("Consumer Close 后投递了 %d 条消息", len(messages))
	default:
	}
}

func TestConsumer_CloseWaitsForInFlightCallback(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	actor := startReadyActorWithWaiter(t, mocks, fakeClock, NoopWaiter{})
	mocks.message.fetchedMessages = []*message.Message{{ID: 45, Topic: "test-topic", Partition: 0}}
	consumer := &Consumer{config: actor.config, actor: actor}

	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCallback) }) }
	defer release()

	errCh := make(chan error, 1)
	go func() {
		errCh <- consumer.PollLoop(context.Background(), 0, func([]ConsumerMessage) {
			close(callbackStarted)
			<-releaseCallback
		})
	}()

	select {
	case <-callbackStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("onMessage 未开始")
	}

	closeDone := make(chan struct{})
	go func() {
		consumer.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close 在已开始的 onMessage 完成前返回")
	case <-time.After(50 * time.Millisecond):
	}

	release()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("onMessage 完成后 Close 未返回")
	}
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Close 后 PollLoop 未退出")
	}
}

// TestConsumerActor_Poll_SameGenAssignmentChange_UsesNewAssignment 等待期间发生
// 同代际 assignment 自愈（见 handleHeartbeat 的漂移自愈路径）时，
// fetch 必须使用等待后的新 assignment，不能使用等待前的快照
func TestConsumerActor_Poll_SameGenAssignmentChange_UsesNewAssignment(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()

	p1 := types.PartitionInfo{Topic: "test-topic", Partition: 1}

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter) // Ready: gen=1, [p0]
	defer actor.Stop()

	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		_, _ = actor.Poll(context.Background(), 1*time.Hour)
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未进入等待状态")
	}

	// 等待期间发生同代际 assignment 变化（generation 仍为 1，分区 p0 → p1）
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       1,
		AssignedPartitions: []types.PartitionInfo{p1},
	})
	cmd := NewRebalanceCmd(context.Background(), 1, []types.PartitionInfo{p1})
	_, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)

	close(waiter.release)

	select {
	case <-pollDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未返回")
	}

	calls := mocks.message.getFetchBatchCalls()
	require.NotEmpty(t, calls, "Poll 应执行了 FetchBatch")
	lastCall := calls[len(calls)-1]
	require.Len(t, lastCall.requests, 1)
	assert.Equal(t, "test-topic", lastCall.requests[0].Topic)
	assert.Equal(t, uint(1), lastCall.requests[0].Partition, "fetch 应使用等待后的新分区 p1")
}

// TestConsumerActor_Poll_OffsetsTakenAfterWait offsets 必须在等待之后取：
// 等待期间 commit 会推进消费位置，使用等待前的快照会重复拉取已确认的消息
func TestConsumerActor_Poll_OffsetsTakenAfterWait(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())
	waiter := newBlockingWaiter()

	// 初始已提交位置为 10
	mocks.progress.committedOffsets = []*consumerprogress.Progress{
		{Topic: "test-topic", Partition: 0, LastConsumedSeq: 10},
	}

	actor := startReadyActorWithWaiter(t, mocks, fakeClock, waiter)
	defer actor.Stop()

	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		_, _ = actor.Poll(context.Background(), 1*time.Hour)
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未进入等待状态")
	}

	// 等待期间确认并提交到 42
	actor.Acknowledge(ConsumerMessage{Topic: "test-topic", Partition: 0, ID: 7, Seq: 42})
	require.NoError(t, actor.CommitSync(context.Background()))

	close(waiter.release)

	select {
	case <-pollDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Poll 未返回")
	}

	calls := mocks.message.getFetchBatchCalls()
	require.NotEmpty(t, calls, "Poll 应执行了 FetchBatch")
	lastCall := calls[len(calls)-1]
	require.Len(t, lastCall.requests, 1)
	assert.Equal(t, int64(42), lastCall.requests[0].AfterSeq, "fetch 应使用等待后（commit 推进过）的 offset")
}

// TestConsumerActor_Poll_UnsequencedMessagesDoNotFloodDB 没有 Coordinator 运行时消息一直未编号：
// HasNew 始终为 true 但拉取不到。Poll 必须等满 timeout，且重试额度用完后每次最多拉取 2 次（等待前后各一次）。
func TestConsumerActor_Poll_UnsequencedMessagesDoNotFloodDB(t *testing.T) {
	mocks := newMockConsumerRepos()
	mocks.message.hasNew = true
	actor := startReadyActorWithWaiter(t, mocks, NewFakeClock(time.Now()), nil)
	defer actor.Stop()

	poll := func(timeout time.Duration) (fetches int) {
		before, start := len(mocks.message.getFetchBatchCalls()), time.Now()
		messages, err := actor.Poll(context.Background(), timeout)
		require.NoError(t, err)
		require.Empty(t, messages)
		require.GreaterOrEqual(t, time.Since(start), timeout, "Poll 空转")
		return len(mocks.message.getFetchBatchCalls()) - before
	}
	assert.Equal(t, len(notifiedFetchRetryDelays)+2, poll(maxNotifiedFetchRetry))
	for range 3 {
		poll(100 * time.Millisecond) // 用完剩余的重试额度
	}
	for range 3 {
		assert.Equal(t, 2, poll(100*time.Millisecond))
	}
	assert.Equal(t, 1, poll(0), "timeout=0 时不检查")
}

// getActorState 通过命令通道线程安全地读取 actor 状态
func getActorState(t *testing.T, actor *ConsumerActor) GetStateResult {
	t.Helper()
	cmd := NewGetStateCmd(context.Background())
	result, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)
	return result
}

// TestConsumerActor_Heartbeat_SameGenAssignmentDrift_SelfHeals 同 generation 但
// 数据库 assignment 与内存不一致时（手动修数据或未知异常导致的等代际偏差），
// 心跳必须触发自愈同步，而不是因 generation 相等而跳过
func TestConsumerActor_Heartbeat_SameGenAssignmentDrift_SelfHeals(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())

	p0 := types.PartitionInfo{Topic: "test-topic", Partition: 0}
	p1 := types.PartitionInfo{Topic: "test-topic", Partition: 1}

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       1,
		AssignedPartitions: []types.PartitionInfo{p0},
	})

	actor := NewConsumerActor(ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: 1 * time.Second,
		ConsumeStrategy:   ConsumeFromEarliest,
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

	actor.Start()
	defer actor.Stop()
	actor.SubscribeTopics("test-topic")

	// 驱动到 Ready: gen=1, assignment=[p0]
	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.State == StateReady && len(state.Assignment) == 1
	}, 3*time.Second, 50*time.Millisecond, "消费者应进入 Ready 且持有 [p0]")

	// 数据库 assignment 变为 [p0, p1]，generation 保持 1 不变
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       1,
		AssignedPartitions: []types.PartitionInfo{p0, p1},
	})

	// 心跳后必须自愈：assignment 同步为 2 个分区，generation 仍为 1
	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.State == StateReady && state.GenerationID == 1 && len(state.Assignment) == 2
	}, 3*time.Second, 50*time.Millisecond, "同代际 assignment 偏差应通过心跳自愈")
}

// TestConsumerActor_Heartbeat_GenerationRegression_Adopts generation 回退必须采纳数据库状态
// （组删除重建后 generation 从低值重新开始是合法回退；协调器的 generation 落后检测
// 会很快推进行 generation）。固化该语义，防止未来改成拒绝回退导致永久卡死。
func TestConsumerActor_Heartbeat_GenerationRegression_Adopts(t *testing.T) {
	mocks := newMockConsumerRepos()
	fakeClock := NewFakeClock(time.Now())

	p0 := types.PartitionInfo{Topic: "test-topic", Partition: 0}
	p1 := types.PartitionInfo{Topic: "test-topic", Partition: 1}

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       5,
		AssignedPartitions: []types.PartitionInfo{p0},
	})

	actor := NewConsumerActor(ConsumerConfig{
		GroupID:           "test-group",
		HeartbeatInterval: 1 * time.Second,
		ConsumeStrategy:   ConsumeFromEarliest,
	}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

	actor.Start()
	defer actor.Stop()
	actor.SubscribeTopics("test-topic")

	// 驱动到 Ready: gen=5, assignment=[p0]
	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.State == StateReady && state.GenerationID == 5
	}, 3*time.Second, 50*time.Millisecond, "消费者应进入 Ready 且 gen=5")

	// 数据库 generation 回退到 2（如组删除重建）
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{
		GenerationID:       2,
		AssignedPartitions: []types.PartitionInfo{p1},
	})

	require.Eventually(t, func() bool {
		fakeClock.Advance(2 * time.Second)
		state := getActorState(t, actor)
		return state.GenerationID == 2 && len(state.Assignment) == 1 &&
			state.Assignment[0] == p1
	}, 3*time.Second, 50*time.Millisecond, "generation 回退时应采纳数据库状态")
}

func TestConsumerActor_ConcurrentAccess(t *testing.T) {
	t.Run("concurrent state reads are safe", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:           "test-group",
			HeartbeatInterval: 10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		actor.SubscribeTopics("test-topic")

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					_ = actor.State()
					_ = actor.IsReady()
					_ = actor.ID()
				}
			}()
		}
		wg.Wait()
	})

	t.Run("concurrent acknowledge calls are safe", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.Start()
		defer actor.Stop()

		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					actor.Acknowledge(ConsumerMessage{
						Topic:     "test-topic",
						Partition: uint(id % 3),
						Seq:       int64(j + 1),
					})
				}
			}(i)
		}
		wg.Wait()
	})
}

func TestConsumerActor_ID(t *testing.T) {
	t.Run("returns unique ID", func(t *testing.T) {
		mocks := newMockConsumerRepos()

		actor1 := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		actor2 := NewConsumerActor(ConsumerConfig{
			GroupID: "test-group",
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))

		assert.NotEmpty(t, actor1.ID())
		assert.NotEmpty(t, actor2.ID())
		assert.NotEqual(t, actor1.ID(), actor2.ID())
	})
}

func TestConsumerActor_AutoCommitLoop(t *testing.T) {
	t.Run("auto commit loop commits periodically", func(t *testing.T) {
		mocks := newMockConsumerRepos()
		fakeClock := NewFakeClock(time.Now())

		actor := NewConsumerActor(ConsumerConfig{
			GroupID:            "test-group",
			EnableAutoCommit:   true,
			AutoCommitInterval: 1 * time.Second,
			HeartbeatInterval:  10 * time.Second,
		}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message), WithClock(fakeClock))

		actor.assignment = []types.PartitionInfo{{Topic: "test-topic", Partition: 0}}
		actor.Start()
		defer actor.Stop()

		// Subscribe to start auto commit loop
		actor.SubscribeTopics("test-topic")

		// Use Acknowledge to add offsets (this goes through the command channel)
		actor.Acknowledge(ConsumerMessage{
			Topic:     "test-topic",
			Partition: 0,
			Seq:       100,
		})

		// Wait for the acknowledge command to be processed
		time.Sleep(50 * time.Millisecond)

		// Set generationID (needed for commit to work)
		// This is a race but acceptable for test purposes
		actor.generationID = 1

		// Advance clock past auto commit interval
		fakeClock.Advance(2 * time.Second)
		time.Sleep(100 * time.Millisecond)

		// Verify commit was called
		mocks.progress.mu.Lock()
		commitCount := len(mocks.progress.batchCommitCalls)
		mocks.progress.mu.Unlock()

		assert.GreaterOrEqual(t, commitCount, 1)
	})
}

// 自动提交模式：确认后拉取位置立即前进；重平衡时先以旧代际提交，再读取新分配的进度。
func TestConsumerActor_AutoCommit_AcknowledgeAndRebalance(t *testing.T) {
	mocks := newMockConsumerRepos()
	actor := startReadyActorWithConfig(t, mocks, NewFakeClock(time.Now()), newBlockingWaiter(), ConsumerConfig{
		GroupID:            "test-group",
		HeartbeatInterval:  time.Second,
		ConsumeStrategy:    ConsumeFromEarliest,
		EnableAutoCommit:   true,
		AutoCommitInterval: time.Hour,
	}) // Ready: gen=1, [p0]
	defer actor.Stop()

	p0 := types.PartitionInfo{Topic: "test-topic", Partition: 0}
	p1 := types.PartitionInfo{Topic: "test-topic", Partition: 1}
	actor.Acknowledge(ConsumerMessage{Topic: "test-topic", Partition: 0, Seq: 42})
	snap, err := actor.pollSnapshot(context.Background(), math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, int64(42), snap.Offsets[p0], "已确认的消息不应再次投递")

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 2, AssignedPartitions: []types.PartitionInfo{p1}})
	cmd := NewRebalanceCmd(context.Background(), 2, []types.PartitionInfo{p1})
	result, err := sendCmd(actor, cmd, cmd.ResultChan())
	require.NoError(t, err)
	require.NoError(t, result)

	mocks.progress.mu.Lock()
	calls := mocks.progress.batchCommitCalls
	mocks.progress.mu.Unlock()
	require.Equal(t, []batchCommitCall{{groupID: "test-group", generationID: 1, consumedIds: map[types.PartitionInfo]int64{p0: 42}}}, calls)

	// 撤销后的迟到确认不得再提交
	actor.Acknowledge(ConsumerMessage{Topic: "test-topic", Partition: 0, Seq: 50})
	require.NoError(t, actor.CommitSync(context.Background()))
	mocks.progress.mu.Lock()
	defer mocks.progress.mu.Unlock()
	require.Len(t, mocks.progress.batchCommitCalls, 1)
}

// 重新均衡失败后，即使数据库中的代际与分配又变得和内存一致，也须重试，否则会一直停在 Joining。
func TestConsumerActor_RetryFailedRebalanceWhenUnchanged(t *testing.T) {
	mocks := newMockConsumerRepos()
	mocks.heartbeat.getFn = func(context.Context, string, string) (*heartbeat.Heartbeat, error) {
		return &heartbeat.Heartbeat{GenerationID: 1, AssignedPartitions: []types.PartitionInfo{{Topic: "a"}, {Topic: "b"}}}, nil
	}
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Hour},
		WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	actor.Start()
	defer actor.Stop()
	heartbeatNow := func() {
		cmd := NewHeartbeatCmd(context.Background())
		_, err := sendCmd(actor, cmd, cmd.ResultChan())
		require.NoError(t, err)
	}
	fail := func(err error) {
		mocks.progress.mu.Lock()
		defer mocks.progress.mu.Unlock()
		mocks.progress.getCommittedErr = err
	}
	actor.SubscribeTopics("a", "b")
	heartbeatNow()
	require.Equal(t, StateReady, actor.State())

	fail(errors.New("db down"))
	actor.SubscribeTopics("a") // 分配随之减少，重新均衡失败
	heartbeatNow()
	require.Equal(t, StateJoining, actor.State())
	fail(nil)
	actor.SubscribeTopics("a", "b") // 分配与失败之前相同
	heartbeatNow()
	assert.Equal(t, StateReady, actor.State())
}

// registeredByOther 模拟登记起始位置时，上一个持有者刚登记了更早的位置
type registeredByOther struct {
	*mockProgressRepo
	existing []*consumerprogress.Progress
}

func (r registeredByOther) BatchCommitOffsetsWithWatermark(context.Context, string, uint, map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	r.setCommittedOffsets(r.existing)
	return nil
}

func TestConsumerActor_InitialPositionRegisteredByOther(t *testing.T) {
	mocks := newMockConsumerRepos()
	partition := types.PartitionInfo{Topic: "a"}
	mocks.heartbeat.heartbeat = &heartbeat.Heartbeat{GenerationID: 1, AssignedPartitions: []types.PartitionInfo{partition}}
	mocks.message.latestSeqs[partition] = 200
	progress := registeredByOther{mocks.progress, []*consumerprogress.Progress{{Topic: "a", LastConsumedSeq: 100}}}
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Hour, ConsumeStrategy: ConsumeFromLatest},
		WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(progress), WithMessageRepo(mocks.message))
	actor.Start()
	defer actor.Stop()
	actor.SubscribeTopics("a")
	require.Eventually(t, func() bool { return actor.State() == StateReady }, 5*time.Second, 10*time.Millisecond)
	snap, err := actor.pollSnapshot(context.Background(), math.MaxInt64)
	require.NoError(t, err)
	assert.EqualValues(t, 100, snap.Offsets[partition])
}

// 分区移走后逐条确认一批消息时，每个分区只提示一次；重新均衡后再次发生的仍须提示。
func TestConsumerActor_RevokedAckWarnedOnce(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"})
	ack := func() {
		for seq := range int64(100) {
			actor.handleUpdateOffsets(acked{{types.PartitionInfo{Topic: "t"}, nil}: seq + 1}, true)
		}
	}
	ack()
	ack()
	require.Equal(t, 1, strings.Count(logs.String(), "忽略未分配分区的消息确认"))
	actor.generationID++
	ack()
	require.Equal(t, 2, strings.Count(logs.String(), "忽略未分配分区的消息确认"))
}

// 回调卡住时，心跳照常进行，不会有任何错误，须有日志可查；很快返回的不提示。
func TestConsumerActor_SlowCallbackWarned(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	synctest.Test(t, func(t *testing.T) {
		actor := NewConsumerActor(ConsumerConfig{GroupID: "g"})
		for _, d := range []time.Duration{time.Minute, slowCallbackAfter + time.Minute} {
			require.NotContains(t, logs.String(), "onMessage")
			actor.deliver([]ConsumerMessage{{Topic: "t"}}, func([]ConsumerMessage) { time.Sleep(d) })
			time.Sleep(time.Hour)
		}
		require.Equal(t, 1, strings.Count(logs.String(), "onMessage"))
	})
}

// 数据库故障时每次心跳都会记录错误，slog 会把带堆栈的错误展开成数十行。
func TestConsumerActor_ErrorsWithoutStack(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{DSN: "root@tcp(127.0.0.1:1)/x", SkipInitializeWithVersion: true}), &gorm.Config{DisableAutomaticPing: true})
	require.NoError(t, err)
	err = NewConsumerActor(ConsumerConfig{GroupID: "g", DB: db}).handleHeartbeat(t.Context())
	require.Error(t, err)
	require.Equal(t, err.Error(), fmt.Sprintf("%+v", err))
}

// 忘记启动协调器或忘记订阅时，消费者一直收不到消息，须有提示。
func TestConsumer_WarnWhenIdle(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	mocks := newMockConsumerRepos()
	clock := NewFakeClock(time.Now())
	c, err := NewConsumer(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Second},
		WithConsumerRepos(mocks.heartbeat, mocks.progress, mocks.message), WithConsumerClock(clock))
	require.NoError(t, err)
	defer c.Close()
	go func() {
		_ = c.PollLoopTimeout(context.Background(), func(*Consumer, int64) time.Duration { return 0 }, func([]ConsumerMessage) {})
	}()
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "SubscribeTopics") }, 5*time.Second, 10*time.Millisecond)

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{})
	c.SubscribeTopics("t")
	beat := func() {
		cmd := NewHeartbeatCmd(context.Background())
		result, err := sendCmd(c.actor, cmd, cmd.ResultChan())
		require.NoError(t, errors.Join(err, result))
	}
	beat()
	clock.Advance(unassignedWarnAfter - time.Second)
	beat()
	require.NotContains(t, logs.String(), "Coordinator")
	clock.Advance(time.Second)
	beat()
	beat()
	require.Equal(t, 1, strings.Count(logs.String(), "Coordinator"))
}

// Poll 循环出错退出而没有 Close 时，心跳照常进行，分区不会移交，须有提示；一直在 Poll、没有分到分区的不提示。
func TestConsumer_WarnWhenNotPolled(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	mocks := newMockConsumerRepos()
	clock := NewFakeClock(time.Now())
	c, err := NewConsumer(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Hour},
		WithConsumerRepos(mocks.heartbeat, mocks.progress, mocks.message), WithConsumerClock(clock))
	require.NoError(t, err)
	defer c.Close()
	beat := func(after time.Duration) int {
		clock.Advance(after)
		cmd := NewHeartbeatCmd(context.Background())
		result, err := sendCmd(c.actor, cmd, cmd.ResultChan())
		require.NoError(t, errors.Join(err, result))
		return strings.Count(logs.String(), "长时间没有调用 Poll")
	}
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 1})
	c.SubscribeTopics("t")
	require.Eventually(t, func() bool { return c.State() == StateReady }, 5*time.Second, time.Millisecond)
	beat(0)
	require.Zero(t, beat(notPolledWarnAfter), "没有分到分区")

	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 2, AssignedPartitions: []types.PartitionInfo{{Topic: "t"}}})
	beat(0)
	beat(0)
	for range 3 {
		_, err := c.Poll(context.Background(), 0)
		require.NoError(t, err)
		require.Zero(t, beat(notPolledWarnAfter))
	}
	ctx, cancel := context.WithCancel(context.Background())
	polling := make(chan struct{})
	go func() { defer close(polling); _, _ = c.Poll(ctx, time.Hour) }()
	require.Eventually(t, func() bool { return len(c.actor.pollPermit) == 0 }, 5*time.Second, time.Millisecond)
	beat(0)
	require.Zero(t, beat(notPolledWarnAfter), "正在 Poll")
	cancel()
	<-polling

	require.Zero(t, beat(0))
	require.Zero(t, beat(notPolledWarnAfter-time.Second))
	require.Equal(t, 1, beat(time.Second))
	require.Equal(t, 1, beat(time.Second))

	// PollLoop 的回调长时间没有返回，另有提示，见 deliver
	mocks.message.mu.Lock()
	mocks.message.fetchedMessages = []*message.Message{{ID: 1, Seq: 1, Topic: "t"}}
	mocks.message.mu.Unlock()
	ctx, cancel = context.WithCancel(context.Background())
	handling, looped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(looped)
		_ = c.PollLoop(ctx, time.Millisecond, func([]ConsumerMessage) { close(handling); <-ctx.Done() })
	}()
	<-handling
	beat(0)
	require.Equal(t, 1, beat(notPolledWarnAfter), "正在处理消息")
	cancel()
	<-looped

	// 重新均衡一直失败时 PollLoop 仍在等待就绪，没有调用 Poll
	mocks.progress.mu.Lock()
	mocks.progress.getCommittedErr = errors.New("denied")
	mocks.progress.mu.Unlock()
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 3, AssignedPartitions: []types.PartitionInfo{{Topic: "t"}}})
	for _, after := range []time.Duration{0, notPolledWarnAfter, notPolledWarnAfter} {
		clock.Advance(after)
		cmd := NewHeartbeatCmd(context.Background())
		_, _ = sendCmd(c.actor, cmd, cmd.ResultChan())
	}
	require.NotEqual(t, StateReady, c.State())
	require.Equal(t, 1, strings.Count(logs.String(), "长时间没有调用 Poll"))
}

// 心跳间隔大于协调器的超时时间时，成员反复被判为离线，每次心跳都发现重新均衡，来不及消费，须有提示
func TestConsumer_WarnWhenUnstable(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	mocks := newMockConsumerRepos()
	c, err := NewConsumer(ConsumerConfig{GroupID: "g", HeartbeatInterval: time.Second},
		WithConsumerRepos(mocks.heartbeat, mocks.progress, mocks.message), WithConsumerClock(NewFakeClock(time.Now())))
	require.NoError(t, err)
	defer c.Close()
	beat := func(generation uint) {
		mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: generation})
		cmd := NewHeartbeatCmd(context.Background())
		result, err := sendCmd(c.actor, cmd, cmd.ResultChan())
		require.NoError(t, errors.Join(err, result))
	}
	mocks.heartbeat.setHeartbeat(&heartbeat.Heartbeat{GenerationID: 1})
	c.SubscribeTopics("t")
	require.Eventually(t, func() bool { return c.State() == StateReady }, 5*time.Second, time.Millisecond, "等待后台的首次心跳，以免它插在下面的心跳之间")
	beat(1)
	for g := range uint(unstableWarnAfter - 1) {
		beat(2 + g)
	}
	beat(unstableWarnAfter) // 代际没有变化，重新计数
	for g := range uint(unstableWarnAfter - 1) {
		beat(100 + g)
	}
	require.NotContains(t, logs.String(), "HeartbeatInterval")
	beat(200)
	require.Equal(t, 1, strings.Count(logs.String(), "HeartbeatInterval"))
}

// Redis 失联时每次发送都会失败，警告须限制频率，为每个业务事务新建 Producer 时也不例外
func TestProducer_NotifyFailedWarnsOnce(t *testing.T) {
	logs := new(syncBuffer)
	logger.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer logger.SetLogger(nil)
	notifyFailedAt.Store(0)
	for range 10 {
		new(Producer).notifyFailed("c", errors.New("refused"))
	}
	require.Equal(t, 1, strings.Count(logs.String(), "refused"))
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func prepare(inTx bool, offsets acked) PrepareCommitCmd {
	return NewPrepareCommitCmd(context.Background(), inTx, offsets)
}

// 漏配数据库时须在创建时报错，否则到发送或心跳时才因空指针崩溃；漏配消费组的各个服务会共用一个，各收到一部分消息
func TestNew_RequiresConfig(t *testing.T) {
	_, err := NewProducer(ProducerConfig{})
	require.ErrorContains(t, err, "ProducerConfig.DB")
	_, err = NewConsumer(ConsumerConfig{GroupID: "g"})
	require.ErrorContains(t, err, "ConsumerConfig.DB")
	_, err = NewConsumer(ConsumerConfig{})
	require.ErrorContains(t, err, "ConsumerConfig.GroupID")
	_, err = NewConsumer(ConsumerConfig{GroupID: "g", ConsumeStrategy: 2})
	require.ErrorContains(t, err, "ConsumerConfig.ConsumeStrategy", "可能直接取自配置文件，不得崩溃")
	require.Panics(t, func() { NewCoordinator(CoordinatorConfig{LockTable: "t", NodeAddr: "a"}) })

	var unset *gorm.DB // 没有赋值的变量，作为接口与 nil 比较并不相等
	_, err = NewProducer(ProducerConfig{DB: unset})
	require.ErrorContains(t, err, "ProducerConfig.DB")
	_, err = NewConsumer(ConsumerConfig{DB: unset, GroupID: "g"})
	require.ErrorContains(t, err, "ConsumerConfig.DB")
	require.PanicsWithValue(t, "CoordinatorConfig.DB is required", func() { NewCoordinator(CoordinatorConfig{LockTable: "t", NodeAddr: "a", DB: unset}) })

	mocks := newMockConsumerRepos()
	c, err := NewConsumer(ConsumerConfig{GroupID: "g"}, ConsumerOption(WithHeartbeatRepo(mocks.heartbeat)), ConsumerOption(WithProgressRepo(mocks.progress)), ConsumerOption(WithMessageRepo(mocks.message)))
	require.NoError(t, err, "已注入全部仓储")
	c.Close()
}

// 手动模式下很久才提交一次时，确认的耗时不得随投递次数增长；需要单独核对的投递则必须保留
func TestPosition_Compact(t *testing.T) {
	used, tried := &delivery{id: 1, base: 5, done: 8}, &delivery{id: 2, base: 5}
	tried.attempt(8)
	lowest := &delivery{id: 3, base: 3}
	pos := position{seq: 1, from: used}
	for _, d := range []*delivery{tried, lowest} {
		pos = position{seq: pos.seq + 1, from: d}.max(pos).compact()
	}
	for i := range int64(100) {
		pos = position{seq: 10 + i, from: &delivery{id: 10 + i, base: 5}}.max(pos).compact()
	}
	require.EqualValues(t, 109, pos.seq)
	require.EqualValues(t, 109, pos.from.id)
	require.ElementsMatch(t, []*delivery{used, tried, lowest}, pos.others)
	pos = position{seq: 200, from: &delivery{id: 200, base: 1}}.max(pos).compact()
	require.ElementsMatch(t, []*delivery{used, tried}, pos.others, "起点最小的是最近一次投递")
}

// 进度整行丢失后，不得再认为丢失的部分是自己写入的：其后由其他消费者处理的，攒批只提交最后一条时就发现不了
func TestConsumerActor_WrittenAfterProgressRowLost(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), 5, []types.PartitionInfo{p}))
	start := actor.consumedSeqs[p]
	seq := start + 10
	actor.handleUpdateOffsets(acked{{p, &delivery{id: 1, epoch: actor.epoch}}: seq}, false)
	actor.handleCommitted(actor.handlePrepareCommit(prepare(false, nil)))
	require.Equal(t, seq, actor.handlePollSnapshot(nil, 0).Written[p])

	mocks.progress.setCommittedOffsets(nil)
	require.NoError(t, actor.clearAndFetchOffsetsForNewAssignment(context.Background(), 6, []types.PartitionInfo{p}))
	require.Equal(t, start, actor.consumedSeqs[p])
	require.LessOrEqual(t, actor.handlePollSnapshot(nil, 0).Written[p], start)
}

// 重新投递的比原来少时，提交它们之后，其余的按原来投递的时间计算，不得重新等满 timeout；最近一次投递作废时立即重新投递。
func TestConsumerActor_ShrunkRedelivery(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	mocks := newMockConsumerRepos()
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"}, WithHeartbeatRepo(mocks.heartbeat), WithProgressRepo(mocks.progress), WithMessageRepo(mocks.message))
	snap := PollSnapshotResult{Assignment: []types.PartitionInfo{p}, Offsets: map[types.PartitionInfo]int64{}, Epoch: 1}
	deliver := func(at time.Duration, seqs ...int64) *delivery {
		d := &delivery{epoch: 1}
		actor.pollStart, actor.polled = time.Now(), at
		actor.recordDelivery(snap, lo.Map(seqs, func(seq int64, _ int) ConsumerMessage { return ConsumerMessage{Topic: "t", Seq: seq, delivery: d} }))
		return d
	}
	uncommitted := func(offset int64) *delivery {
		snap.Offsets[p] = offset
		d, ok := actor.uncommitted(snap, p)
		return lo.Ternary(ok, d.last, nil)
	}
	first := deliver(0, 1, 2, 3, 4, 5, 6, 7, 8)
	second := deliver(time.Minute, 1, 2)
	require.Same(t, second, uncommitted(1))
	left, ok := actor.redeliverIn(snap, time.Second)
	require.True(t, ok)
	require.Greater(t, left, 500*time.Millisecond)
	require.Same(t, first, uncommitted(2))
	snap.Redeliver = map[types.PartitionInfo]bool{p: true}
	left, ok = actor.redeliverIn(snap, time.Second)
	require.True(t, ok)
	require.Negative(t, left)

	third := deliver(time.Minute, 3, 4)
	require.Same(t, third, uncommitted(2))
	require.EqualValues(t, 8, actor.delivered[p].end())
	third.voidAt.Store(1)
	require.Nil(t, uncommitted(2))
	require.Same(t, first, uncommitted(4))
	fourth := deliver(time.Minute, 5, 6, 7, 8, 9)
	require.Same(t, fourth, uncommitted(8))
	require.Nil(t, actor.delivered[p].prev)
	require.Nil(t, uncommitted(9))
}

// 是否曾由自己写入过，由数据库取得行锁之后再判断：等待期间才得知的也算，重试已生效的同一批、进度其后又丢失的则不算
func TestPosition_WrittenWhileWaiting(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	actor := NewConsumerActor(ConsumerConfig{GroupID: "g"})
	d := &delivery{id: 1}
	early, retried := position{seq: 5, from: d}.offset(), position{seq: 5, from: d, retry: true}.offset()
	next := &consumerprogress.Progress{LastConsumedSeq: 20, LastDelivery: 2}
	check := func(wantEarly, wantRetried bool) {
		t.Helper()
		require.Equal(t, wantEarly, early.Covered(next, true))
		require.Equal(t, wantRetried, retried.Covered(next, true))
		require.False(t, early.Covered(next, false), "已在另一个实例上")
	}
	check(false, false)
	actor.wrote(p, d, 5)
	check(true, false)
	actor.wrote(p, d, 10)
	check(true, true)
	actor.endHistory(p)
	check(false, false)
	actor.wrote(p, d, 5)
	check(true, false)
	require.False(t, position{seq: 5}.offset().Covered(next, true), "重新构造的消息")
}

// 尚未提交的消息已由其他消费者处理时，其后的投递须报错一次；由本消费者自己写入的进度不算，也不得接连报错
func TestDelivery_Overtaken(t *testing.T) {
	p := types.PartitionInfo{Topic: "t"}
	last, written := deliveredState{}, int64(0)
	poll := func(base, maxSeq int64) *delivery {
		d := last.next(PollSnapshotResult{Offsets: map[types.PartitionInfo]int64{p: base}, Written: map[types.PartitionInfo]int64{p: written}}, p)
		last = deliveredState{maxSeq: maxSeq, last: d}
		return d
	}
	first := poll(0, 10)
	assert.False(t, first.overtaken())
	assert.False(t, poll(0, 20).overtaken(), "重新投递")
	written = 10
	assert.False(t, poll(10, 20).overtaken(), "由较早的投递写入")

	last, written = deliveredState{}, 0
	first = poll(0, 10)
	second := poll(5, 20) // 其他消费者处理到 5
	assert.True(t, second.overtaken())
	third := poll(5, 20) // 处理时间超过 timeout，提交之前又重新投递
	assert.True(t, third.overtaken())
	first.abandoned.Store(true)
	assert.False(t, second.overtaken() || third.overtaken(), "已报过错")
	assert.False(t, poll(5, 20).overtaken())
	written = 20
	assert.False(t, poll(20, 30).overtaken())
	assert.True(t, poll(30, 40).overtaken(), "其他消费者又处理到 30")
	written = 25
	assert.True(t, poll(25, 40).overtaken(), "进度随故障切换变小")
}
