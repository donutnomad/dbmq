//go:build integration

package dbmq

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const integrationLeaderLockTable = "mq_coordinator_leader_lock"

func integrationJSONValue(s string) []byte {
	b, _ := json.Marshal(s)
	return b
}

func TestIntegration_FullFlow(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 1. Create a Topic for the test using AdminClient
	admin := NewAdminClient(dbClient)
	var err error
	require.NoError(t, err)

	topicReq := NewTopicRequest{
		Name:          "integration-topic",
		NumPartitions: 1,
	}
	err = admin.CreateTopic(context.Background(), topicReq)
	require.NoError(t, err)

	// 2. Start Coordinator
	coordConf := CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 1 * time.Second,
	}
	coordinator := NewCoordinator(coordConf)
	coordinator.Start()
	defer coordinator.Stop()

	// Wait for the coordinator to become leader
	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond, "Coordinator did not become leader")

	// 3. Start Producer and Send a Message First
	producerConf := ProducerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		NotificationEnabled: false, // 禁用通知以避免超时
	}
	producer, err := NewProducer(producerConf)
	require.NoError(t, err)

	testKey := "test-key"
	testValue := integrationJSONValue("hello world")
	sentMsg := &ProducerMessage{
		Topic: topicReq.Name,
		Key:   testKey,
		Value: testValue,
	}
	log.Printf("Sending message: key=%s, value=%s", testKey, string(testValue))
	sendResult, err := producer.Send(context.Background(), *sentMsg)
	require.NoError(t, err)
	assert.Equal(t, uint(0), sendResult.Partition)
	log.Printf("Message sent successfully: partition=%d, offset=%d", sendResult.Partition, sendResult.Offset)

	// 4. Start Consumer After Message is Sent
	consumerGroup := "test-group-1"
	consumerConf := ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             consumerGroup,
		NotificationEnabled: false, // 禁用通知以避免超时
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
		ConsumeStrategy:     ConsumeFromEarliest, // 从最早的消息开始消费
	}
	consumer, err := NewConsumer(consumerConf)
	require.NoError(t, err)
	consumer.SubscribeTopics(topicReq.Name)
	defer consumer.Close()

	// Wait for the rebalance to happen and partitions to be assigned
	// We need to ensure the consumer has been assigned partitions and is not in rebalancing state
	log.Printf("Waiting for consumer to be ready...")
	require.Eventually(t, func() bool {
		ready := consumer.IsReady()
		log.Printf("Consumer ready: %v", ready)
		return ready
	}, 10*time.Second, 500*time.Millisecond, "Consumer should be ready (assigned partitions and not rebalancing)")
	log.Printf("Consumer is ready! Proceeding to poll messages...")

	// 5. Consumer Polls and Receives the Message
	log.Printf("Starting to poll for messages...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	receivedMsgs, err := consumer.Poll(ctx, 5*time.Second)
	log.Printf("Poll completed, received %d messages", len(receivedMsgs))
	require.NoError(t, err)
	require.Len(t, receivedMsgs, 1, "Consumer should have received exactly one message")

	receivedMsg := receivedMsgs[0]
	assert.Equal(t, topicReq.Name, receivedMsg.Topic)
	assert.Equal(t, testKey, receivedMsg.Key)
	assert.Equal(t, testValue, receivedMsg.Value)
	assert.Equal(t, sendResult.Offset, receivedMsg.ID)

	// 6. Commit the offset
	consumer.Acknowledge(receivedMsg)
	err = consumer.CommitSync(ctx)
	require.NoError(t, err)

	// 7. Verify the commit in the database
	var committedOffset consumerprogressrepo.ProgressPO
	err = dbClient.Where(&consumerprogressrepo.ProgressPO{
		GroupID:   consumerGroup,
		Topic:     topicReq.Name,
		Partition: 0,
	}).First(&committedOffset).Error
	require.NoError(t, err, "Failed to find the committed offset in the database")
	assert.Equal(t, receivedMsg.Seq, committedOffset.LastConsumedSeq, "Committed offset in DB does not match sent message offset")
	log.Printf("Successfully verified committed offset in DB: %d", committedOffset.LastConsumedSeq)
}

// TestIntegration_TriggerRebalanceWakesPollLoop 从 TriggerRebalance API 的持久化
// 副作用开始，覆盖 coordinator -> heartbeat -> actor -> PollLoop 完整恢复链。
// API 到 IncrementGenerationID 的调用边界由 dbmqapi 单元测试覆盖。
func TestIntegration_TriggerRebalanceWakesPollLoop(t *testing.T) {
	dbClient, _ := setupIntegrationTest(t)

	const (
		topic   = "trigger-rebalance-topic"
		groupID = "trigger-rebalance-group"
	)

	admin := NewAdminClient(dbClient)
	require.NoError(t, admin.CreateTopic(context.Background(), NewTopicRequest{
		Name:          topic,
		NumPartitions: 1,
	}))

	coordinator := NewCoordinator(CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "trigger-rebalance-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 200 * time.Millisecond,
	})
	coordinator.Start()
	defer coordinator.Stop()
	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	producer, err := NewProducer(ProducerConfig{DB: dbClient})
	require.NoError(t, err)
	_, err = producer.Send(context.Background(), ProducerMessage{
		Topic: topic,
		Key:   "pending-message",
		Value: integrationJSONValue("consume-after-rebalance"),
	})
	require.NoError(t, err)
	// 协调器刚启动时最多晚约 500ms 编号。重新均衡后只立即拉取一次，之后由自定义的 waiter 阻塞，届时须已编号
	require.Eventually(t, func() bool {
		var unnumbered int64
		return dbClient.Raw("SELECT COUNT(*) FROM mq_message_batches WHERE last_seq IS NULL").Scan(&unnumbered).Error == nil && unnumbered == 0
	}, 10*time.Second, 10*time.Millisecond)

	waiter := newBlockingWaiter()
	defer close(waiter.release)
	consumerConfig := ConsumerConfig{
		DB:                dbClient,
		GroupID:           groupID,
		Topics:            []string{topic},
		HeartbeatInterval: 100 * time.Millisecond,
		ConsumeStrategy:   ConsumeFromEarliest,
	}
	actor := NewConsumerActor(consumerConfig, WithWaiter(waiter))
	actor.Start()
	consumer := &Consumer{config: consumerConfig, actor: actor}
	consumer.SubscribeTopics(topic)
	defer consumer.Close()
	require.Eventually(t, consumer.IsReady, 10*time.Second, 100*time.Millisecond)

	pollCtx, cancelPoll := context.WithCancel(context.Background())
	defer cancelPoll()
	errCh := make(chan error, 1)
	received := make(chan []ConsumerMessage, 1)
	go func() {
		errCh <- consumer.PollLoop(pollCtx, time.Hour, func(messages []ConsumerMessage) {
			received <- messages
			cancelPoll()
		})
	}()

	select {
	case <-waiter.waitCalled:
	case <-time.After(3 * time.Second):
		t.Fatal("PollLoop 未进入长等待")
	}

	groupRepo := consumergrouprepo.New(dbClient)
	generationBefore, err := groupRepo.GetGeneration(context.Background(), groupID)
	require.NoError(t, err)
	require.NotNil(t, generationBefore)
	triggeredGeneration, err := groupRepo.IncrementGenerationID(context.Background(), groupID)
	require.NoError(t, err)
	require.Greater(t, triggeredGeneration, generationBefore.GenerationID)

	select {
	case messages := <-received:
		require.Len(t, messages, 1)
		require.Equal(t, "pending-message", messages[0].Key)
	case err := <-errCh:
		t.Fatalf("PollLoop 在 rebalance 恢复前退出: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("TriggerRebalance 后 PollLoop 未消费积压消息")
	}

	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("PollLoop 消费消息后未退出")
	}
}

func TestIntegration_MultiConsumerGroups(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 1. 创建测试主题（2个分区）使用AdminClient
	admin := NewAdminClient(dbClient)
	var err error
	require.NoError(t, err)

	topicReq := NewTopicRequest{
		Name:          "multi-group-topic",
		NumPartitions: 2,
	}
	err = admin.CreateTopic(context.Background(), topicReq)
	require.NoError(t, err)

	// 2. 启动协调器
	coordConf := CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 1 * time.Second,
	}
	coordinator := NewCoordinator(coordConf)
	coordinator.Start()
	defer coordinator.Stop()

	// 等待协调器成为leader
	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	// 3. 启动两个消费者组
	group1 := "test-group-1"
	group2 := "test-group-2"

	// 创建消费者组1的两个消费者
	consumer1_1, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             group1,
		NotificationEnabled: false, // 禁用通知以避免超时
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	defer consumer1_1.Close()

	consumer1_2, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             group1,
		NotificationEnabled: false, // 禁用通知以避免超时
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	defer consumer1_2.Close()

	// 创建消费者组2的消费者
	consumer2, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             group2,
		NotificationEnabled: false, // 禁用通知以避免超时
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	defer consumer2.Close()

	// 订阅主题
	consumer1_1.SubscribeTopics(topicReq.Name)
	consumer1_2.SubscribeTopics(topicReq.Name)
	consumer2.SubscribeTopics(topicReq.Name)

	// 等待所有消费者准备就绪
	consumers := []*Consumer{consumer1_1, consumer1_2, consumer2}
	for i, c := range consumers {
		require.Eventually(t, func() bool {
			return c.IsReady()
		}, 10*time.Second, 500*time.Millisecond, "Consumer %d should be ready", i)
	}

	// 4. 创建生产者并发送消息
	producer, err := NewProducer(ProducerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		NotificationEnabled: false, // 禁用通知以避免超时
	})
	require.NoError(t, err)

	// 发送消息到两个分区
	messages := []struct {
		key   string
		value string
	}{
		{"key1", "message1"},
		{"key2", "message2"},
		{"key3", "message3"},
		{"key4", "message4"},
	}

	for _, msg := range messages {
		_, err := producer.Send(context.Background(), ProducerMessage{
			Topic: topicReq.Name,
			Key:   msg.key,
			Value: integrationJSONValue(msg.value),
		})
		require.NoError(t, err)
	}

	// 5. 消费者轮询消息（不依赖Redis通知）
	var allMessages []ConsumerMessage
	for _, consumer := range consumers {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		receivedMsgs, err := consumer.Poll(ctx, 5*time.Second)
		cancel()
		require.NoError(t, err)
		allMessages = append(allMessages, receivedMsgs...)

		if len(receivedMsgs) > 0 {
			consumer.Acknowledge(receivedMsgs...)
			commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = consumer.CommitSync(commitCtx)
			cancel()
			require.NoError(t, err)
		}
	}

	// 6. 验证消息分布
	assert.True(t, len(allMessages) > 0, "至少应该收到一些消息")

	// 验证每个消费者组都有提交的偏移量
	for _, groupID := range []string{group1, group2} {
		var offsets []consumerprogressrepo.ProgressPO
		err = dbClient.Where("group_id = ?", groupID).Find(&offsets).Error
		require.NoError(t, err)
		assert.True(t, len(offsets) > 0, "消费者组 %s 应该有提交的偏移量", groupID)
	}
}

func TestIntegration_ConsumerFailover(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 1. 创建测试主题使用AdminClient
	admin := NewAdminClient(dbClient)
	var err error
	require.NoError(t, err)

	topicReq := NewTopicRequest{
		Name:          "failover-topic",
		NumPartitions: 2,
	}
	err = admin.CreateTopic(context.Background(), topicReq)
	require.NoError(t, err)

	// 2. 启动协调器
	coordConf := CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  3 * time.Second, // 较短的超时时间以便快速故障检测
		RebalanceInterval: 1 * time.Second,
	}
	coordinator := NewCoordinator(coordConf)
	coordinator.Start()
	defer coordinator.Stop()

	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	// 3. 启动第一个消费者
	consumer1, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             "failover-group",
		NotificationEnabled: false, // 禁用通知
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	consumer1.SubscribeTopics(topicReq.Name)

	// 等待消费者准备就绪
	require.Eventually(t, consumer1.IsReady, 10*time.Second, 500*time.Millisecond)

	// 4. 发送一些消息
	producer, err := NewProducer(ProducerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		NotificationEnabled: false,
	})
	require.NoError(t, err)

	for i := 0; i < 4; i++ {
		_, err := producer.Send(context.Background(), ProducerMessage{
			Topic: topicReq.Name,
			Key:   fmt.Sprintf("key-%d", i),
			Value: integrationJSONValue(fmt.Sprintf("value-%d", i)),
		})
		require.NoError(t, err)
	}

	// 5. 消费者1消费消息
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	msgs1, err := consumer1.Poll(ctx, 2*time.Second)
	cancel()
	require.NoError(t, err)

	if len(msgs1) > 0 {
		consumer1.Acknowledge(msgs1...)
		require.NoError(t, consumer1.CommitSync(context.Background()))
	}

	// 6. 启动第二个消费者
	consumer2, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             "failover-group",
		NotificationEnabled: false,
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	defer consumer2.Close()
	consumer2.SubscribeTopics(topicReq.Name)

	// 等待重新平衡
	time.Sleep(3 * time.Second)

	// 7. 关闭第一个消费者（模拟故障）
	consumer1.Close()

	// 等待故障检测和重新平衡
	time.Sleep(5 * time.Second)

	// 8. 验证第二个消费者接管了所有分区
	require.Eventually(t, consumer2.IsReady, 10*time.Second, 500*time.Millisecond)

	// 9. 验证消费者2可以消费剩余消息
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	msgs2, err := consumer2.Poll(ctx2, 2*time.Second)
	cancel2()
	require.NoError(t, err)

	// 验证至少收到了一些消息
	totalMsgs := len(msgs1) + len(msgs2)
	assert.True(t, totalMsgs > 0, "应该总共收到一些消息")

	if len(msgs2) > 0 {
		consumer2.Acknowledge(msgs2...)
		require.NoError(t, consumer2.CommitSync(context.Background()))
	}

	// 10. 验证偏移量记录
	var offsets []consumerprogressrepo.ProgressPO
	err = dbClient.Where("group_id = ?", "failover-group").Find(&offsets).Error
	require.NoError(t, err)
	assert.True(t, len(offsets) > 0, "应该有提交的偏移量记录")
}

func TestIntegration_MessageCleanup(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 1. Create a test topic with a short retention period.
	admin := NewAdminClient(dbClient)
	retentionMs := int64(10 * 1000) // 10s retention for quick testing
	topicReq := NewTopicRequest{
		Name:          "cleanup-topic-correct",
		NumPartitions: 1,
		Config:        &TopicConfig{RetentionMs: &retentionMs},
	}
	err := admin.CreateTopic(context.Background(), topicReq)
	require.NoError(t, err)

	// 2. Start the Coordinator.
	coordConf := CoordinatorConfig{
		LockTable:              integrationLeaderLockTable,
		NodeAddr:               "test-node",
		DB:                     dbClient,
		HeartbeatTimeout:       5 * time.Second,
		RebalanceInterval:      1 * time.Second,
		RetentionCheckInterval: 100 * time.Millisecond, // Check frequently
		DefaultRetentionAge:    1 * time.Hour,          // Default age is long
	}
	coordinator := NewCoordinator(coordConf)
	coordinator.Start()
	defer coordinator.Stop()
	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	// 3. Create a producer.
	producer, err := NewProducer(ProducerConfig{
		DB:    dbClient,
		Redis: redisClient,
	})
	require.NoError(t, err)

	// 4. Send two "old" messages and two "new" messages.
	var oldMsgIDs []int64
	var newMsgIDs []int64

	// Send old messages
	for i := 0; i < 2; i++ {
		result, err := producer.Send(context.Background(), ProducerMessage{Topic: topicReq.Name, Value: integrationJSONValue("old")})
		require.NoError(t, err)
		// Manually update timestamp to be older than retention period
		err = dbClient.Model(&messagerepo.MessagePO{}).Where("id = ?", result.Offset).Update("created_at", time.Now().Add(-1*time.Hour)).Error
		require.NoError(t, err)
		err = dbClient.Model(&messagerepo.BatchPO{}).Where("first_id = ?", result.Offset).Update("created_at", time.Now().Add(-1*time.Hour)).Error
		require.NoError(t, err)
		oldMsgIDs = append(oldMsgIDs, result.Offset)
	}

	// Send new messages
	for i := 0; i < 2; i++ {
		result, err := producer.Send(context.Background(), ProducerMessage{Topic: topicReq.Name, Value: integrationJSONValue("new")})
		require.NoError(t, err)
		newMsgIDs = append(newMsgIDs, result.Offset)
	}

	// 在线消费组尚未消费的消息不会被清理，因此先等过期消息清理完再启动消费者
	require.Eventually(t, func() bool {
		var n int64
		err := dbClient.Model(&messagerepo.MessagePO{}).Where("id IN ?", oldMsgIDs).Count(&n).Error
		return err == nil && n == 0
	}, 10*time.Second, 50*time.Millisecond)

	// 5. Create a consumer and consume the remaining messages.
	consumer, err := NewConsumer(ConsumerConfig{
		DB:              dbClient,
		GroupID:         "cleanup-group",
		Topics:          []string{topicReq.Name},
		ConsumeStrategy: ConsumeFromEarliest,
	})
	require.NoError(t, err)
	defer consumer.Close()
	consumer.SubscribeTopics(topicReq.Name)
	require.Eventually(t, consumer.IsReady, 10*time.Second, 200*time.Millisecond)

	msgs, err := consumer.Poll(context.Background(), 5*time.Second)
	require.NoError(t, err)
	// 前面手动修改了时间，所以那些都已经过期了，现在消费者消费剩下的两条消息，会按照已消费的逻辑清理
	require.Len(t, msgs, 2, "过期消息已被清理，应只剩两条新消息")

	// 新消息已消费但未过期，不应被清理
	err = consumer.CommitMessage(context.Background(), msgs[len(msgs)-1])
	require.NoError(t, err, "Failed to commit offset")

	// 6. Wait for the retention period and cleanup cycle.
	time.Sleep(300 * time.Millisecond) // Wait longer than retention_ms and check interval

	// 7. Manually trigger cleanup for consistent testing.
	err = coordinator.CleanupExpiredMessages(context.Background())
	require.NoError(t, err)

	// 8. Verify that ONLY the old, consumed messages were deleted.
	// Old messages should be gone.
	for _, msgID := range oldMsgIDs {
		var count int64
		err = dbClient.Model(&messagerepo.MessagePO{}).Where("id = ?", msgID).Count(&count).Error
		require.NoError(t, err)
		assert.Equal(t, int64(0), count, "Consumed and expired message (ID: %d) should have been deleted", msgID)
	}

	// New messages should still exist.
	for _, msgID := range newMsgIDs {
		var count int64
		err = dbClient.Model(&messagerepo.MessagePO{}).Where("id = ?", msgID).Count(&count).Error
		require.NoError(t, err)
		assert.Equal(t, int64(1), count, "New message (ID: %d) should not have been deleted", msgID)
	}
}

func TestIntegration_RedisNotification(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 1. 创建测试主题使用AdminClient
	admin := NewAdminClient(dbClient)
	var err error
	require.NoError(t, err)

	topicReq := NewTopicRequest{
		Name:          "notification-topic",
		NumPartitions: 1,
	}
	err = admin.CreateTopic(context.Background(), topicReq)
	require.NoError(t, err)

	// 2. 启动协调器
	coordConf := CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 1 * time.Second,
	}
	coordinator := NewCoordinator(coordConf)
	coordinator.Start()
	defer coordinator.Stop()

	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	// 3. 启动消费者（启用通知）
	consumer, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             "notification-group",
		NotificationEnabled: true, // 启用通知进行测试
		Topics:              []string{topicReq.Name},
		HeartbeatInterval:   1 * time.Second,
	})
	require.NoError(t, err)
	defer consumer.Close()

	consumer.SubscribeTopics(topicReq.Name)
	require.Eventually(t, consumer.IsReady, 10*time.Second, 500*time.Millisecond)

	// 等待额外的时间确保Redis订阅完全建立
	time.Sleep(2 * time.Second)

	// 4. 创建生产者（启用通知）
	producer, err := NewProducer(ProducerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		NotificationEnabled: true, // 启用通知进行测试
	})
	require.NoError(t, err)

	// 5. 发送消息并验证基本功能
	_, err = producer.Send(context.Background(), ProducerMessage{
		Topic: topicReq.Name,
		Key:   "test-key",
		Value: integrationJSONValue("test-value"),
	})
	require.NoError(t, err)

	// 等待一小段时间让Redis通知传播
	time.Sleep(100 * time.Millisecond)

	// 6. 验证消费者可以接收消息（使用较短的超时）
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	receivedMsgs, err := consumer.Poll(ctx, 3*time.Second)
	require.NoError(t, err)

	// 验证收到了消息
	assert.True(t, len(receivedMsgs) > 0, "应该收到至少一条消息")

	if len(receivedMsgs) > 0 {
		assert.Equal(t, "test-key", receivedMsgs[0].Key)
		assert.Equal(t, integrationJSONValue("test-value"), receivedMsgs[0].Value)

		// 提交偏移量
		consumer.Acknowledge(receivedMsgs...)
		err = consumer.CommitSync(ctx)
		require.NoError(t, err)
	}

	// 7. 验证偏移量已提交
	var offset consumerprogressrepo.ProgressPO
	err = dbClient.Where(&consumerprogressrepo.ProgressPO{
		GroupID:   "notification-group",
		Topic:     topicReq.Name,
		Partition: 0,
	}).First(&offset).Error
	require.NoError(t, err)
	assert.True(t, offset.LastConsumedSeq > 0, "偏移量应该已提交")
}

// TestIntegration_ConsumerInitialization 验证消费者初始化流程
func TestIntegration_ConsumerInitialization(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 创建 Topic
	admin := NewAdminClient(dbClient)
	err := admin.CreateTopic(context.Background(), NewTopicRequest{
		Name:          "init-test-topic",
		NumPartitions: 3,
	})
	require.NoError(t, err)

	// 启动协调器
	coordinator := NewCoordinator(CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 1 * time.Second, // 短间隔加快测试
	})
	coordinator.Start()
	defer coordinator.Stop()

	// 等待协调器成为领导者
	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond,
		"Coordinator should become leader")

	// 创建消费者
	consumer, err := NewConsumer(ConsumerConfig{
		DB:                  dbClient,
		Redis:               redisClient,
		GroupID:             "init-test-group",
		NotificationEnabled: false,
		Topics:              []string{"init-test-topic"},
		HeartbeatInterval:   500 * time.Millisecond, // 短间隔加快测试
		ConsumeStrategy:     ConsumeFromEarliest,
	})
	require.NoError(t, err)
	defer consumer.Close()

	// 订阅主题
	consumer.SubscribeTopics("init-test-topic")

	// 关键断言 1: 消费者应在合理时间内完成初始化
	require.Eventually(t, consumer.IsReady, 5*time.Second, 100*time.Millisecond,
		"Consumer should complete initialization within 5 seconds")

	// 关键断言 2: 验证数据库中有心跳记录
	var count int64
	err = dbClient.Model(&heartbeatrepo.HeartbeatPO{}).
		Where("group_id = ? AND consumer_id = ?", "init-test-group", consumer.ID()).
		Count(&count).Error
	require.NoError(t, err)
	assert.Equal(t, int64(1), count, "Heartbeat record should exist in database")

	// 关键断言 3: 验证 generation_id 已被协调器设置
	var hb heartbeatrepo.HeartbeatPO
	err = dbClient.Where("group_id = ? AND consumer_id = ?",
		"init-test-group", consumer.ID()).First(&hb).Error
	require.NoError(t, err)
	assert.Greater(t, hb.GenerationID, uint(0),
		"Generation ID should be set by coordinator")

	// 关键断言 4: 验证有分区分配
	partitions := []heartbeatrepo.PartitionInfo(hb.AssignedPartitions)
	assert.NotEmpty(t, partitions, "Consumer should have partition assignments")
}

// TestIntegration_ConcurrentConsumerInitialization 验证多消费者并发初始化
func TestIntegration_ConcurrentConsumerInitialization(t *testing.T) {
	dbClient, redisClient := setupIntegrationTest(t)

	// 创建 Topic
	admin := NewAdminClient(dbClient)
	err := admin.CreateTopic(context.Background(), NewTopicRequest{
		Name:          "concurrent-test-topic",
		NumPartitions: 6,
	})
	require.NoError(t, err)

	// 启动协调器
	coordinator := NewCoordinator(CoordinatorConfig{
		LockTable:         integrationLeaderLockTable,
		NodeAddr:          "test-node",
		DB:                dbClient,
		HeartbeatTimeout:  5 * time.Second,
		RebalanceInterval: 1 * time.Second,
	})
	coordinator.Start()
	defer coordinator.Stop()

	require.Eventually(t, coordinator.IsLeader, 10*time.Second, 100*time.Millisecond)

	// 同时启动 3 个消费者
	numConsumers := 3
	consumers := make([]*Consumer, numConsumers)
	errCh := make(chan error, numConsumers)

	for i := 0; i < numConsumers; i++ {
		go func(idx int) {
			consumer, err := NewConsumer(ConsumerConfig{
				DB:                  dbClient,
				Redis:               redisClient,
				GroupID:             "concurrent-test-group",
				Topics:              []string{"concurrent-test-topic"},
				HeartbeatInterval:   500 * time.Millisecond,
				NotificationEnabled: false,
				ConsumeStrategy:     ConsumeFromEarliest,
			})
			if err != nil {
				errCh <- err
				return
			}
			consumer.SubscribeTopics("concurrent-test-topic")
			consumers[idx] = consumer
			errCh <- nil
		}(i)
	}

	// 等待所有消费者创建完成
	for i := 0; i < numConsumers; i++ {
		err := <-errCh
		require.NoError(t, err)
	}

	defer func() {
		for _, c := range consumers {
			if c != nil {
				c.Close()
			}
		}
	}()

	// 验证所有消费者都能完成初始化
	for i, consumer := range consumers {
		require.Eventually(t, consumer.IsReady, 10*time.Second, 100*time.Millisecond,
			fmt.Sprintf("Consumer %d should initialize successfully", i))
	}

	// 验证分区分配无重复
	assignmentMap := make(map[string]string) // partition -> consumer_id
	for _, consumer := range consumers {
		var hb heartbeatrepo.HeartbeatPO
		err := dbClient.Where("group_id = ? AND consumer_id = ?",
			"concurrent-test-group", consumer.ID()).First(&hb).Error
		require.NoError(t, err)

		partitions := []heartbeatrepo.PartitionInfo(hb.AssignedPartitions)

		for _, p := range partitions {
			key := fmt.Sprintf("%s-%d", p.Topic, p.Partition)
			if existingConsumerID, exists := assignmentMap[key]; exists {
				t.Errorf("Partition %s assigned to both %s and %s",
					key, existingConsumerID, consumer.ID())
			}
			assignmentMap[key] = consumer.ID()
		}
	}

	// 验证所有分区都被分配
	assert.Len(t, assignmentMap, 6, "All 6 partitions should be assigned")
}
