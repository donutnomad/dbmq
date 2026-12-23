package dbmq

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
)

// 间隔、超时、数量为负数时使用默认值，而不是使后台 goroutine 崩溃或每次操作都报错。
func TestConfig_NegativeValues(t *testing.T) {
	c := ConsumerConfig{HeartbeatInterval: -1, AutoCommitInterval: -1, HeartbeatOperationTimeout: -1, PollFetchTimeout: -1, PollFetchLimit: -1}
	d := ConsumerConfig{}
	assert.Equal(t, d.GetHeartbeatInterval(), c.GetHeartbeatInterval())
	assert.Equal(t, d.GetHeartbeatOperationTimeout(), c.GetHeartbeatOperationTimeout())
	assert.Equal(t, d.GetPollFetchTimeout(), c.GetPollFetchTimeout())
	assert.Equal(t, d.GetPollFetchLimit(), c.GetPollFetchLimit())

	assert.Equal(t, 5*time.Second, c.GetAutoCommitInterval())

	co, defaults := CoordinatorConfig{HeartbeatTimeout: -1, RebalanceInterval: -1, RebalanceTimeout: -1, RetentionCheckInterval: -1, SequenceInterval: -1}, CoordinatorConfig{}
	co.validate()
	defaults.validate()
	assert.Equal(t, defaults, co)
}

// 多个 goroutine 共用一组公共属性时，不得互相覆盖（-race）。
func TestStartConsumerSpan_SharedAttributes(t *testing.T) {
	common := append(make([]attribute.KeyValue, 0, 16), attribute.String("service", "x"))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			_, span := ConsumerMessage{Topic: "t", ID: int64(i)}.StartConsumerSpan(context.Background(), "", common...)
			span.End()
		})
	}
	wg.Wait()
	assert.Empty(t, common[:cap(common)][1].Key)
}
