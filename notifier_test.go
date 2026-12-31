package dbmq

import (
	"testing"

	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNotifier_ChannelConversion(t *testing.T) {
	testCases := []struct {
		name      string
		partition types.PartitionInfo
	}{
		{
			name:      "simple topic",
			partition: types.PartitionInfo{Topic: "test-topic", Partition: 0},
		},
		{
			name:      "topic with numbers",
			partition: types.PartitionInfo{Topic: "topic123", Partition: 5},
		},
		{
			name:      "topic with underscores",
			partition: types.PartitionInfo{Topic: "my_topic_name", Partition: 10},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// 转换为 channel 名称
			channels := partitionToChannels([]types.PartitionInfo{tc.partition})
			require.Len(t, channels, 1)

			// 验证 channel 名称格式
			assert.Contains(t, channels[0], "mq_notify:")
			assert.Contains(t, channels[0], tc.partition.Topic)

			// 转换回分区信息
			parsed, err := channelToPartition(channels[0])
			require.NoError(t, err)
			assert.Equal(t, tc.partition.Topic, parsed.Topic)
			assert.Equal(t, tc.partition.Partition, parsed.Partition)
		})
	}
}

// TestChannelToPartition_Invalid 验证畸形频道名返回 error 而非静默接受。
func TestChannelToPartition_Invalid(t *testing.T) {
	invalid := []string{
		"mq_notify:topic:0",   // 旧格式（无 hash tag），升级后应拒绝
		"mq_notify:{topic:0",  // 缺少结尾 }
		"mq_notify:{topic-0}", // 缺少冒号分隔
		"mq_notify:{topic:x}", // partition 非数字
		"mq_notify:{:0}",      // topic 为空
		"other:{topic:0}",     // 前缀不匹配
	}
	for _, ch := range invalid {
		_, err := channelToPartition(ch)
		assert.Error(t, err, "应拒绝畸形频道: %s", ch)
	}
}

// 频道名须能还原为分区，Topic 含冒号时也是
func TestNotify_ChannelRoundTrip(t *testing.T) {
	cases := []struct {
		topic     string
		partition uint
	}{
		{"orders", 0},
		{"events", 7},
		{"a:b:c", 3},
	}
	for _, c := range cases {
		parsed, err := channelToPartition(notifyChannel(c.topic, c.partition))
		require.NoError(t, err)
		assert.Equal(t, c.topic, parsed.Topic)
		assert.Equal(t, c.partition, parsed.Partition)
	}
}
