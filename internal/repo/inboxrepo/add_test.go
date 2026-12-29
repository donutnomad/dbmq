package inboxrepo

import (
	"testing"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
)

// 单条 INSERT 不得超过服务端的 max_allowed_packet，它可能只有几 MB。
func TestInsertChunks(t *testing.T) {
	messages := lo.Times(350, func(i int) *message.Message { return &message.Message{ID: int64(i)} })
	for i := 100; i < 110; i++ {
		messages[i].Body = make([]byte, 300<<10)
	}
	messages[200].Body = make([]byte, 5<<20)
	messages[201].Headers = map[string]string{"k": string(make([]byte, 5<<20))}
	chunks := insertChunks(messages)
	for _, chunk := range chunks {
		size := lo.SumBy(chunk, func(m *message.Message) int { return len(m.Body) + len(m.Headers["k"]) })
		assert.True(t, size <= insertChunkBytes || len(chunk) == 1, "%d 条共 %d 字节", len(chunk), size)
		assert.LessOrEqual(t, len(chunk), insertChunkSize)
	}
	assert.Equal(t, messages, lo.Flatten(chunks))
	assert.Len(t, chunks[0], 100, "小消息仍按条数合并")
	assert.Empty(t, insertChunks(nil))
}
