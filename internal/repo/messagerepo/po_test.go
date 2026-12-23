package messagerepo

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/schema"
)

// 每个二级索引都有写入成本，增删索引时需同步更新 create_tables.sql 与 migration.messageIndexes
func TestIndexes(t *testing.T) {
	require.Equal(t, map[string][]string{
		"idx_topic_partition_created": {"topic", "partition", "created_at"},
		"idx_topic_created":           {"topic", "created_at"},
	}, indexesOf(t, &MessagePO{}))
	require.Equal(t, map[string][]string{
		"idx_consume":  {"topic", "partition", "last_seq", "last_id", "first_id", "size_bytes"},
		"idx_last_seq": {"last_seq"},
	}, indexesOf(t, &BatchPO{}))
}

func indexesOf(t *testing.T, model any) map[string][]string {
	t.Helper()
	s, err := schema.Parse(model, &sync.Map{}, schema.NamingStrategy{})
	require.NoError(t, err)
	got := map[string][]string{}
	for _, idx := range s.ParseIndexes() {
		for _, f := range idx.Fields {
			got[idx.Name] = append(got[idx.Name], f.DBName)
		}
	}
	return got
}

// 单条 INSERT 不得超过服务端的 max_allowed_packet，它可能只有几 MB。
func TestInsertChunks(t *testing.T) {
	pos := make([]*MessagePO, 350)
	for i := range pos {
		pos[i] = &MessagePO{ID: int64(i)}
	}
	for i := 100; i < 110; i++ {
		pos[i].Body = make([]byte, 300<<10)
	}
	pos[200].Body = make([]byte, 5<<20)
	var sizes []int
	var all []*MessagePO
	for chunk := range insertChunks(pos) {
		n := 0
		for _, po := range chunk {
			n += len(po.Body)
		}
		assert.True(t, n <= insertChunkBytes || len(chunk) == 1, "%d 条共 %d 字节", len(chunk), n)
		assert.LessOrEqual(t, len(chunk), insertChunkSize)
		sizes = append(sizes, len(chunk))
		all = append(all, chunk...)
	}
	assert.Equal(t, pos, all)
	assert.Equal(t, 100, sizes[0], "小消息仍按条数合并")
	for range insertChunks(pos) {
		break // 提前结束
	}
	for range insertChunks(nil) {
		t.Fatal("没有消息")
	}
}
