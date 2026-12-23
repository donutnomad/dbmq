package messagerepo

import (
	"sync"
	"testing"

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
