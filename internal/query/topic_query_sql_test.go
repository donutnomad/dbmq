package query

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBatchStatsSQLQuotesPartition(t *testing.T) {
	require.True(t, strings.Contains(batchStatsSelectSQL, "`partition`"))
	require.False(t, strings.Contains(batchStatsSelectSQL, " partition,"))
}
