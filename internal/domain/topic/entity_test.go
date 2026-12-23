package topic

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetention(t *testing.T) {
	const fallback = 7 * 24 * time.Hour
	for name, tt := range map[string]struct {
		configs map[string]any
		want    time.Duration
	}{
		"未配置":      {nil, fallback},
		"毫秒":       {map[string]any{"retention_ms": 1500.0}, 1500 * time.Millisecond},
		"小时":       {map[string]any{"retention_hours": 720.0}, 720 * time.Hour},
		"小数":       {map[string]any{"retention_hours": 0.5}, 30 * time.Minute},
		"毫秒优先":     {map[string]any{"retention_ms": 1000.0, "retention_hours": 1.0}, time.Second},
		"零视为未配置":   {map[string]any{"retention_ms": 0.0, "retention_hours": 0.0}, fallback},
		"负数为永久保留":  {map[string]any{"retention_ms": -1.0}, math.MaxInt64},
		"溢出时为永久保留": {map[string]any{"retention_hours": 1e9}, math.MaxInt64},
		"数字字符串":    {map[string]any{"retention_ms": "1500"}, 1500 * time.Millisecond},
		"负数字符串":    {map[string]any{"retention_ms": "-1"}, math.MaxInt64},
		"null":     {map[string]any{"retention_ms": nil}, fallback},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := (&Topic{Configs: tt.configs}).Retention(fallback)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
	for _, invalid := range []any{"7d", "", "NaN", true, []any{1.0}} {
		_, err := (&Topic{Configs: map[string]any{"retention_ms": invalid, "retention_hours": 1.0}}).Retention(fallback)
		require.Error(t, err, "%#v", invalid)
	}
}
