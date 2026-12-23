package topic

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

// Topic 领域实体
type Topic struct {
	Name           string         // Topic名称
	PartitionCount uint           // 分区数量
	Configs        map[string]any // Topic配置
	CreatedAt      time.Time      // 创建时间
}

// number 返回数值配置项，未配置时为 0。配置可能是直接用 SQL 修改的，因此也接受数字字符串
func (t *Topic) number(key string) (float64, error) {
	switch v := t.Configs[key].(type) {
	case nil:
		return 0, nil
	case float64:
		return v, nil
	case string:
		if n, err := strconv.ParseFloat(v, 64); err == nil && !math.IsNaN(n) {
			return n, nil
		}
	}
	return 0, fmt.Errorf("invalid %s: %#v", key, t.Configs[key])
}

// Retention 返回消息保留时长：retention_ms 优先于 retention_hours，负数表示永久保留（与 Kafka 的 -1 一致），均未配置或为 0 时使用 fallback
func (t *Topic) Retention(fallback time.Duration) (time.Duration, error) {
	if ms, err := t.number("retention_ms"); err != nil || ms != 0 {
		return duration(ms, time.Millisecond), err
	}
	if hours, err := t.number("retention_hours"); err != nil || hours != 0 {
		return duration(hours, time.Hour), err
	}
	return fallback, nil
}

// duration 返回 n 个 unit 的时长，负数或超出范围（约 292 年）时取最大值。溢出会变成负数，使消息被立即清理
func duration(n float64, unit time.Duration) time.Duration {
	if n < 0 || n >= float64(math.MaxInt64)/float64(unit) {
		return math.MaxInt64
	}
	return time.Duration(n * float64(unit)) // 先乘后取整：配置可能是小数，如 0.5 小时
}
