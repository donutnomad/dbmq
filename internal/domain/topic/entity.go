package topic

import (
	"math"
	"time"
)

// Topic 领域实体
type Topic struct {
	Name           string         // Topic名称
	PartitionCount uint           // 分区数量
	Configs        map[string]any // Topic配置
	CreatedAt      time.Time      // 创建时间
}

// GetConfig 获取指定配置项的值
func (t *Topic) GetConfig(key string) (float64, bool) {
	if t.Configs == nil {
		return 0, false
	}
	val, ok := t.Configs[key]
	if !ok {
		return 0, false
	}
	if num, ok := val.(float64); ok {
		return num, true
	}
	return 0, false
}

// Retention 返回消息保留时长：retention_ms 优先于 retention_hours，负数表示永久保留（与 Kafka 的 -1 一致），均未配置或为 0 时使用 fallback
func (t *Topic) Retention(fallback time.Duration) time.Duration {
	if ms, _ := t.GetConfig("retention_ms"); ms != 0 {
		return duration(ms, time.Millisecond)
	}
	if hours, _ := t.GetConfig("retention_hours"); hours != 0 {
		return duration(hours, time.Hour)
	}
	return fallback
}

// duration 返回 n 个 unit 的时长，负数或超出范围（约 292 年）时取最大值。溢出会变成负数，使消息被立即清理
func duration(n float64, unit time.Duration) time.Duration {
	if n < 0 || n >= float64(math.MaxInt64)/float64(unit) {
		return math.MaxInt64
	}
	return time.Duration(n * float64(unit)) // 先乘后取整：配置可能是小数，如 0.5 小时
}
