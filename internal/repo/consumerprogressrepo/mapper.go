package consumerprogressrepo

import (
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
)

// ToDomain 从数据库模型转换为领域实体
func ToDomain(p *ProgressPO) *consumerprogress.Progress {
	if p == nil {
		return nil
	}
	return &consumerprogress.Progress{
		GroupID:                    p.GroupID,
		Topic:                      p.Topic,
		Partition:                  p.Partition,
		LastConsumedSeq:            p.LastConsumedSeq,
		SubscriptionStartWatermark: p.SubscriptionStartWatermark,
		GenerationID:               p.GenerationID,
		Metadata:                   p.Metadata,
		UpdatedAt:                  p.UpdatedAt,
	}
}
