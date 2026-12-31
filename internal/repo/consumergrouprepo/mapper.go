package consumergrouprepo

import (
	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
)

// ToDomain 从数据库模型转换为领域实体
func ToDomain(gen *GenerationPO) *consumergroup.Generation {
	if gen == nil {
		return nil
	}
	return &consumergroup.Generation{
		GroupID:      gen.GroupID,
		GenerationID: gen.GenerationID,
		LeaderID:     gen.LeaderID,
		UpdatedAt:    gen.UpdatedAt,
	}
}
