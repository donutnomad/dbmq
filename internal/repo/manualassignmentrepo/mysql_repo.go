package manualassignmentrepo

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"
)

// ErrNotFound 记录未找到错误
var ErrNotFound = errors.New("record not found")

// ErrDuplicate 相同的规则已存在
var ErrDuplicate = errors.New("an identical manual assignment already exists")

type mysqlRepo struct {
	db interfaces.DB
}

// New 创建 MySQL 实现的手动分配仓储
func New(db interfaces.DB) manualassignment.Repo {
	return &mysqlRepo{db: db}
}

func (r *mysqlRepo) Create(ctx context.Context, assignment *manualassignment.Assignment) error {
	dbAssignment := &AssignmentPO{
		GroupID:           assignment.GroupID,
		ConsumerIDPattern: assignment.ConsumerIDPattern,
		Topic:             assignment.Topic,
		Partition:         assignment.Partition,
	}
	if err := r.db.WithContext(ctx).Create(dbAssignment).Error; err != nil {
		if interfaces.IsDuplicateKey(err) {
			return ErrDuplicate
		}
		return err
	}
	// 时间由数据库生成，需要重新读取
	if err := r.db.WithContext(ctx).First(dbAssignment, dbAssignment.ID).Error; err != nil {
		return err
	}
	assignment.ID = dbAssignment.ID
	assignment.CreatedAt = dbAssignment.CreatedAt
	assignment.UpdatedAt = dbAssignment.UpdatedAt
	return nil
}

func (r *mysqlRepo) GetByGroup(ctx context.Context, groupID string) ([]*manualassignment.Assignment, error) {
	var assignments []AssignmentPO
	err := r.db.WithContext(ctx).
		Model(&AssignmentPO{}).
		Where("`group_id` = ?", groupID).
		Order("id ASC").
		Find(&assignments).Error
	if err != nil {
		return nil, err
	}
	return ToDomainSlice(assignments), nil
}

func (r *mysqlRepo) GetAll(ctx context.Context) ([]*manualassignment.Assignment, error) {
	var assignments []AssignmentPO
	err := r.db.WithContext(ctx).
		Model(&AssignmentPO{}).
		Order("group_id ASC, id ASC").
		Find(&assignments).Error
	if err != nil {
		return nil, err
	}
	return ToDomainSlice(assignments), nil
}

func (r *mysqlRepo) Delete(ctx context.Context, id int64) error {
	result := r.db.WithContext(ctx).Delete(&AssignmentPO{}, id)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *mysqlRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return interfaces.DeleteUsing(r.db.WithContext(ctx), AssignmentPO{}.TableName(), "idx_unique_assignment", "`group_id` = ?", groupID)
}

func (r *mysqlRepo) GetMatching(ctx context.Context, groupID string, consumerIDs []string) (map[string][]types.PartitionInfo, error) {
	if len(consumerIDs) == 0 {
		return nil, nil
	}

	var assignments []AssignmentPO
	err := r.db.WithContext(ctx).
		Model(&AssignmentPO{}).
		Where("`group_id` = ?", groupID).
		Find(&assignments).Error
	if err != nil {
		return nil, err
	}

	if len(assignments) == 0 {
		return nil, nil
	}

	return matchAssignments(assignments, consumerIDs), nil
}

// matchAssignments 根据 ConsumerIDPattern 匹配 consumerIDs，返回每个消费者对应的分区列表
// 支持两种匹配模式:
//   - 精确匹配: pattern 不以 * 结尾，要求 consumerID == pattern
//   - 前缀匹配: pattern 以 * 结尾，去掉 * 后对 consumerID 做前缀匹配
//
// 同一分区被精确规则命中时忽略前缀规则。多个消费者命中同一分区时全部返回，由分配算法从中选择一个。
func matchAssignments(assignments []AssignmentPO, consumerIDs []string) map[string][]types.PartitionInfo {
	result := make(map[string][]types.PartitionInfo)

	exact := make(map[types.PartitionInfo]bool) // 各规则中 Topic 的大小写可能不同
	for _, a := range assignments {
		if slices.Contains(consumerIDs, a.ConsumerIDPattern) {
			exact[types.PartitionInfo{Topic: utils.FoldCase(a.Topic), Partition: a.Partition}] = true
		}
	}

	for _, assignment := range assignments {
		pattern := assignment.ConsumerIDPattern
		partition := types.PartitionInfo{
			Topic:     assignment.Topic,
			Partition: assignment.Partition,
		}

		if strings.HasSuffix(pattern, "*") {
			if exact[types.PartitionInfo{Topic: utils.FoldCase(partition.Topic), Partition: partition.Partition}] {
				continue
			}
			prefix := strings.TrimSuffix(pattern, "*")
			for _, consumerID := range consumerIDs {
				if strings.HasPrefix(consumerID, prefix) {
					result[consumerID] = append(result[consumerID], partition)
				}
			}
		} else {
			for _, consumerID := range consumerIDs {
				if consumerID == pattern {
					result[consumerID] = append(result[consumerID], partition)
				}
			}
		}
	}

	if len(result) == 0 {
		return nil
	}

	return result
}

// 编译时接口实现检查
var _ manualassignment.Repo = (*mysqlRepo)(nil)
