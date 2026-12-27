package consumergrouprepo

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"

	"gorm.io/datatypes"
	"gorm.io/gorm"
)

type mysqlRepo struct {
	db interfaces.DB
}

func New(db interfaces.DB) consumergroup.Repo {
	return &mysqlRepo{db: db}
}

func (r *mysqlRepo) GetGeneration(ctx context.Context, groupID string) (*consumergroup.Generation, error) {
	var gen struct {
		GenerationPO
		ServerID string `gorm:"column:server_id"`
	}
	err := r.db.WithContext(ctx).
		Model(&GenerationPO{}).
		Select("*, @@server_uuid AS `server_id`").
		Where("`group_id` = ?", groupID).
		First(&gen).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	result := ToDomain(&gen.GenerationPO)
	result.ServerID = gen.ServerID
	return result, nil
}

func (r *mysqlRepo) IncrementGenerationID(ctx context.Context, groupID string) (generationID uint, err error) {
	// 与删除消费组可能死锁
	err = interfaces.RetryDeadlock(r.db.WithContext(ctx), func() (err error) {
		generationID, err = r.incrementGenerationID(ctx, r.db, groupID)
		return err
	})
	return generationID, err
}

func (r *mysqlRepo) incrementGenerationID(ctx context.Context, db interfaces.DB, groupID string) (uint, error) {
	var generationID uint

	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 代际不小于当前时间（秒）。若从 1 开始计数，删除消费组或异步复制故障切换后代际会变小，
		// 而进度行可能仍是（或被恢复连接的旧消费者写成）原来较大的代际，此后的提交都会被当作旧代际忽略。
		sql := `INSERT INTO mq_consumer_group_generations
				(group_id, generation_id, protocol_type, updated_at)
				VALUES (?, UNIX_TIMESTAMP(), 'consumer', ?)
				ON DUPLICATE KEY UPDATE
				generation_id = GREATEST(generation_id + 1, UNIX_TIMESTAMP()),
				updated_at = VALUES(updated_at)`

		if err := tx.Exec(sql, groupID, time.Now()).Error; err != nil {
			return fmt.Errorf("failed to increment generation ID for group %s: %w", groupID, err)
		}

		selectSQL := "SELECT generation_id FROM mq_consumer_group_generations WHERE group_id = ?"
		if err := tx.Raw(selectSQL, groupID).Scan(&generationID).Error; err != nil {
			return fmt.Errorf("failed to retrieve generation ID for group %s: %w", groupID, err)
		}

		return nil
	})

	if err != nil {
		return 0, err
	}
	return generationID, nil
}

const assignmentChunkSize = 200 // 单条语句更新的成员数

func (r *mysqlRepo) IncrementAndUpdateAssignments(ctx context.Context, groupID string, assignments map[string][]types.PartitionInfo) (uint, error) {
	var heartbeats = heartbeatrepo.HeartbeatPO{}.TableName() + " FORCE INDEX (PRIMARY)"
	var newGenerationID uint
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if len(assignments) == 0 {
			// 没有成员的消费组可能刚被删除，不能重新写入它的代际。加锁后再判断：删除可能正在进行
			var exists []string
			if err := tx.Raw("SELECT group_id FROM "+GenerationPO{}.TableName()+" WHERE group_id = ? FOR UPDATE", groupID).Scan(&exists).Error; err != nil || len(exists) == 0 {
				return err
			}
		}

		// Step 1: 原子递增 generation_id 并读取新值
		var err error
		newGenerationID, err = r.incrementGenerationID(ctx, tx, groupID)
		if err != nil {
			return err
		}

		// Step 2: 在同一事务内更新所有消费者的分区分配。
		// 多个成员合并为一条语句：期间只要有成员正常下线就须放弃本次分配，逐个更新耗时长，
		// 滚动发布成员很多的消费组时会一再失败，分区长时间无人消费。
		// 须指定主键：消费组少而成员多时，优化器可能选择全表扫描，会锁住其他消费组的心跳
		activeIDs := lo.Keys(assignments)
		for ids := range slices.Chunk(activeIDs, assignmentChunkSize) {
			var cases strings.Builder
			args := []any{newGenerationID}
			for _, consumerID := range ids {
				partitions := lo.Map(assignments[consumerID], func(p types.PartitionInfo, _ int) heartbeatrepo.PartitionInfo {
					return heartbeatrepo.PartitionInfo{Topic: p.Topic, Partition: p.Partition}
				})
				cases.WriteString(" WHEN ? THEN ?")
				args = append(args, consumerID, datatypes.NewJSONSlice(partitions))
			}
			result := tx.Exec("UPDATE "+heartbeats+" SET `generation_id` = ?, `assigned_partitions` = CASE `consumer_id`"+cases.String()+" END"+
				" WHERE `group_id` = ? AND `consumer_id` IN ? AND `offline` = FALSE", append(args, groupID, ids)...)
			if result.Error != nil {
				return fmt.Errorf("failed to update assignments of group %s: %w", groupID, result.Error)
			}
			if result.RowsAffected != int64(len(ids)) {
				// 读取成员之后可能已正常下线，此时放弃本次分配，由下一轮重新计算
				return fmt.Errorf("%d of %d consumers of group %s are offline or not found", int64(len(ids))-result.RowsAffected, len(ids), groupID)
			}
		}

		// Step 3: 清空非活跃消费者的分区分配。已经清空的不再改写：滚动发布多次后，保留期内的旧成员可能有上千个
		clearSQL := "UPDATE " + heartbeats + " SET `generation_id` = ?, `assigned_partitions` = '[]' WHERE `group_id` = ? AND JSON_LENGTH(`assigned_partitions`) > 0"
		args := []any{newGenerationID, groupID}
		if len(activeIDs) > 0 {
			clearSQL += " AND `consumer_id` NOT IN ?"
			args = append(args, activeIDs)
		}
		if err := tx.Exec(clearSQL, args...).Error; err != nil {
			return fmt.Errorf("failed to clear assignments for inactive consumers: %w", err)
		}

		return nil
	})
	return newGenerationID, err
}

func (r *mysqlRepo) FindAllActiveGroups(ctx context.Context, timeout time.Duration) ([]string, error) {
	var groupIDs []string
	err := r.db.WithContext(ctx).
		Model(&heartbeatrepo.HeartbeatPO{}).
		Where("`last_heartbeat` > NOW(3) - INTERVAL ? MICROSECOND", timeout.Microseconds()).
		Distinct("`group_id`").
		Pluck("`group_id`", &groupIDs).Error
	return groupIDs, err
}

func (r *mysqlRepo) FindAllGroups(ctx context.Context) ([]string, error) {
	var groupIDs []string
	sql := `SELECT DISTINCT group_id FROM (SELECT group_id FROM mq_consumer_heartbeats UNION SELECT group_id FROM mq_consumer_group_generations) AS all_groups`
	err := r.db.WithContext(ctx).Raw(sql).Pluck("group_id", &groupIDs).Error
	return groupIDs, err
}

func (r *mysqlRepo) Delete(ctx context.Context, groupID string) error {
	deleteAll := func(tx *gorm.DB) error {
		// 与重新均衡一样，先锁代际再锁心跳，否则容易死锁
		if err := tx.Where("`group_id` = ?", groupID).Delete(&GenerationPO{}).Error; err != nil {
			return err
		}
		if err := heartbeatrepo.New(tx).DeleteByGroup(ctx, groupID); err != nil {
			return err
		}
		if err := consumerprogressrepo.New(tx).DeleteByGroup(ctx, groupID); err != nil {
			return err
		}
		return manualassignmentrepo.New(tx).DeleteByGroup(ctx, groupID)
	}
	// 与提交进度、清理心跳等仍可能死锁
	db := r.db.WithContext(ctx)
	return interfaces.RetryDeadlock(db, func() error { return db.Transaction(deleteAll) })
}

// 编译时接口实现检查
var _ consumergroup.Repo = (*mysqlRepo)(nil)
