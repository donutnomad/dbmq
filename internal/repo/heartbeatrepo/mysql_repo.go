package heartbeatrepo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/samber/lo"

	"gorm.io/datatypes"
	"gorm.io/gorm"
)

type mysqlRepo struct {
	db    interfaces.DB
	beats interfaces.WriteGate
}

// New 创建 MySQL 实现的心跳仓储
func New(db interfaces.DB) heartbeat.Repo {
	return &mysqlRepo{db: db}
}

// 心跳的写入与判断都使用数据库时间：各服务的主机时钟、DSN 的 loc 不一致时，仍能正确判断消费者是否在线

// online 筛选最近 timeout 内有心跳的消费者
func online(db *gorm.DB, timeout time.Duration) *gorm.DB {
	return db.Where("`last_heartbeat` > NOW(3) - INTERVAL ? MICROSECOND", timeout.Microseconds())
}

// ClockOffset 返回须加到读出的心跳时间上的偏差，使其可以与 time.Now() 比较
func ClockOffset(ctx context.Context, db interfaces.DB) (time.Duration, error) {
	var now time.Time
	err := db.WithContext(ctx).Raw("SELECT NOW(3)").Scan(&now).Error
	return time.Since(now), err
}

func (r *mysqlRepo) Get(ctx context.Context, groupID, consumerID string) (*heartbeat.Heartbeat, error) {
	var hb struct {
		HeartbeatPO
		ServerID string `gorm:"column:server_id"`
	}
	err := r.db.WithContext(ctx).
		Model(&HeartbeatPO{}).
		Select("*, @@server_uuid AS `server_id`").
		Where("`group_id` = ?", groupID).
		Where("`consumer_id` = ?", consumerID).
		First(&hb).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	result := ToDomain(&hb.HeartbeatPO)
	result.ServerID = hb.ServerID
	return result, nil
}

func (r *mysqlRepo) Register(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	return r.upsert(ctx, groupID, consumerID, subscribedTopics, "IF(JSON_LENGTH(assigned_partitions) = 0, 0, generation_id)")
}

func (r *mysqlRepo) Upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string) error {
	return r.upsert(ctx, groupID, consumerID, subscribedTopics, "generation_id")
}

func (r *mysqlRepo) upsert(ctx context.Context, groupID, consumerID string, subscribedTopics []string, generation string) error {
	sql := " INTO " + HeartbeatPO{}.TableName() + ` (group_id, consumer_id, generation_id, subscribed_topics, assigned_partitions, offline, last_heartbeat, offline_at)
	VALUES (?, ?, 0, ?, ?, FALSE, NOW(3), NULL)
	ON DUPLICATE KEY UPDATE
		subscribed_topics = VALUES(subscribed_topics),
		last_heartbeat = VALUES(last_heartbeat),
		offline = FALSE,
		offline_at = NULL,
		generation_id = ` + generation + "\n"
	err := r.beats.Do(ctx, r.db, HeartbeatPO{}.TableName(), "`group_id` = ? AND `consumer_id` = ?", []any{groupID, consumerID}, func() error {
		return r.db.WithContext(ctx).Exec("INSERT"+interfaces.LockWaitHint(ctx)+sql,
			groupID,
			consumerID,
			datatypes.NewJSONSlice(subscribedTopics),
			datatypes.NewJSONSlice([]PartitionInfo{}),
		).Error
	})

	if err != nil {
		// 添加错误日志
		return fmt.Errorf("upsert heartbeat failed for group=%s consumer=%s: %w", groupID, consumerID, err)
	}

	return nil
}

func (r *mysqlRepo) MarkOffline(ctx context.Context, groupID, consumerID string) error {
	return r.db.WithContext(ctx).
		Model(&HeartbeatPO{}).
		Where("`group_id` = ?", groupID).
		Where("`consumer_id` = ?", consumerID).
		Updates(map[string]any{
			"offline":    true,
			"offline_at": gorm.Expr("NOW(3)"),
		}).Error
}

func (r *mysqlRepo) Delete(ctx context.Context, groupID, consumerID string) error {
	return r.db.WithContext(ctx).
		Where("`group_id` = ?", groupID).
		Where("`consumer_id` = ?", consumerID).
		Delete(&HeartbeatPO{}).Error
}

func (r *mysqlRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return interfaces.DeleteUsing(r.db.WithContext(ctx), HeartbeatPO{}.TableName(), "PRIMARY", "`group_id` = ?", groupID)
}

func (r *mysqlRepo) DeleteExpired(ctx context.Context, serverID string, age time.Duration, limit int) (int64, error) {
	query := r.db.WithContext(ctx).Where("`last_heartbeat` < NOW(3) - INTERVAL ? MICROSECOND", age.Microseconds())
	if serverID != "" {
		query = query.Where("@@server_uuid = ?", serverID)
	}
	result := query.
		Limit(limit).
		Delete(&HeartbeatPO{})
	return result.RowsAffected, result.Error
}

func (r *mysqlRepo) ServerID(ctx context.Context) (id string, err error) {
	err = r.db.WithContext(ctx).Raw("SELECT @@server_uuid").Scan(&id).Error
	return id, err
}

func (r *mysqlRepo) FindActive(ctx context.Context, groupID string, timeout time.Duration) ([]*heartbeat.Heartbeat, error) {
	var activeConsumers []HeartbeatPO
	err := online(r.db.WithContext(ctx), timeout).
		Model(&HeartbeatPO{}).
		Where("`group_id` = ?", groupID).
		Where("`offline` = FALSE").
		Find(&activeConsumers).Error
	if err != nil {
		return nil, err
	}
	return ToDomainSlice(activeConsumers), nil
}

func (r *mysqlRepo) FindAll(ctx context.Context, groupID string, timeout time.Duration) ([]*heartbeat.Heartbeat, error) {
	var allConsumers []HeartbeatPO
	err := r.db.WithContext(ctx).
		Model(&HeartbeatPO{}).
		Where("`group_id` = ?", groupID).
		Order("`last_heartbeat` DESC").
		Find(&allConsumers).Error
	if err != nil {
		return nil, err
	}

	offset, err := ClockOffset(ctx, r.db)
	if err != nil {
		return nil, err
	}
	cutoffTime := time.Now().Add(-timeout)
	for i := range allConsumers {
		consumer := &allConsumers[i]
		consumer.LastHeartbeat = consumer.LastHeartbeat.Add(offset)
		if !consumer.Offline && consumer.LastHeartbeat.Before(cutoffTime) {
			consumer.Offline = true
			consumer.OfflineAt = lo.ToPtr(time.Now())
		}
	}

	return ToDomainSlice(allConsumers), nil
}

// 编译时接口实现检查
var _ heartbeat.Repo = (*mysqlRepo)(nil)
