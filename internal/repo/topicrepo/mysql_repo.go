package topicrepo

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/interfaces"

	"github.com/samber/lo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type mysqlRepo struct {
	db interfaces.DB
}

// New 创建 MySQL 实现的 Topic 仓储
func New(db interfaces.DB) topic.Repo {
	return &mysqlRepo{db: db}
}

func (r *mysqlRepo) Get(ctx context.Context, topicName string) (*topic.Topic, error) {
	var t TopicPO
	err := r.db.WithContext(ctx).
		Where("topic_name = ?", topicName).
		First(&t).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return ToDomain(&t), nil
}

func (r *mysqlRepo) GetAll(ctx context.Context) ([]*topic.Topic, error) {
	var topics []TopicPO
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return tx.Find(&topics).Error },
		&sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return ToDomainSlice(topics), nil
}

func (r *mysqlRepo) FindByNames(ctx context.Context, topicNames []string) ([]*topic.Topic, error) {
	if len(topicNames) == 0 {
		return nil, nil
	}
	db := r.db.WithContext(ctx)
	topics, err := findByNames(db, topicNames)
	if err == nil && interfaces.InTransaction(db) {
		topics, err = findCurrent(ctx, db, topicNames, topics)
	}
	if err != nil {
		return nil, err
	}
	return ToDomainSlice(topics), nil
}

func findByNames(db *gorm.DB, names []string) ([]TopicPO, error) {
	var topics []TopicPO
	err := db.Where("`topic_name` IN (?)", names).Find(&topics).Error
	return topics, err
}

// findCurrent 在使用方的事务中读取最新的 Topic：事务的快照可能较旧，读不到此后创建或重建的 Topic，须用 FOR SHARE 读取。
// Topic 不存在时，FOR SHARE 会锁住间隙，在事务结束前其他连接都无法创建 Topic，因此先在事务外确认存在
func findCurrent(ctx context.Context, db *gorm.DB, names []string, visible []TopicPO) ([]TopicPO, error) {
	if len(visible) < len(names) {
		if pool, ok := interfaces.OutsideTx(ctx, db); ok {
			ctx, cancel := context.WithTimeout(ctx, outsideTxTimeout(pool))
			defer cancel()
			if committed, err := findByNames(pool.WithContext(ctx), names); err == nil {
				names = lo.Map(append(committed, visible...), func(t TopicPO, _ int) string { return t.TopicName })
			}
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	return findByNames(db.Clauses(clause.Locking{Strength: "SHARE"}), names)
}

// outsideTxTimeout 返回在事务外查询的时间上限。连接池可能已被使用方的事务占满，而它们又在等待本次发送，此时不能久等
func outsideTxTimeout(pool *gorm.DB) time.Duration {
	if db, err := pool.DB(); err == nil {
		if s := db.Stats(); s.MaxOpenConnections > 0 && s.InUse >= s.MaxOpenConnections {
			return 200 * time.Millisecond
		}
	}
	return time.Second // 往返时间长时，新建连接也需要数百毫秒
}

// 编译时接口实现检查
var _ topic.Repo = (*mysqlRepo)(nil)
