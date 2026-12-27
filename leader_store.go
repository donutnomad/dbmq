package dbmq

import (
	"context"

	leader "github.com/donutnomad/dbleader"
	"github.com/donutnomad/dbmq/internal/interfaces"
)

// leaderStore 数据库的写入被挂起时，避免选主的语句在数据库中越积越多，见 interfaces.WriteGate
type leaderStore struct {
	leader.LockStore
	db           interfaces.DB
	table        string
	lock, member interfaces.WriteGate
}

func newLeaderStore(db interfaces.DB, table string) *leaderStore {
	return &leaderStore{LockStore: leader.NewMysqlLockStore(db, table), db: db, table: table}
}

func (s *leaderStore) TryAcquire(ctx context.Context, lockName, nodeIP string, ttlSeconds int) (result leader.AcquireResult, err error) {
	err = s.lock.Do(ctx, s.db, s.table, "`lock_name` = ?", []any{lockName}, func() (err error) {
		result, err = s.LockStore.TryAcquire(ctx, lockName, nodeIP, ttlSeconds)
		return err
	})
	return result, err
}

func (s *leaderStore) Renew(ctx context.Context, lockName, nodeIP string, ttlSeconds int) (ok bool, err error) {
	err = s.lock.Do(ctx, s.db, s.table, "`lock_name` = ?", []any{lockName}, func() (err error) {
		ok, err = s.LockStore.Renew(ctx, lockName, nodeIP, ttlSeconds)
		return err
	})
	return ok, err
}

func (s *leaderStore) UpsertMember(ctx context.Context, m leader.MemberInfo) error {
	return s.member.Do(ctx, s.db, s.table+"_members", "`lock_name` = ? AND `instance_id` = ?", []any{m.LockName, m.InstanceID}, func() error {
		return s.LockStore.UpsertMember(ctx, m)
	})
}
