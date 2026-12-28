package interfaces

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

// WriteGate 用于定期重写同一行的语句，如心跳：数据库的写入被挂起时（全局读锁、binlog 磁盘写满、半同步等不到从库应答等），
// 避免它们在数据库中越积越多。
//
// 超时只是断开客户端的连接，语句仍在数据库中等待，SetMaxOpenConns 限制不住。若每次都直接重试，几十个空闲的消费者不到一分钟
// 就会占满 max_connections，其他应用也无法连接；半同步的从库因此连不回主库，写入一直不能恢复。
// 因此上一次失败之后，先反复用不等待的查询确认该行没有被锁住：上一条语句尚未执行完时会一直锁着它
type WriteGate struct{ failed atomic.Bool }

// errWriteBlocked 之前的写入尚未执行完
var errWriteBlocked = errors.New("a previous write to the row has not finished, database writes may be blocked")

const writeGateRetry = 500 * time.Millisecond // 再次确认的间隔，即写入恢复后的最大附加延迟

// Do 执行 write，它写入 table 中符合 where 的一行。db 不能在事务中
func (g *WriteGate) Do(ctx context.Context, db DB, table, where string, args []any, write func() error) error {
	for blocked := false; g.failed.Load(); blocked = true {
		// lock_wait_timeout 针对全局读锁与 DDL，NOWAIT 对它们不起作用
		locked, err := rowLocked(ctx, db, "SELECT /*+ SET_VAR(lock_wait_timeout=1) */ 1 FROM "+table+" WHERE "+where+" FOR UPDATE NOWAIT", args)
		if err != nil {
			// 查询自身失败（如数据库过载，每条语句都要排队数秒），不能说明写入被挂起。下一次须直接写入：语句发出后，
			// 超时了也多半会执行，而一直只查询，心跳就再也不会更新。已得知行被锁住的除外，否则又会越积越多。
			// ctx 不足 1 秒时，等待全局读锁也是如此，因此 write 须自带 LockWaitHint
			if !blocked {
				g.failed.Store(false)
			}
			return err
		}
		if !locked {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ctx.Err(), errWriteBlocked)
		case <-time.After(writeGateRetry):
		}
	}
	err := write()
	g.failed.Store(err != nil)
	return err
}

// rowLocked 执行 query，返回要锁住的行是否已被锁住。ctx 将到期而仍被锁住时，断开所用的连接：写入挂起往往是主库出了故障，
// 而切换主库时已有的连接不一定会断开（如修改 DNS），查询又都能立即返回，不断开就会一直留在旧主库上
func rowLocked(ctx context.Context, db DB, query string, args []any) (bool, error) {
	pool, err := db.DB()
	if err != nil {
		return false, err
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()
	var found int
	err = conn.QueryRowContext(ctx, query, args...).Scan(&found)
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && (mysqlErr.Number == 3572 || mysqlErr.Number == 1205) {
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= writeGateRetry {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		return true, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return false, err
}

// LockWaitHint 返回优化器提示，使语句等待全局读锁与 DDL 的时间不超过 ctx 的期限。否则期限已到、连接已断开，它仍在数据库中等待，
// 默认长达一年，见 WriteGate。others 为该语句的其他提示
func LockWaitHint(ctx context.Context, others ...string) string {
	if deadline, ok := ctx.Deadline(); ok {
		others = append(others, fmt.Sprintf("SET_VAR(lock_wait_timeout=%d)", int64(max(1, math.Ceil(time.Until(deadline).Seconds())))))
	}
	if len(others) == 0 {
		return ""
	}
	return " /*+ " + strings.Join(others, " ") + " */ "
}
