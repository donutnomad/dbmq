package interfaces

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// Plain 返回不受使用方 gorm 配置影响的连接，用于所有进入本库的 DB。
//
// 只借用使用方的连接池（或事务）、日志、ctx 与超时，SQL 由本库自己的 gorm 实例生成，使用方的以下配置都不起作用：
//   - PrepareStmt：本库的批量语句形状多变，按 SQL 文本缓存会使客户端内存和服务端预处理语句持续增长
//   - CreateBatchSize：gorm 会把一条 INSERT 拆成多条，使批内自增 ID 不再等间隔（见 messagerepo.CreateBatch）
//   - DisableNestedTransaction：在使用方的事务中写入时，需要用保存点撤销失败的写入再重试
//   - NamingStrategy：未标注列名的字段会对应不上
//   - 插件与回调：读写分离插件把查询发到从库会使消费者越过尚未同步的消息，填充 ID 的回调会破坏批内 ID 的推算，
//     分表插件不支持本库的部分语句。代价是 gorm 的监控、追踪插件看不到本库的 SQL
//   - 残留的 Statement：在 gorm 钩子中得到的 tx 带有正在执行的语句，直接使用会再次执行它
//
// 用返回的连接开启的事务，在主机断电后约 15 秒释放锁与快照，其提交与回滚也受 ctx 限制，见 txPool
//
// db 为 nil 时返回 nil，包括没有赋值的 *gorm.DB 变量：它作为接口与 nil 比较并不相等
func Plain(db DB) DB {
	if lo.IsNil(db) {
		return nil
	}
	switch d := db.(type) {
	case *gorm.DB:
		return plainSession(d)
	case plainDB:
		return d
	}
	return plainDB{db}
}

type base = DB // 嵌入时避免字段名与方法 DB() 冲突

// plainDB 包装使用方自定义的 DB，保留其按 ctx 选择连接或事务的行为
type plainDB struct{ base }

func (d plainDB) WithContext(ctx context.Context) *gorm.DB {
	return plainSession(d.base.WithContext(ctx))
}

func plainSession(user *gorm.DB) *gorm.DB {
	db := own().Session(&gorm.Session{NewDB: true, Context: user.Statement.Context, Logger: user.Logger, DryRun: user.DryRun})
	db.Error = user.Error
	db.Config.DefaultContextTimeout = user.DefaultContextTimeout
	db.Config.DefaultTransactionTimeout = user.DefaultTransactionTimeout
	db.Config.ConnPool = plainPool(user.Config.ConnPool) // 在事务中时，仍为开启该事务的连接池
	db.Statement.ConnPool = plainPool(user.Statement.ConnPool)
	return db
}

func plainPool(pool gorm.ConnPool) gorm.ConnPool {
	switch p := pool.(type) {
	case *gorm.PreparedStmtDB:
		pool = p.ConnPool
	case *gorm.PreparedStmtTX:
		pool = p.Tx
	}
	if p, ok := pool.(*sql.DB); ok {
		return txPool{p}
	}
	return pool
}

// own 返回本库自己的 gorm 实例，不能直接使用：它没有连接。各处共用一个，使解析过的表结构得以复用。
//
// SkipDefaultTransaction：gorm 默认把单条写入包在事务中，执行后、提交前主机断电会遗留行锁直到 wait_timeout；
// 例如 Leader 清理心跳时断电，会使某个消费者的心跳无法写入，其消费组再也无法重新均衡
var own = sync.OnceValue(func() *gorm.DB {
	db, err := gorm.Open(
		mysql.New(mysql.Config{Conn: noPool{}, SkipInitializeWithVersion: true}), // 默认即为 MySQL 8.0 的特性
		&gorm.Config{SkipDefaultTransaction: true, DisableAutomaticPing: true},
	)
	if err != nil {
		panic(err) // 没有建立连接，不会失败
	}
	return db
})

type noPool struct{ gorm.ConnPool }

// InTransaction 判断 db 是否在使用方的事务中
func InTransaction(db *gorm.DB) bool {
	_, ok := db.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

// SQLTx 返回 db 所在的事务，db 须来自 Plain。不在事务中，或不是由 database/sql 开启的，返回 nil
func SQLTx(db *gorm.DB) *sql.Tx {
	tx, _ := db.Statement.ConnPool.(*sql.Tx)
	return tx
}

// UserTx 使用方开启的事务，用于得知它是否已结束。不可复制
type UserTx struct {
	*sql.Tx
	mu      sync.Mutex
	probe   chan struct{} // 进行中的检查，完成后关闭
	started time.Time
	ended   bool // 检查的结果，probe 关闭之后才能读取
}

// txProbeWait 检查通常只需数微秒，留出机器繁忙时的余量
const txProbeWait = 100 * time.Millisecond

// Open 事务是否尚未结束，不访问数据库。
//
// database/sql 没有直接的方法：事务已结束时，由它得到的 Stmt 报 ErrTxDone；否则报告语句不属于该连接池。
// Go 1.26 及更早的版本中，事务的 ctx 已到期而其中有语句仍在执行时，它会阻塞到语句结束。因此在单独的 goroutine 中检查，
// 没有很快得到结果的就是尚未结束。同时只有一个检查，以免每次 Poll 都留下一个 goroutine
func (t *UserTx) Open() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.probe == nil {
		if t.ended {
			return false
		}
		done := make(chan struct{})
		t.probe, t.started = done, time.Now()
		go func() {
			defer close(done)
			t.ended = errors.Is(t.StmtContext(context.Background(), new(sql.Stmt)).Close(), sql.ErrTxDone)
		}()
	}
	select {
	case <-t.probe:
	default:
		select {
		case <-t.probe:
		case <-time.After(time.Until(t.started.Add(txProbeWait))): // 之前的检查仍未完成的，不再等待
			return true
		}
	}
	t.probe = nil
	return !t.ended
}

// OutsideTx 返回事务之外的连接，db 须来自 Plain。使用方直接用 sql.Tx 创建 gorm 实例时没有
func OutsideTx(ctx context.Context, db *gorm.DB) (*gorm.DB, bool) {
	pool, ok := db.Config.ConnPool.(txPool)
	if ok {
		db = db.Session(&gorm.Session{NewDB: true, Context: ctx})
		db.Statement.ConnPool = pool
	}
	return db, ok
}

// txPool 开启的事务与 sql.Tx 有两点不同：
//
//  1. 临时缩短会话的 wait_timeout，以及返回大量数据时起作用的 net_write_timeout。事务进行中主机断电、断网或被挂起时，MySQL 收不到断开信号，
//     事务会保留到 wait_timeout（默认 8 小时）：其行锁使其他实例等待；其快照使整个数据库停止 purge；
//     即使只写入了消息，此时对消息表执行 DDL 也会一直等待，并使其后对该表的所有读写排队，全部停摆。
//  2. 提交与回滚也受 ctx 限制。sql.Tx 的 Commit 和 Rollback 不受 ctx 限制，连接静默时会一直等到 TCP 放弃（数分钟以上）：
//     期间 Send 不返回；Leader 的续约走其他连接，仍然有效，但它不再处理任何消费组，也没有实例接管。
//     因 ctx 到期而返回错误时，事务可能已经提交。
type txPool struct{ *sql.DB }

func (p txPool) GetDBConn() (*sql.DB, error) { return p.DB, nil }

const (
	// 事务内两条语句之间最多空闲 15 秒
	guardSession = "SET @dbmq_wait_timeout = @@SESSION.wait_timeout, SESSION wait_timeout = 15," +
		" @dbmq_net_write_timeout = @@SESSION.net_write_timeout, SESSION net_write_timeout = 15"
	// autocommit 由 0 变为 1 时会提交事务，提交失败则返回错误。与会话设置合并为一条语句，使往返次数与普通事务相同
	beginGuarded  = guardSession + ", autocommit = 0"
	commitGuarded = "SET SESSION wait_timeout = @dbmq_wait_timeout, SESSION net_write_timeout = @dbmq_net_write_timeout, autocommit = 1"
)

// BeginTx 实现 gorm.ConnPoolBeginner
func (p txPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	begin := []string{beginGuarded}
	explicit := opts != nil && *opts != (sql.TxOptions{})
	if explicit {
		// 不能用 autocommit 提交：SET TRANSACTION 只应作用于一个事务，但这样提交后它会延续到该连接的下一条语句
		begin = []string{guardSession}
		if opts.Isolation != sql.LevelDefault {
			begin = append(begin, "SET TRANSACTION ISOLATION LEVEL "+opts.Isolation.String())
		}
		start := "START TRANSACTION"
		if opts.ReadOnly {
			start += " READ ONLY"
		}
		begin = append(begin, start)
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	tx := &connTx{Conn: conn, ctx: ctx, explicit: explicit}
	for _, stmt := range begin {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			tx.release(true)
			return nil, err
		}
	}
	return tx, nil
}

type connTx struct {
	*sql.Conn // 固定在同一条连接上，断开后不会自动重连
	ctx       context.Context
	explicit  bool // 以 START TRANSACTION 开启，须以 COMMIT 提交
	done      atomic.Bool
}

func (t *connTx) Commit() error {
	if t.explicit {
		return t.end("COMMIT")
	}
	return t.end(commitGuarded)
}

func (t *connTx) Rollback() error { return t.end("ROLLBACK") }

// end 执行 stmt 结束事务，恢复会话设置并归还连接
func (t *connTx) end(stmt string) error {
	if !t.done.CompareAndSwap(false, true) {
		return sql.ErrTxDone
	}
	err := t.ctx.Err()
	if err == nil {
		_, err = t.Conn.ExecContext(t.ctx, stmt)
	}
	discard := err != nil
	if !discard && stmt != commitGuarded { // 事务已经结束，恢复失败只需丢弃连接，不影响结果
		ctx, cancel := context.WithTimeout(t.ctx, 5*time.Second)
		defer cancel()
		_, restoreErr := t.Conn.ExecContext(ctx, commitGuarded)
		discard = restoreErr != nil
	}
	t.release(discard)
	return err
}

// release 归还连接。事务未正常结束或无法恢复会话设置时断开连接：未提交的写入随之回滚，也不会影响之后的使用者
func (t *connTx) release(discard bool) {
	if discard {
		_ = t.Conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = t.Conn.Close()
}
