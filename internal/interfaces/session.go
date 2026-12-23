package interfaces

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
)

// Plain 返回不受使用方 gorm 配置影响的连接，用于所有进入本库的 DB：
//   - PrepareStmt：本库的批量语句形状多变，按 SQL 文本缓存会使客户端内存和服务端预处理语句持续增长，故绕过该缓存
//   - CreateBatchSize：gorm 会把一条 INSERT 拆成多条，使批内自增 ID 不再等间隔（见 messagerepo.CreateBatch）
//   - DisableNestedTransaction：在使用方的事务中写入时，需要用保存点撤销失败的写入再重试
//   - SkipDefaultTransaction：gorm 默认把单条写入包在事务中，执行后、提交前主机断电会遗留行锁直到 wait_timeout；
//     例如 Leader 清理心跳时断电，会使某个消费者的心跳无法写入，其消费组再也无法重新均衡
//
// 用返回的连接开启事务时，提交与回滚也受 ctx 限制，见 txPool
func Plain(db DB) DB {
	switch d := db.(type) {
	case nil:
		return nil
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

func plainSession(db *gorm.DB) *gorm.DB {
	db = db.WithContext(db.Statement.Context) // 复制 Config 与 Statement，不影响使用方的实例
	db.Config.CreateBatchSize = 0
	db.Config.DisableNestedTransaction = false
	db.Config.SkipDefaultTransaction = true
	switch pool := db.Statement.ConnPool.(type) {
	case *gorm.PreparedStmtDB:
		setPool(db, pool.ConnPool)
	case *gorm.PreparedStmtTX:
		setPool(db, pool.Tx)
	}
	if pool, ok := db.Statement.ConnPool.(*sql.DB); ok {
		setPool(db, txPool{DB: pool})
	}
	return db
}

func setPool(db *gorm.DB, pool gorm.ConnPool) {
	db.Config.PrepareStmt = false
	db.Config.ConnPool = pool
	db.Statement.ConnPool = pool
}

// orphanTxTimeout 事务内两条语句之间允许的最长空闲时间（秒）
const orphanTxTimeout = "15"

// Guarded 返回的连接开启事务时，会临时缩短会话的 wait_timeout。
//
// 事务进行中主机断电、断网或被挂起时，MySQL 收不到断开信号，行锁会保留到 wait_timeout（默认 8 小时）。
// 会被其他实例等待的多语句事务必须使用它。每个事务多两次网络往返；单条语句自动提交则没有这个问题。
func Guarded(db DB) DB {
	return guardedDB{Plain(db)}
}

type guardedDB struct{ base }

func (d guardedDB) WithContext(ctx context.Context) *gorm.DB {
	db := plainSession(d.base.WithContext(ctx))
	if pool, ok := db.Statement.ConnPool.(txPool); ok {
		pool.guarded = true
		setPool(db, pool)
	}
	return db
}

// txPool 开启的事务，其提交与回滚也受 ctx 限制。
//
// sql.Tx 的 Commit 和 Rollback 不受 ctx 限制：数据库主机断电、网络中断或防火墙丢弃会话时，会一直等到 TCP 放弃（数分钟以上）。
// 期间 Send 不返回；Leader 的续约走其他连接，仍然有效，但它不再处理任何消费组，也没有实例接管。
// 因 ctx 到期而返回错误时，事务可能已经提交
type txPool struct {
	*sql.DB
	guarded bool // 见 Guarded
}

func (p txPool) GetDBConn() (*sql.DB, error) { return p.DB, nil }

// BeginTx 实现 gorm.ConnPoolBeginner
func (p txPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	var stmts []string
	if p.guarded {
		stmts = append(stmts, "SET @dbmq_wait_timeout = @@SESSION.wait_timeout, SESSION wait_timeout = "+orphanTxTimeout)
	}
	begin := "START TRANSACTION"
	if opts != nil {
		if opts.Isolation != sql.LevelDefault {
			stmts = append(stmts, "SET TRANSACTION ISOLATION LEVEL "+opts.Isolation.String())
		}
		if opts.ReadOnly {
			begin += " READ ONLY"
		}
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	tx := &connTx{Conn: conn, ctx: ctx, guarded: p.guarded}
	for _, stmt := range append(stmts, begin) {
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
	guarded   bool
	done      atomic.Bool
}

func (t *connTx) Commit() error   { return t.end("COMMIT") }
func (t *connTx) Rollback() error { return t.end("ROLLBACK") }

func (t *connTx) end(stmt string) error {
	if !t.done.CompareAndSwap(false, true) {
		return sql.ErrTxDone
	}
	err := t.ctx.Err()
	if err == nil {
		_, err = t.Conn.ExecContext(t.ctx, stmt)
	}
	t.release(err != nil)
	return err
}

// release 归还连接。事务未正常结束或无法恢复会话设置时断开连接：未提交的写入随之回滚，也不会影响之后的使用者
func (t *connTx) release(discard bool) {
	if t.guarded && !discard {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := t.Conn.ExecContext(ctx, "SET SESSION wait_timeout = @dbmq_wait_timeout")
		discard = err != nil
	}
	if discard {
		_ = t.Conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = t.Conn.Close()
}
