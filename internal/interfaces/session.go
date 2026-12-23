package interfaces

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync"
	"time"

	"gorm.io/gorm"
)

// Plain 返回不受使用方 gorm 配置影响的连接，用于所有进入本库的 DB：
//   - PrepareStmt：本库的批量语句形状多变，按 SQL 文本缓存会使客户端内存和服务端预处理语句持续增长，故绕过该缓存
//   - CreateBatchSize：gorm 会把一条 INSERT 拆成多条，使批内自增 ID 不再等间隔（见 messagerepo.CreateBatch）
//   - DisableNestedTransaction：在使用方的事务中写入时，需要用保存点撤销失败的写入再重试
//   - SkipDefaultTransaction：gorm 默认把单条写入包在事务中，执行后、提交前主机断电会遗留行锁直到 wait_timeout；
//     例如 Leader 清理心跳时断电，会使某个消费者的心跳无法写入，其消费组再也无法重新均衡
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
	if pool, ok := db.Statement.ConnPool.(*sql.DB); ok {
		setPool(db, guardedPool{pool})
	}
	return db
}

type guardedPool struct{ *sql.DB }

func (p guardedPool) GetDBConn() (*sql.DB, error) { return p.DB, nil }

// BeginTx 实现 gorm.ConnPoolBeginner
func (p guardedPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return nil, err
	}
	tx := &guardedTx{conn: conn}
	if _, err = conn.ExecContext(ctx, "SET @dbmq_wait_timeout = @@SESSION.wait_timeout, SESSION wait_timeout = "+orphanTxTimeout); err == nil {
		tx.Tx, err = conn.BeginTx(ctx, opts)
	}
	if err != nil {
		tx.release()
		return nil, err
	}
	return tx, nil
}

type guardedTx struct {
	*sql.Tx
	conn *sql.Conn
	once sync.Once
}

func (t *guardedTx) Commit() error {
	defer t.release()
	return t.Tx.Commit()
}

func (t *guardedTx) Rollback() error {
	defer t.release()
	return t.Tx.Rollback()
}

// release 恢复会话设置并归还连接；无法恢复时丢弃连接，避免影响使用方
func (t *guardedTx) release() {
	t.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := t.conn.ExecContext(ctx, "SET SESSION wait_timeout = @dbmq_wait_timeout"); err != nil {
			_ = t.conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = t.conn.Close()
	})
}
