package migration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/logger"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const progressInterval = 5 * time.Second // 执行期间报告进度的间隔

// progress 定期输出迁移的进度与预计剩余时间。
// 重建大表可能需要数小时，被长事务、长查询或备份的锁挡住时则会一直等待，没有输出就无从区分
type progress struct {
	log    *slog.Logger
	conn   *gorm.DB // 执行迁移的连接
	connID int64
	step   atomic.Pointer[progressStep]
}

type progressStep struct {
	title string
	start time.Time
	rows  int64                                // 须处理的行数
	done  func(db *gorm.DB) (n int64, ok bool) // 已处理的行数，nil 表示无法得知

	from time.Time // 开始处理的时间，不含等待锁的时间。只由 report 读写
}

// startProgress 开始定期报告 conn 的进度，直到返回的函数被调用
func startProgress(ctx context.Context, db interfaces.DB, conn *gorm.DB) (p *progress, stop func()) {
	p = &progress{log: logger.GetLogger().With("component", "migration"), conn: conn}
	if err := conn.Raw("SELECT CONNECTION_ID()").Scan(&p.connID).Error; err != nil {
		return p, func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		start := time.Now()
		ticker := time.NewTicker(progressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				p.report(db.WithContext(ctx), start)
			case <-ctx.Done():
				return
			}
		}
	}()
	return p, func() {
		cancel()
		<-done
	}
}

func (p *progress) report(db *gorm.DB, start time.Time) {
	var state string // 查询自己账号的连接不需要额外的权限
	err := db.Raw("SELECT COALESCE(STATE, '') FROM information_schema.PROCESSLIST WHERE ID = ? AND COMMAND <> 'Sleep'", p.connID).Scan(&state).Error
	now, step := time.Now(), p.step.Load()
	elapsed := now.Sub(start).Round(time.Second).String()
	if err == nil && waitingForLock(state) {
		p.log.Warn("正在等待锁：有未结束的事务、查询或备份占用了表，结束它们之后才会继续", "已用时", elapsed, "数据库状态", state)
		if step != nil {
			step.from = now
		}
		return
	}
	if step != nil && step.done != nil {
		if done, ok := step.done(db); ok && done > 0 {
			done = min(done, step.rows) // 语句因死锁等重新执行时会重复计数
			left := time.Duration(float64(now.Sub(step.from)) / float64(done) * float64(step.rows-done))
			p.log.Info(step.title, "进度", fmt.Sprintf("%.1f%%", float64(done)*100/float64(step.rows)), "已处理行数", done, "总行数", step.rows,
				"本步骤已用时", now.Sub(step.start).Round(time.Second).String(), "本步骤预计还需", left.Round(time.Second).String())
			return
		}
	}
	if err == nil && state != "" { // 为空时处于两条语句之间
		p.log.Info("仍在执行", "已用时", elapsed, "数据库状态", state)
	}
}

// begin 开始一个步骤，attrs 附加在日志中
func (p *progress) begin(title string, rows int64, done func(db *gorm.DB) (int64, bool), attrs ...any) {
	now := time.Now()
	if last := p.step.Load(); last != nil {
		p.log.Info(last.title+"：完成", "用时", now.Sub(last.start).Round(time.Second).String())
	}
	if rows == 0 {
		done = nil
	}
	p.step.Store(&progressStep{title: title, start: now, from: now, rows: rows, done: done})
	p.log.Info(title, attrs...)
}

// beginCopy 开始一个重建整张表的步骤：数据库逐行写入新表，写入的行数即该连接的 Handler_write 的增量
func (p *progress) beginCopy(title string, rows int64, attrs ...any) {
	base, err := p.written(p.conn)
	if err != nil {
		p.begin(title, 0, nil, attrs...)
		p.log.Warn("无法显示本步骤的百分比，不影响执行：需要开启 performance_schema，且账号有它的 SELECT 权限", "error", err)
		return
	}
	p.begin(title, rows, func(db *gorm.DB) (int64, bool) {
		n, err := p.written(db)
		return n - base, err == nil
	}, attrs...)
}

func (p *progress) written(db *gorm.DB) (int64, error) {
	var n []int64
	err := db.Session(&gorm.Session{Logger: gormlogger.Discard}).
		Raw("SELECT s.VARIABLE_VALUE FROM performance_schema.status_by_thread s JOIN performance_schema.threads t ON t.THREAD_ID = s.THREAD_ID"+
			" WHERE t.PROCESSLIST_ID = ? AND s.VARIABLE_NAME = 'Handler_write'", p.connID).Scan(&n).Error
	if err != nil {
		return 0, err
	}
	if len(n) == 0 {
		return 0, errors.New("performance_schema 中没有该连接的统计")
	}
	return n[0], nil
}

// waitingForLock 判断 PROCESSLIST 中的状态是否为等待锁。以 Waiting for 开头的不都是，如等待半同步复制的应答
func waitingForLock(state string) bool {
	return strings.HasPrefix(state, "Waiting for") && (strings.HasSuffix(state, "lock") || strings.HasSuffix(state, "flush"))
}
