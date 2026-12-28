// dbmq-migrate 执行“按消息 ID 消费 → 按 seq 消费”的停机迁移与回滚。
//
//	export DBMQ_MYSQL_DSN='user:pass@tcp(host:3306)/dbname'
//	go build -o dbmq-migrate ./cmd/dbmq-migrate
//	./dbmq-migrate up      # 迁移
//	./dbmq-migrate down    # 回滚
//
// 执行前必须停止所有生产者、消费者和协调器，并备份数据库。
//
//   - 也可以用 go run 执行，但向 go 进程发送 SIGTERM 只会结束它自己，迁移仍会继续
//   - 每 5 秒输出一次进度与预计剩余时间，同时追加到当前目录的 dbmq-migrate.log（可用 -log 修改），可在其他终端用 tail -f 查看
//   - 重建消息表的百分比取自 performance_schema，账号没有它的 SELECT 权限时只显示已用时间，不影响迁移
//   - 大表耗时较长，应在 tmux 中或用 nohup 执行：终端断开时会中断，重新执行即可。已完成到哪一步由表结构判断，不依赖进度文件
//   - v0.2.8 及更早版本的协调器没有使用锁表，漏停时无法发现，须人工确认
//   - 服务账号按表授权的，迁移之后才能为它授予新表的权限：表不存在时 GRANT 会报错
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/donutnomad/dbmq"
	dbmqlogger "github.com/donutnomad/dbmq/logger"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const envDSN = "DBMQ_MYSQL_DSN"

func main() {
	force := flag.Bool("force", false, "跳过在线消费者与协调器检查")
	logPath := flag.String("log", "dbmq-migrate.log", "进度文件，内容与终端相同，追加写入")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "用法: %s=<dsn> dbmq-migrate [-force] [-log 文件] up|down\n  up\t迁移到新版的表结构\n  down\t回滚到旧版的表结构\n", envDSN)
		flag.PrintDefaults()
	}
	flag.Parse()
	signal.Ignore(syscall.SIGPIPE) // 否则 nohup dbmq-migrate up | tee log 的终端断开后，下一次输出就会使它退出

	if flag.NArg() != 1 { // 选项写在操作之后时不会被解析，忽略的话 up --help 会直接开始迁移
		flag.Usage()
		fmt.Fprintln(os.Stderr, "失败: 须指定一个操作，选项写在操作之前")
		os.Exit(2)
	}
	action := flag.Arg(0)
	if action != "up" && action != "down" {
		flag.Usage()
		fmt.Fprintf(os.Stderr, "失败: 未知操作 %q\n", action)
		os.Exit(2)
	}
	file, err := os.OpenFile(*logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "失败: 无法写入进度文件，可用 -log 指定其他位置:", err)
		os.Exit(1)
	}
	log := slog.New(slog.NewTextHandler(tee{os.Stdout, file}, nil))
	dbmqlogger.SetLogger(log)
	path, _ := filepath.Abs(*logPath)
	log.Info("开始 "+action, "进度文件", path)
	if err := run(action, *force, log); err != nil {
		log.Error("失败: " + err.Error())
		os.Exit(1)
	}
}

// tee 同时写入终端与进度文件。终端断开或磁盘写满时忽略错误，不影响迁移，也不影响另一个
type tee []io.Writer

func (t tee) Write(p []byte) (int, error) {
	for _, w := range t {
		_, _ = w.Write(p)
	}
	return len(p), nil
}

func run(action string, force bool, log *slog.Logger) error {
	cfg, err := mysqldriver.ParseDSN(os.Getenv(envDSN))
	if err != nil {
		return fmt.Errorf("解析 %s: %w", envDSN, err)
	}
	if cfg.DBName == "" {
		return fmt.Errorf("%s 必须包含数据库名", envDSN)
	}
	cfg.ParseTime = true
	cfg.Loc = time.Local
	cfg.ReadTimeout, cfg.WriteTimeout = 0, 0 // 重建大表的语句可能执行很久
	db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Error)})
	if err != nil {
		return err
	}

	signals := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if !signal.Ignored(syscall.SIGHUP) { // 用 nohup 启动的，终端断开后须继续执行
		signals = append(signals, syscall.SIGHUP)
	}
	ctx, stop := signal.NotifyContext(context.Background(), signals...)
	defer stop()

	admin := dbmq.NewAdminClient(db)
	start := time.Now()
	if action == "up" {
		err = admin.MigrateToSeq(ctx, force)
	} else {
		err = admin.RollbackFromSeq(ctx, force)
	}
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("已中断，请重新执行 %s（已通知数据库终止正在执行的语句，撤销大表的改动可能需要一些时间）: %w", action, err)
	}
	if err != nil {
		return err
	}
	log.Info(cfg.DBName+" "+action+" 完成", "总用时", time.Since(start).Round(time.Millisecond).String())
	return nil
}
