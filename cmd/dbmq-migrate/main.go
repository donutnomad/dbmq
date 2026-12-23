// dbmq-migrate 执行“按消息 ID 消费 → 按 seq 消费”的停机迁移与回滚。
//
//	export DBMQ_MYSQL_DSN='user:pass@tcp(host:3306)/dbname'
//	go run ./cmd/dbmq-migrate up      # 迁移
//	go run ./cmd/dbmq-migrate down    # 回滚
//
// 执行前必须停止所有生产者、消费者和协调器，并备份数据库。
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/donutnomad/dbmq"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const envDSN = "DBMQ_MYSQL_DSN"

func main() {
	force := flag.Bool("force", false, "跳过在线消费者与协调器检查")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "用法: %s=<dsn> dbmq-migrate [-force] up|down\n", envDSN)
		flag.PrintDefaults()
	}
	flag.Parse()

	if err := run(flag.Arg(0), *force); err != nil {
		fmt.Fprintln(os.Stderr, "失败:", err)
		os.Exit(1)
	}
}

func run(action string, force bool) error {
	if action != "up" && action != "down" {
		flag.Usage()
		return fmt.Errorf("未知操作 %q", action)
	}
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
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
	fmt.Printf("%s %s 完成，耗时 %s\n", cfg.DBName, action, time.Since(start).Round(time.Millisecond))
	return nil
}
