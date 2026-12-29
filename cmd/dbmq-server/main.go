// dbmq-server 独立运行 dbmqserver，也可以在自己的程序中直接使用 dbmqserver 包。
//
//	export DBMQ_MYSQL_DSN='user:pass@tcp(host:3306)/dbname'
//	export DBMQ_TOKEN='...'    # 可选，消费者须使用相同的令牌
//	go run ./cmd/dbmq-server -listen :7070
//
// 首次使用时加 -init 创建缺少的表。收到 SIGTERM 或 Ctrl-C 后，等正在进行的调用结束再退出，消费者自动改用其他 server
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/dbmqserver"
	dbmqlogger "github.com/donutnomad/dbmq/logger"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	envDSN   = "DBMQ_MYSQL_DSN"
	envToken = "DBMQ_TOKEN"
)

func main() {
	listen := flag.String("listen", ":7070", "监听地址")
	certFile := flag.String("tls-cert", "", "TLS 证书文件，与 -tls-key 同时设置；不设置则不加密")
	keyFile := flag.String("tls-key", "", "TLS 私钥文件")
	initDB := flag.Bool("init", false, "启动前创建缺少的表")
	conns := flag.Int("conns", 30, "数据库连接数的上限")
	debug := flag.Bool("debug", false, "输出调试日志")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	dbmqlogger.SetLogger(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *listen, *certFile, *keyFile, *initDB, *conns, log); err != nil {
		log.Error("退出: " + err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, listen, certFile, keyFile string, initDB bool, conns int, log *slog.Logger) error {
	db, err := open(os.Getenv(envDSN), conns)
	if err != nil {
		return err
	}
	if initDB {
		if err := dbmq.NewAdminClient(db).InitDB(); err != nil {
			return err
		}
	}
	config := dbmqserver.Config{DB: db, Listen: listen, Token: os.Getenv(envToken)}
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return err
		}
		config.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	}
	server, err := dbmqserver.New(config)
	if err != nil {
		return err
	}
	log.Info("开始服务", "地址", listen, "TLS", config.TLS != nil, "令牌", config.Token != "")
	return server.Run(ctx)
}

// open 连接数据库。DSN 中没有设置的参数使用 AGENTS.md 中建议的值
func open(dsn string, conns int) (*gorm.DB, error) {
	cfg, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("解析 %s: %w", envDSN, err)
	}
	if cfg.DBName == "" {
		return nil, errors.New(envDSN + " 必须包含数据库名")
	}
	cfg.ParseTime = true
	cfg.ReadTimeout = cmp.Or(cfg.ReadTimeout, time.Minute)
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	for name, seconds := range map[string]string{"innodb_lock_wait_timeout": "5", "lock_wait_timeout": "10"} {
		cfg.Params[name] = cmp.Or(cfg.Params[name], seconds)
	}
	db, err := gorm.Open(mysql.Open(cfg.FormatDSN()), &gorm.Config{Logger: logger.Default.LogMode(logger.Error)})
	if err != nil {
		return nil, err
	}
	pool, err := db.DB()
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(conns)
	pool.SetMaxIdleConns(conns)
	pool.SetConnMaxIdleTime(30 * time.Second)
	return db, nil
}
