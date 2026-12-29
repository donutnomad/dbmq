package migration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/inboxrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// defaultLeaderLockTable 默认的选主锁表名，对应 CoordinatorConfig.LockTable
const defaultLeaderLockTable = "mq_coordinator_leader_lock"

// 选主锁表及其成员表，结构取自 dbleader 的 schema.sql（该库未提供建表方法）
const (
	createLeaderLockTable = `
CREATE TABLE IF NOT EXISTS %s (
    lock_name   VARCHAR(64)     NOT NULL COMMENT '锁名称/组件名',
    leader_ip   VARCHAR(64)     NOT NULL COMMENT '当前持有锁的节点地址',
    expire_time DATETIME(3)     NOT NULL COMMENT '锁的绝对过期时间',
    version     BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '每次易主 +1，Fencing Token',
    PRIMARY KEY (lock_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

	// 表名必须是锁表名加 _members，由 dbleader 拼接
	createLeaderLockMembersTable = `
CREATE TABLE IF NOT EXISTS %s_members (
    lock_name       VARCHAR(64)  NOT NULL COMMENT '锁名称，与锁表对应',
    instance_id     CHAR(36)     NOT NULL COMMENT '进程实例ID，每次启动重新生成',
    node_ip         VARCHAR(64)  NOT NULL COMMENT '节点地址',
    mac_address     VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '第一个非回环网卡的MAC',
    hostname        VARCHAR(128) NOT NULL DEFAULT '' COMMENT '主机名',
    pid             INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '进程号',
    os              VARCHAR(16)  NOT NULL DEFAULT '' COMMENT '操作系统',
    go_version      VARCHAR(32)  NOT NULL DEFAULT '' COMMENT 'Go版本',
    service_version VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '业务服务版本',
    description     VARCHAR(256) NOT NULL DEFAULT '' COMMENT '备注',
    start_time      DATETIME(3)  NOT NULL COMMENT '进程启动时间',
    last_seen       DATETIME(3)  NOT NULL COMMENT '最近一次心跳时间',
    PRIMARY KEY (lock_name, instance_id),
    KEY idx_lock_lastseen (lock_name, last_seen)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
)

// CreateLeaderLockTables 创建选主锁表及其成员表，已存在时不做任何事。
// 先检查再创建：运行服务的账号可能没有建表权限，而 CREATE TABLE IF NOT EXISTS 在表已存在时也需要该权限
func CreateLeaderLockTables(db interfaces.DB, lockTable string) error {
	for table, ddl := range map[string]string{lockTable: createLeaderLockTable, lockTable + "_members": createLeaderLockMembersTable} {
		if exists, err := hasTable(db, table); err != nil || exists {
			if err != nil {
				return err
			}
			continue
		}
		if err := db.Exec(fmt.Sprintf(ddl, lockTable)).Error; err != nil {
			return err
		}
	}
	return nil
}

// ErrSeqMigrationRequired 表示数据库仍是旧版（按消息 ID 消费）结构，必须停机执行迁移。
// 不能自动迁移：旧版消费者仍在运行时切换会破坏消费进度。
var ErrSeqMigrationRequired = errors.New("旧版消费进度表 " + legacyProgressTable + " 仍存在，请停止所有服务后执行 go run ./cmd/dbmq-migrate up")

// initLockWait 等待其他实例完成初始化的最长时间（秒）
const initLockWait = 60

// ddlLockWait 补充缺少的结构时等待表的元数据锁的最长时间（秒）。
// 服务可能正在运行：有未结束的事务用过该表时，DDL 会一直等待，其后对该表的所有读写随之排队
const ddlLockWait = 5

// ApplySchemas 应用所有数据库表结构。多个实例可同时调用，会依次执行
func ApplySchemas(db interfaces.DB) error {
	return exclusive(context.Background(), db, initLockWait, func(conn *gorm.DB) error {
		return limitLockWait(conn, func() error { return applySchemas(conn) })
	})
}

// limitLockWait 执行 fn，期间等待元数据锁不超过 ddlLockWait。conn 须为单个连接
func limitLockWait(conn *gorm.DB, fn func() error) error {
	if err := conn.Exec(fmt.Sprintf("SET @dbmq_lock_wait_timeout = @@SESSION.lock_wait_timeout, SESSION lock_wait_timeout = %d", ddlLockWait)).Error; err != nil {
		return err
	}
	defer conn.Exec("SET SESSION lock_wait_timeout = @dbmq_lock_wait_timeout")
	return explainLockWait(fn())
}

var errLocked = errors.New("需要的表被未结束的事务占用，请待其结束后重试（可查 information_schema.INNODB_TRX）")

// explainLockWait 说明等待锁超时的原因，MySQL 的原文只有 Lock wait timeout exceeded
func explainLockWait(err error) error {
	var mysqlErr *mysqldriver.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1205 && !errors.Is(err, errLocked) {
		return fmt.Errorf("%w: %w", errLocked, err)
	}
	return err
}

// ensureTables 创建缺少的表、列和索引，不修改已有的列。
//
// 不用 gorm 的 AutoMigrate：列注释不同它也会执行 ALTER，而 create_tables.sql 与迁移工具建的列带有注释，
// 没有建表权限的服务账号因此无法启动。
func ensureTables(db *gorm.DB, models ...any) error {
	for _, model := range models {
		stmt := &gorm.Statement{DB: db}
		if err := stmt.Parse(model); err != nil {
			return err
		}
		exists, err := hasTable(db, stmt.Schema.Table)
		if err != nil {
			return err
		}
		migrator := db.Migrator()
		if !exists {
			options, err := tableOptions(db)
			if err != nil {
				return err
			}
			if err := db.Set("gorm:table_options", options).Migrator().CreateTable(model); err != nil {
				return err
			}
			continue
		}
		columns, err := migrator.ColumnTypes(model)
		if err != nil {
			return err
		}
		for _, name := range stmt.Schema.DBNames {
			if slices.ContainsFunc(columns, func(c gorm.ColumnType) bool { return strings.EqualFold(c.Name(), name) }) {
				continue
			}
			if err := migrator.AddColumn(model, name); err != nil {
				return err
			}
		}
		indexes, err := migrator.GetIndexes(model)
		if err != nil {
			return err
		}
		for _, want := range stmt.Schema.ParseIndexes() {
			var fields []string
			for _, f := range want.Fields {
				fields = append(fields, f.DBName)
			}
			if slices.ContainsFunc(indexes, func(have gorm.Index) bool { // 旧版 create_tables.sql 中的唯一索引名称不同
				unique, _ := have.Unique()
				return have.Name() == want.Name || slices.Equal(have.Columns(), fields) && unique == (want.Class == "UNIQUE")
			}) {
				continue
			}
			if err := migrator.CreateIndex(model, want.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// tableOptions 返回新建表的选项。
//
// 各表按 topic、group_id 关联，排序规则不同时会报错或无法使用索引，因此与已有的 mq_topics 保持一致。
// 首次建表时使用库的默认设置，但字符集不是 utf8mb4 的除外：消息的 Key 等内容会无法保存，或变成问号
func tableOptions(db *gorm.DB) (string, error) {
	var collations []string
	if err := db.Raw("SELECT TABLE_COLLATION FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", topicrepo.TopicPO{}.TableName()).Scan(&collations).Error; err != nil {
		return "", err
	}
	if len(collations) == 0 {
		if err := db.Raw("SELECT IF(@@character_set_database = 'utf8mb4', @@collation_database, 'utf8mb4_unicode_ci')").Scan(&collations).Error; err != nil {
			return "", err
		}
	}
	return "ENGINE=InnoDB COLLATE=" + collations[0], nil
}

func applySchemas(db *gorm.DB) error {
	legacy, err := hasTable(db, legacyProgressTable)
	if err != nil {
		return err
	}
	if legacy {
		return ErrSeqMigrationRequired
	}
	if err := checkMessageTable(db); err != nil {
		return err
	}
	if err := ensureTables(db,
		topicrepo.TopicPO{},
		messagerepo.MessagePO{},
		messagerepo.BatchPO{},
		messagerepo.SequencePO{},
		inboxrepo.InboxPO{},
		consumergrouprepo.GenerationPO{},
		heartbeatrepo.HeartbeatPO{},
		consumerprogressrepo.ProgressPO{},
		manualassignmentrepo.AssignmentPO{},
	); err != nil {
		return err
	}
	if err := ensureRejectColumn(db); err != nil {
		return err
	}
	if err := initSequenceCounter(db); err != nil {
		return err
	}
	return CreateLeaderLockTables(db, defaultLeaderLockTable)
}
