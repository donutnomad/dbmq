package migration

import (
	"context"
	"errors"
	"fmt"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumergrouprepo"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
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

// ApplySchemas 应用所有数据库表结构。多个实例可同时调用，会依次执行
func ApplySchemas(db interfaces.DB) error {
	return exclusive(context.Background(), db, initLockWait, applySchemas)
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
	if err := db.AutoMigrate(
		topicrepo.TopicPO{},
		messagerepo.MessagePO{},
		messagerepo.BatchPO{},
		messagerepo.SequencePO{},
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
