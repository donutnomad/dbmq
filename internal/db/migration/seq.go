package migration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/consumerprogressrepo"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/logger"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// 从“按消息 ID 消费”切换到“按 seq 消费”的停机迁移。
//
// 停机后为每条历史消息建立一个批次并令 seq = id，因此已有消费进度的数值无需改动。
// 消息体同时由 JSON 列改为 LONGBLOB，历史消息体的内容不变。
// 消息体列与进度表同时改名：漏停的旧版生产者写入报错（见 addRejectColumn），不会写入无法被消费的消息；
// 漏停的旧版消费者因找不到表而无法就绪，不会写乱新进度。

const (
	legacyProgressTable = "mq_consumer_group_consumption_progress"
	legacyBodyColumn    = "body"
	bodyColumnName      = "payload" // 与 messagerepo.MessagePO 一致
	backfillBatchSize   = 10000
	// 观察心跳是否更新的时间，须大于消费者的 HeartbeatInterval（默认 3 秒）
	heartbeatObservation = 10 * time.Second
	progressInterval     = 5 * time.Second // 执行期间报告进度的间隔
	rerunLockWait        = 5               // 秒。中断后立即重新执行时，服务端可能还没有释放上一次的锁
)

// addRejectColumn 添加一个只用于拒绝旧版写入的列，不占空间，读取恒为 NULL。
//
// 旧版生产者会为 body 赋值，对生成列赋值必然报错（与 sql_mode 无关）；否则它写入成功，消息却没有批次，永远不会被消费。
// 不能只改名而不保留该列：旧版的 InitDB 会把 body 重新添加为 NOT NULL 列，使新版无法写入；对生成列它只会报错
const addRejectColumn = "ADD COLUMN `" + legacyBodyColumn + "` LONGBLOB GENERATED ALWAYS AS (NULL) VIRTUAL COMMENT '旧版消息体列，保留以拒绝旧版写入'"

type indexDef struct{ name, columns string }

var (
	// 旧版 AutoMigrate 创建的消息表索引，回滚时重建。
	// 旧版拉取消息时 FORCE INDEX(idx_consume_pull)，缺少它旧版消费者会直接报错。
	legacyMessageIndexes = []indexDef{
		{"idx_created_at", "`created_at`"},
		{"idx_consume_pull", "`topic`, `partition`, `id`"},
		{"idx_topic_created_id", "`topic`, `created_at` DESC, `id` DESC"},
		{"idx_topic_partition_created_id", "`topic`, `partition`, `created_at` DESC, `id` DESC"},
	}
	// 仅旧版 create_tables.sql 创建；没有查询能用到它（只有 LIKE '%x%'），回滚时不重建
	legacyUnusedIndex = indexDef{"idx_message_key", "`message_key`"}
	// 与 messagerepo.MessagePO 的 gorm tag 保持一致
	messageIndexes = []indexDef{
		{"idx_topic_partition_created", "`topic`, `partition`, `created_at`"},
		{"idx_topic_created", "`topic`, `created_at`"},
	}
	// 仅旧版 create_tables.sql 创建；没有查询使用，或已被唯一键的前缀覆盖。回滚时不重建
	legacyUnusedProgressIndexes = []indexDef{
		{"idx_generation_id", "`generation_id`"},
		{"idx_last_consumed", "`last_consumed_message_id`"},
	}
	legacyUnusedHeartbeatIndexes  = []indexDef{{"idx_generation_id", "`generation_id`"}}
	legacyUnusedAssignmentIndexes = []indexDef{{"idx_group", "`group_id`"}}
)

// MigrateToSeq 将旧版结构迁移为按 seq 消费。必须在停止所有 DBMQ 服务后执行。
// 可重复执行：中途失败后重新运行即可；已完成迁移时直接返回。
// force 跳过在线服务检查。
func MigrateToSeq(ctx context.Context, db interfaces.DB, force bool) error {
	return exclusive(ctx, db, rerunLockWait, func(conn *gorm.DB) error {
		defer reportProgress(ctx, db, conn)()
		return explainLockWait(migrateToSeq(ctx, conn, force))
	})
}

func migrateToSeq(ctx context.Context, db interfaces.DB, force bool) error {
	log := logger.GetLogger().With("component", "migration")
	progressTable := consumerprogressrepo.ProgressPO{}.TableName()
	messages := messagerepo.MessagePO{}.TableName()

	legacy, err := hasTable(db, legacyProgressTable)
	if err != nil {
		return err
	}
	migrated, err := hasTable(db, progressTable)
	if err != nil {
		return err
	}
	switch {
	case legacy && migrated:
		return fmt.Errorf("%s 与 %s 同时存在，可能有旧版服务在迁移后重新建表，请人工核对后删除多余的表", legacyProgressTable, progressTable)
	case migrated:
		// 可能由较早的版本迁移，缺少后来增加的列。服务可能正在运行
		conn := db.WithContext(ctx)
		err := limitLockWait(conn, func() error { return ensureTables(conn, consumerprogressrepo.ProgressPO{}) })
		if err != nil {
			return err
		}
		log.Info("已完成迁移，无需操作")
		return initSequenceCounter(db)
	case !legacy:
		return errors.New("未找到旧版表结构；新库请直接使用 InitDB")
	}
	if err := ensureNoActiveConsumers(ctx, db, force); err != nil {
		return err
	}

	tx := db.WithContext(ctx)

	// 1. 旧进度表仍在说明尚未切换，批次与计数器可能是上次中断的残留，丢弃重建。
	// 放在重建消息表之前，缺少建表、删表权限时能立即发现
	if err := dropBatchTables(tx); err != nil {
		return err
	}
	// 沿用消息表的字符集与排序规则：库默认值可能不同，会使批次表与其他表无法比较 topic，或存不下其中的字符
	charset, collation, err := topicCollation(db, messages)
	if err != nil {
		return err
	}
	if err := tx.Set("gorm:table_options", "ENGINE=InnoDB DEFAULT CHARSET="+charset+" COLLATE="+collation).
		AutoMigrate(messagerepo.BatchPO{}, messagerepo.SequencePO{}); err != nil {
		return err
	}

	// 2. 调整消息表的索引与消息体列，合并为一条语句以避免多次重建表。
	// 必须先于编号：列改名后漏停的旧版生产者写入会直接报错，否则编号之后写入的消息没有批次，永远不会被消费
	changes, err := dropIndexClauses(db, messages, append(slices.Clone(legacyMessageIndexes), legacyUnusedIndex))
	if err != nil {
		return err
	}
	adds, err := addIndexClauses(db, messages, messageIndexes)
	if err != nil {
		return err
	}
	changes = append(changes, adds...)
	body, bodyType, err := bodyColumn(db, messages)
	if err != nil {
		return err
	}
	if body != bodyColumnName || bodyType != "longblob" {
		changes = append(changes, "CHANGE `"+body+"` `"+bodyColumnName+"` LONGBLOB NOT NULL", addRejectColumn)
	}
	rows, size := tableSize(tx, messages)
	log.Info("第 1 步，共 3 步：重建消息表，耗时随表的大小增长", "估计行数", rows, "大小MB", size>>20)
	if err := alterTable(tx, messages, changes); err != nil {
		return err
	}
	log.Info("第 2 步，共 3 步：为历史消息编号")
	if err := backfillBatches(tx, messages); err != nil {
		return err
	}
	log.Info("第 3 步，共 3 步：切换消费进度表")

	// 3. 计数器从所有已用位置之后开始；消息可能已被清理，故同时比较消费进度
	if err := createSequenceCounter(tx, legacyProgressTable, "last_consumed_message_id"); err != nil {
		return err
	}

	// 4. 旧版未创建选主成员表，在此补齐，不依赖迁移后再执行 InitDB
	if err := CreateLeaderLockTables(tx, defaultLeaderLockTable); err != nil {
		return err
	}

	// v0.1.x 没有这张表，缺少时无法分配分区
	if err := ensureTables(tx, manualassignmentrepo.AssignmentPO{}); err != nil {
		return err
	}

	// 5. 删除其他表上无用的索引
	for table, indexes := range map[string][]indexDef{
		heartbeatrepo.HeartbeatPO{}.TableName():         legacyUnusedHeartbeatIndexes,
		manualassignmentrepo.AssignmentPO{}.TableName(): legacyUnusedAssignmentIndexes,
	} {
		drops, err := dropIndexClauses(db, table, indexes)
		if err != nil {
			return err
		}
		if err := alterTable(tx, table, drops); err != nil {
			return err
		}
	}

	// 6. 最后切换进度表，以单条 DDL 作为迁移完成的标志
	switchover, err := dropIndexClauses(db, legacyProgressTable, legacyUnusedProgressIndexes)
	if err != nil {
		return err
	}
	hasDelivery, err := hasColumn(db, legacyProgressTable, "last_delivery") // 由较早版本的迁移工具回滚过的，会留下这一列
	if err != nil {
		return err
	}
	if !hasDelivery {
		switchover = append(switchover, "ADD COLUMN `last_delivery` BIGINT NOT NULL DEFAULT 0 COMMENT '进度由哪次投递写入，用于防止同一条消息在业务事务中重复生效；0 表示未知' AFTER `generation_id`")
	}
	return alterTable(tx, legacyProgressTable, append(switchover,
		"CHANGE `last_consumed_message_id` `last_consumed_seq` BIGINT NOT NULL DEFAULT -1 COMMENT '最后成功消费的消息序号(seq)'",
		"RENAME TO `"+progressTable+"`"))
}

// RollbackFromSeq 回滚 MigrateToSeq，供退回旧版程序使用。必须在停止所有 DBMQ 服务后执行。
// 进度换算为“最小未消费消息 ID - 1”：不会跳过未消费的消息，但可能重复投递少量消息。
// 消息体转回 JSON 列：空消息体变为 null，数字等会被 MySQL 规范化（与旧版写入时相同）。
func RollbackFromSeq(ctx context.Context, db interfaces.DB, force bool) error {
	return exclusive(ctx, db, rerunLockWait, func(conn *gorm.DB) error {
		defer reportProgress(ctx, db, conn)()
		return explainLockWait(rollbackFromSeq(ctx, conn, force))
	})
}

func rollbackFromSeq(ctx context.Context, db interfaces.DB, force bool) error {
	log := logger.GetLogger().With("component", "migration")
	progressTable := consumerprogressrepo.ProgressPO{}.TableName()
	messages := messagerepo.MessagePO{}.TableName()

	legacy, err := hasTable(db, legacyProgressTable)
	if err != nil {
		return err
	}
	migrated, err := hasTable(db, progressTable)
	if err != nil {
		return err
	}
	batches := messagerepo.BatchPO{}.TableName()
	if legacy && migrated {
		return fmt.Errorf("%s 与 %s 同时存在，请人工核对后删除多余的表", legacyProgressTable, progressTable)
	}
	if !legacy && !migrated {
		return errors.New("未找到 DBMQ 表结构")
	}
	if err := ensureNoActiveConsumers(ctx, db, force); err != nil {
		return err
	}

	tx := db.WithContext(ctx)
	body, bodyType, err := bodyColumn(db, messages)
	if err != nil {
		return err
	}
	rows, size := tableSize(tx, messages)
	if bodyType != "json" {
		log.Info("第 1 步，共 4 步：检查所有消息体能否转回 JSON 列，尚未修改任何内容", "估计行数", rows, "大小MB", size>>20)
		if err := ensureBodiesFitJSON(tx, messages, body); err != nil {
			return err
		}
	}

	if migrated {
		log.Info("第 2 步，共 4 步：换算并切换消费进度表")
		// 换算结果先写入独立列，再由单条 DDL 切换，保证中途失败后可安全重跑
		hasTmp, err := hasColumn(db, progressTable, "rollback_message_id")
		if err != nil {
			return err
		}
		if !hasTmp {
			if err := tx.Exec("ALTER TABLE `" + progressTable + "` ADD COLUMN `rollback_message_id` BIGINT NOT NULL DEFAULT -1 AFTER `partition`").Error; err != nil {
				return err
			}
		}
		// 两表的排序规则可能不同，统一转换为批次表的，以便使用其索引
		charset, collation, err := topicCollation(db, batches)
		if err != nil {
			return err
		}
		// 起始位置只用于统计已消费的数量，是 seq 的改为从头计算：保留的话，再次升级后已消费数量一直为 0，逐个换算则使耗时加倍
		if err := tx.Exec("UPDATE `" + progressTable + "` p SET p.`subscription_start_watermark` = IF(p.`subscription_start_watermark` > " +
			"COALESCE((SELECT MAX(m.`id`) FROM `" + messages + "` m), 0), 0, p.`subscription_start_watermark`), p.`rollback_message_id` = COALESCE(" +
			"(SELECT MIN(GREATEST(b.`first_id`, COALESCE(b.`last_id` - (b.`last_seq` - p.`last_consumed_seq`) + 1, 0))) - 1 FROM `" + batches + "` b" +
			" WHERE b.`topic` = CONVERT(p.`topic` USING " + charset + ") COLLATE " + collation + " AND b.`partition` = p.`partition` AND (b.`last_seq` > p.`last_consumed_seq` OR b.`last_seq` IS NULL))," +
			"(SELECT MAX(m.`id`) FROM `" + messages + "` m), 0)").Error; err != nil {
			return err
		}
		restore := []string{
			"DROP COLUMN `last_consumed_seq`",
			"CHANGE `rollback_message_id` `last_consumed_message_id` BIGINT NOT NULL DEFAULT -1",
			"RENAME TO `" + legacyProgressTable + "`",
		}
		hasDelivery, err := hasColumn(db, progressTable, "last_delivery")
		if err != nil {
			return err
		}
		if hasDelivery {
			restore = append(restore, "DROP COLUMN `last_delivery`")
		}
		if err := alterTable(tx, progressTable, restore); err != nil {
			return err
		}
	}

	if err := dropBatchTables(tx); err != nil {
		return err
	}
	changes, err := dropIndexClauses(db, messages, messageIndexes)
	if err != nil {
		return err
	}
	if body == bodyColumnName {
		changes = append(changes, "DROP COLUMN `"+legacyBodyColumn+"`")
	}
	if bodyType == "longblob" {
		log.Info("第 3 步，共 4 步：重建消息表，将消息体转为文本", "估计行数", rows, "大小MB", size>>20)
		if err := tx.Exec("UPDATE `" + messages + "` SET `" + body + "` = 'null' WHERE `" + body + "` = ''").Error; err != nil {
			return err
		}
		// MySQL 不允许由二进制列直接转为 JSON，需先转为文本
		if err := alterTable(tx, messages, append(changes, "CHANGE `"+body+"` `"+legacyBodyColumn+"` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL")); err != nil {
			return err
		}
		changes = nil
	}
	adds, err := addIndexClauses(db, messages, legacyMessageIndexes)
	if err != nil {
		return err
	}
	changes = append(changes, adds...)
	if bodyType != "json" {
		changes = append(changes, "MODIFY `"+legacyBodyColumn+"` JSON NOT NULL")
	}
	log.Info("第 4 步，共 4 步：重建消息表，将消息体转为 JSON 并恢复旧版索引")
	return alterTable(tx, messages, changes)
}

// reportProgress 定期记录 conn 正在执行的语句的状态，直到返回的函数被调用。
// 重建大表需要很久，被长事务、长查询或备份的锁挡住时则会一直等待，没有输出就无从区分
func reportProgress(ctx context.Context, db interfaces.DB, conn *gorm.DB) (stop func()) {
	var id int64
	if err := conn.Raw("SELECT CONNECTION_ID()").Scan(&id).Error; err != nil {
		return func() {}
	}
	log := logger.GetLogger().With("component", "migration")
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
			case <-ctx.Done():
				return
			}
			var state string // 查询自己账号的连接不需要额外的权限
			err := db.WithContext(ctx).Raw("SELECT COALESCE(STATE, '') FROM information_schema.PROCESSLIST WHERE ID = ? AND COMMAND <> 'Sleep'", id).Scan(&state).Error
			elapsed := time.Since(start).Round(time.Second).String()
			switch {
			case err != nil || state == "": // 两条语句之间
			case waitingForLock(state):
				log.Warn("正在等待锁：有未结束的事务、查询或备份占用了表，结束它们之后才会继续", "已用时", elapsed, "数据库状态", state)
			default:
				log.Info("仍在执行", "已用时", elapsed, "数据库状态", state)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// waitingForLock 判断 PROCESSLIST 中的状态是否为等待锁。以 Waiting for 开头的不都是，如等待半同步复制的应答
func waitingForLock(state string) bool {
	return strings.HasPrefix(state, "Waiting for") && (strings.HasSuffix(state, "lock") || strings.HasSuffix(state, "flush"))
}

// tableSize 返回表的估计行数与字节数，只用于日志
func tableSize(db *gorm.DB, table string) (rows, bytes int64) {
	var t struct{ Rows, Bytes int64 }
	_ = db.Raw("SELECT COALESCE(TABLE_ROWS, 0) AS `rows`, COALESCE(DATA_LENGTH + INDEX_LENGTH, 0) AS bytes FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", table).Scan(&t).Error
	return t.Rows, t.Bytes
}

// ensureBodiesFitJSON 检查所有消息体都能转回 JSON 列，避免回滚到一半才失败。
// 生产者只校验 JSON 语法，MySQL 还会拒绝超出 double 范围的数字、不成对的代理项和非法 UTF-8。
func ensureBodiesFitJSON(db *gorm.DB, messages, body string) error {
	// 无法转换时，MySQL 通常直接报错而不说明是哪一行，因此逐次对半缩小 ID 范围来定位。
	// 必须转换到存储格式（JSON_STORAGE_SIZE）：键的长度等限制在那时才检查
	unfit := func(from, to int64) (bool, error) {
		var n int64
		err := db.Raw("SELECT COUNT(*) FROM `"+messages+"` WHERE `id` BETWEEN ? AND ? AND `"+body+"` <> ''"+
			" AND JSON_STORAGE_SIZE(CAST(CONVERT(`"+body+"` USING utf8mb4) AS JSON)) IS NULL", from, to).Scan(&n).Error
		var mysqlErr *mysqldriver.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number >= 3140 && mysqlErr.Number <= 3158 { // ER_INVALID_JSON_TEXT 等 JSON 错误
			return true, nil
		}
		return n > 0, err
	}
	var ids []int64
	var locate func(from, to int64) error
	locate = func(from, to int64) error {
		if from > to || len(ids) == 10 {
			return nil
		}
		if bad, err := unfit(from, to); err != nil || !bad {
			return err
		}
		if from == to {
			ids = append(ids, from)
			return nil
		}
		mid := from + (to-from)/2
		if err := locate(from, mid); err != nil {
			return err
		}
		return locate(mid+1, to)
	}
	var bounds struct {
		First int64 `gorm:"column:first_id"`
		Last  int64 `gorm:"column:last_id"`
	}
	err := db.Raw("SELECT COALESCE(MIN(`id`), 1) AS first_id, COALESCE(MAX(`id`), 0) AS last_id FROM `" + messages + "`").Scan(&bounds).Error
	if err == nil {
		err = locate(bounds.First, bounds.Last)
	}
	if err != nil {
		return fmt.Errorf("检查消息体能否转为 JSON: %w", err)
	}
	if len(ids) > 0 {
		return fmt.Errorf("以下消息的消息体无法存入旧版的 JSON 列，请修正或删除后重试（最多列出 10 条）: %v", ids)
	}
	return nil
}

// exclusive 在独占的连接上执行迁移或初始化，并以命名锁防止多个进程同时修改同一个库的表结构，最多等待 wait 秒。
// 连接意外断开时，服务端可能仍在执行上一条 DDL；它结束之前锁不会释放，重跑会得到明确的提示。
func exclusive(ctx context.Context, db interfaces.DB, wait int, fn func(conn *gorm.DB) error) error {
	if err := interfaces.CheckWritable(db); err != nil {
		return err
	}
	// 命名锁在整个实例内有效，名称最长 64 个字符。不能用 MD5、SHA1：MySQL 9.6 起不再内置
	const name = "CONCAT('dbmq-migrate:', LEFT(SHA2(DATABASE(), 256), 32))"
	return db.WithContext(ctx).Connection(func(conn *gorm.DB) error {
		conn = conn.Session(&gorm.Session{NewDB: true, Context: ctx})

		// 取消只会断开连接，服务端仍会执行完已发出的 DDL，因此从另一条连接终止它
		var id int64
		if err := conn.Raw("SELECT CONNECTION_ID()").Scan(&id).Error; err != nil {
			return err
		}
		killed := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(killed)
			killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_ = db.WithContext(killCtx).Exec(fmt.Sprintf("KILL %d", id)).Error
		})
		defer func() {
			if !stop() {
				<-killed
			}
		}()

		// 主机断电时 MySQL 收不到断开信号，下面的锁会保留到 wait_timeout（默认 8 小时）。空闲时间不超过 heartbeatObservation
		// 回滚需要整表 UPDATE，sql_safe_updates 会拒绝执行；检查消息体需要扫描整张表，不能受 max_execution_time 限制；
		// information_schema 中表的大小默认缓存 24 小时
		if err := conn.Exec("SET @dbmq_wait_timeout = @@SESSION.wait_timeout, SESSION wait_timeout = 30," +
			" @dbmq_safe_updates = @@SESSION.sql_safe_updates, SESSION sql_safe_updates = 0," +
			" @dbmq_max_execution_time = @@SESSION.max_execution_time, SESSION max_execution_time = 0," +
			" @dbmq_stats_expiry = @@SESSION.information_schema_stats_expiry, SESSION information_schema_stats_expiry = 0").Error; err != nil {
			return err
		}
		defer conn.WithContext(context.Background()).Exec("SET SESSION wait_timeout = @dbmq_wait_timeout, SESSION sql_safe_updates = @dbmq_safe_updates, SESSION max_execution_time = @dbmq_max_execution_time," +
			" SESSION information_schema_stats_expiry = @dbmq_stats_expiry")
		var locked int
		if err := conn.Raw(fmt.Sprintf("SELECT COALESCE(GET_LOCK(%s, %d), 0)", name, wait)).Scan(&locked).Error; err != nil {
			return err
		}
		if locked != 1 {
			return errors.New("另一个迁移、回滚或初始化仍在执行（中断后，服务端可能还在完成最后一条 DDL），请稍后重试")
		}
		defer conn.WithContext(context.Background()).Exec("DO RELEASE_LOCK(" + name + ")")
		return fn(conn)
	})
}

func dropBatchTables(db *gorm.DB) error {
	return db.Exec("DROP TABLE IF EXISTS `" + messagerepo.BatchPO{}.TableName() + "`, `" + messagerepo.SequencePO{}.TableName() + "`").Error
}

// initSequenceCounter 在计数器不存在时创建；已存在时不做任何事（避免每次 InitDB 都扫描消息表）
func initSequenceCounter(db interfaces.DB) error {
	var n int64
	if err := db.Table(messagerepo.SequencePO{}.TableName()).Where("`id` = 1").Count(&n).Error; err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	return createSequenceCounter(db, consumerprogressrepo.ProgressPO{}.TableName(), "last_consumed_seq")
}

// createSequenceCounter 创建计数器，起点位于所有已用位置之后
func createSequenceCounter(db interfaces.DB, progressTable, progressColumn string) error {
	counter := messagerepo.SequencePO{}.TableName()
	messages := messagerepo.MessagePO{}.TableName()
	return db.Exec("INSERT INTO `" + counter + "` (`id`, `next_seq`) SELECT 1, 1 + GREATEST(0," +
		"(SELECT COALESCE(MAX(`id`), 0) FROM `" + messages + "`)," +
		"(SELECT COALESCE(MAX(`last_seq`), 0) FROM `" + messagerepo.BatchPO{}.TableName() + "`)," +
		"(SELECT COALESCE(MAX(`" + progressColumn + "`), 0) FROM `" + progressTable + "`)) " +
		"ON DUPLICATE KEY UPDATE `next_seq` = `next_seq`").Error // 并发初始化时以先写入者为准
}

// backfillBatches 为每条历史消息建立一个批次，seq = id
func backfillBatches(db *gorm.DB, messages string) error {
	var from, last int64
	if err := db.Raw("SELECT COALESCE(MAX(`id`), 0) FROM `" + messages + "`").Scan(&last).Error; err != nil {
		return err
	}
	for reported := time.Now(); ; {
		if time.Since(reported) >= progressInterval {
			reported = time.Now()
			logger.GetLogger().Info("正在为历史消息编号", "component", "migration", "已处理到ID", from, "最大ID", last)
		}
		var upper []int64
		if err := db.Raw("SELECT MAX(`id`) FROM (SELECT `id` FROM `"+messages+"` WHERE `id` > ? ORDER BY `id` LIMIT ?) t HAVING MAX(`id`) IS NOT NULL", from, backfillBatchSize).Scan(&upper).Error; err != nil {
			return err
		}
		if len(upper) == 0 {
			return nil
		}
		if err := db.Exec("INSERT INTO `"+messagerepo.BatchPO{}.TableName()+"` (`topic`, `partition`, `first_id`, `last_id`, `size_bytes`, `last_seq`, `created_at`)"+
			" SELECT `topic`, `partition`, `id`, `id`, LENGTH(`"+bodyColumnName+"`), `id`, `created_at` FROM `"+messages+"` WHERE `id` > ? AND `id` <= ? ORDER BY `id`", from, upper[0]).Error; err != nil {
			return err
		}
		from = upper[0]
	}
}

func ensureNoActiveConsumers(ctx context.Context, db interfaces.DB, force bool) error {
	if force {
		return nil
	}
	before, err := onlineHeartbeats(ctx, db)
	if err != nil {
		return err
	}
	leaderBefore, err := leaderLock(db)
	if err != nil {
		return err
	}
	if len(before) == 0 && leaderBefore == "" {
		return nil
	}
	// 心跳由各应用按自己的时区写入，不能与本机时间比较，只能观察是否仍在更新
	logger.GetLogger().Info("检查是否仍有服务在运行", "component", "migration", "wait", heartbeatObservation)
	select {
	case <-time.After(heartbeatObservation):
	case <-ctx.Done():
		return ctx.Err()
	}
	after, err := onlineHeartbeats(ctx, db)
	if err != nil {
		return err
	}
	var active []string
	for consumer, heartbeat := range after {
		if before[consumer] != heartbeat {
			active = append(active, consumer)
		}
	}
	if leaderAfter, err := leaderLock(db); err != nil {
		return err
	} else if leaderAfter != leaderBefore {
		return errors.New("仍有协调器在运行，请先停止所有服务")
	}
	if len(active) > 0 {
		slices.Sort(active)
		return fmt.Errorf("仍有在线消费者，请先停止所有服务: %s", strings.Join(active[:min(len(active), 10)], ", "))
	}
	return nil
}

// leaderLock 返回默认选主锁表的内容，协调器运行时会不断续期；没有协调器运行过时为空
func leaderLock(db interfaces.DB) (string, error) {
	ok, err := hasTable(db, defaultLeaderLockTable)
	if err != nil || !ok {
		return "", err
	}
	var locks string
	err = db.Raw("SELECT COALESCE(GROUP_CONCAT(`lock_name`, ' ', `expire_time` ORDER BY `lock_name`), '') FROM `" + defaultLeaderLockTable + "`").Scan(&locks).Error
	return locks, err
}

// onlineHeartbeats 返回未主动下线的消费者及其最近心跳
func onlineHeartbeats(ctx context.Context, db interfaces.DB) (map[string]string, error) {
	var rows []struct{ Consumer, Heartbeat string }
	err := db.WithContext(ctx).Model(&heartbeatrepo.HeartbeatPO{}).Where("`offline` = FALSE").
		Select("CONCAT(`group_id`, '/', `consumer_id`) AS consumer, CAST(`last_heartbeat` AS CHAR) AS heartbeat").Scan(&rows).Error
	heartbeats := make(map[string]string, len(rows))
	for _, r := range rows {
		heartbeats[r.Consumer] = r.Heartbeat
	}
	return heartbeats, err
}

func alterTable(db *gorm.DB, table string, clauses []string) error {
	if len(clauses) == 0 {
		return nil
	}
	return db.Exec("ALTER TABLE `" + table + "` " + strings.Join(clauses, ", ")).Error
}

func dropIndexClauses(db interfaces.DB, table string, indexes []indexDef) ([]string, error) {
	var clauses []string
	for _, idx := range indexes {
		ok, err := hasIndex(db, table, idx.name)
		if err != nil {
			return nil, err
		}
		if ok {
			clauses = append(clauses, "DROP INDEX `"+idx.name+"`")
		}
	}
	return clauses, nil
}

func addIndexClauses(db interfaces.DB, table string, indexes []indexDef) ([]string, error) {
	var clauses []string
	for _, idx := range indexes {
		ok, err := hasIndex(db, table, idx.name)
		if err != nil {
			return nil, err
		}
		if !ok {
			clauses = append(clauses, "ADD INDEX `"+idx.name+"` ("+idx.columns+")")
		}
	}
	return clauses, nil
}

func hasTable(db interfaces.DB, table string) (bool, error) {
	return exists(db, "information_schema.TABLES", "TABLE_NAME = ?", table)
}

func hasColumn(db interfaces.DB, table, column string) (bool, error) {
	return exists(db, "information_schema.COLUMNS", "TABLE_NAME = ? AND COLUMN_NAME = ?", table, column)
}

func hasIndex(db interfaces.DB, table, index string) (bool, error) {
	return exists(db, "information_schema.STATISTICS", "TABLE_NAME = ? AND INDEX_NAME = ?", table, index)
}

// topicCollation 返回表中 topic 列的字符集与排序规则
func topicCollation(db interfaces.DB, table string) (charset, collation string, err error) {
	var row struct{ Charset, Collation string }
	err = db.Raw("SELECT CHARACTER_SET_NAME AS charset, COLLATION_NAME AS collation FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'topic'", table).Scan(&row).Error
	return row.Charset, row.Collation, err
}

// bodyColumn 返回消息体列的名称和类型
func bodyColumn(db interfaces.DB, messages string) (name, typ string, err error) {
	for _, name := range []string{bodyColumnName, legacyBodyColumn} {
		typ, err := columnType(db, messages, name)
		if err != nil || typ != "" {
			return name, typ, err
		}
	}
	return "", "", fmt.Errorf("%s 中没有消息体列", messages)
}

// columnType 返回列的数据类型（小写，不含长度）
func columnType(db interfaces.DB, table, column string) (string, error) {
	var t string
	err := db.Raw("SELECT LOWER(DATA_TYPE) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?", table, column).Scan(&t).Error
	return t, err
}

func exists(db interfaces.DB, view, where string, args ...any) (bool, error) {
	var n int64
	err := db.Raw("SELECT COUNT(*) FROM "+view+" WHERE TABLE_SCHEMA = DATABASE() AND "+where, args...).Scan(&n).Error
	return n > 0, err
}

// checkMessageTable 在 AutoMigrate 之前检查消息表，避免为缺少 payload 的旧表补一个空列而丢失消息体
func checkMessageTable(db interfaces.DB) error {
	messages := messagerepo.MessagePO{}.TableName()
	exists, err := hasTable(db, messages)
	if err != nil || !exists {
		return err
	}
	ok, err := hasColumn(db, messages, bodyColumnName)
	if err == nil && !ok {
		err = fmt.Errorf("%s 缺少 %s 列：不是当前版本的表结构", messages, bodyColumnName)
	}
	return err
}

// ensureRejectColumn 在消息表缺少 addRejectColumn 的列时补上
func ensureRejectColumn(db interfaces.DB) error {
	messages := messagerepo.MessagePO{}.TableName()
	ok, err := hasColumn(db, messages, legacyBodyColumn)
	if err != nil || ok {
		return err
	}
	if err := db.Exec("ALTER TABLE `" + messages + "` " + addRejectColumn).Error; err != nil {
		// 多个实例同时初始化时可能已由其他实例添加
		if ok, checkErr := hasColumn(db, messages, legacyBodyColumn); checkErr != nil || !ok {
			return err
		}
	}
	return nil
}
