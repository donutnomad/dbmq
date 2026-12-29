package inboxrepo

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/inbox"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"gorm.io/gorm"
)

const (
	maxRelayBytes   = 8 << 20 // 一次转发的消息体总字节数，超出时至少转发一条
	deleteChunkSize = 1000    // 一次删除的行数
)

type mysqlRepo struct {
	db interfaces.DB
	// 各 Topic 下一条没有 Key 的消息的轮询位置，仅由 Relay 访问
	roundRobin map[string]uint
}

// New 创建 MySQL 实现的收件箱仓储
func New(db interfaces.DB) inbox.Repo {
	return &mysqlRepo{db: db, roundRobin: make(map[string]uint)}
}

// pendingRow 一条待转发的消息，不含消息体：消息体在数据库内复制，不经过本进程
type pendingRow struct {
	ID             int64     `gorm:"column:id"`
	Topic          string    `gorm:"column:topic"`
	MessageKey     string    `gorm:"column:message_key"`
	SizeBytes      int64     `gorm:"column:size_bytes"`
	CreatedAt      time.Time `gorm:"column:created_at"`
	PartitionCount uint      `gorm:"column:partition_count"`
	ServerID       string    `gorm:"column:server_id"` // 所在的数据库实例
	partition      uint
}

// errTaken 表示读到的消息已由其他实例转发，或随 Topic 删除，或所在的主库已切换
var errTaken = errors.New("inbox rows already taken")

// Relay 实现说明：
//
// 消费者只记录消费到的位置，因此后提交的消息必须得到更大的序号，否则会被越过而永远收不到。
// 自增 ID 在 INSERT 时分配，与提交顺序无关，不能作为消费位置；序号在转发时由计数行分配，
// 该行的锁持有到提交，因此序号的顺序就是提交的顺序，与由哪个实例转发无关。
//
// 须逐行标记是否已转发，不能只记录转发到的 ID：ID 更小但提交更晚的行会被永久越过。
//
// 同一个发送者先后写入 A、B 时，读到 B 的快照必然也能看到 A：A 要么一起转发，要么已经转发。
// 标记的行数与读到的不符时，说明其他实例已转发其中一部分，全部放弃并重新读取。
// 标记时还核对数据库实例：异步复制的主库切换后，新主库上同一 ID 可能是其他 Topic 的消息。
//
// 主机在事务中途断电时，锁由 interfaces.Plain 开启的事务限制在约 15 秒内释放，期间不能转发，不影响发送。
//
// 长时间未提交的写事务会使数据库无法清除已转发的旧索引条目，读取随其数量变慢（每 10 万条约 25 毫秒），由调用者降低频率
func (r *mysqlRepo) Relay(ctx context.Context, limit int) (n int, partitions []types.PartitionInfo, err error) {
	db := r.db.WithContext(ctx)
	var rows []pendingRow
	// Topic 不存在的行留在收件箱中，创建后即会转发。正常情况下不会出现：发送时已检查，删除 Topic 时一并删除
	err = db.Raw("SELECT STRAIGHT_JOIN i.`id`, t.`topic_name` AS topic, i.`message_key`, i.`size_bytes`, i.`created_at`, t.`partition_count`, @@server_uuid AS server_id FROM " + table + " i FORCE INDEX (`idx_pending`)" +
		" JOIN " + topicrepo.TopicPO{}.TableName() + " t ON t.`topic_name` = i.`topic` AND t.`partition_count` > 0 WHERE i.`pending` = 1 ORDER BY i.`id` LIMIT " + strconv.Itoa(limit)).Scan(&rows).Error
	if err != nil || len(rows) == 0 {
		return 0, nil, err
	}
	rows = takeWithin(rows, maxRelayBytes)
	r.route(rows)
	err = interfaces.RetryDeadlock(db, func() error {
		return db.Transaction(func(tx *gorm.DB) error { return move(tx, interfaces.LockWaitHint(ctx), rows) })
	})
	if errors.Is(err, errTaken) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, err
	}
	for _, row := range rows {
		p := types.PartitionInfo{Topic: row.Topic, Partition: row.partition}
		if len(partitions) == 0 || partitions[len(partitions)-1] != p {
			partitions = append(partitions, p)
		}
	}
	return len(rows), partitions, nil
}

// takeWithin 返回总大小不超过 budget 的前若干行，至少一行
func takeWithin(rows []pendingRow, budget int64) []pendingRow {
	for i, row := range rows {
		if budget -= row.SizeBytes; budget < 0 && i > 0 {
			return rows[:i]
		}
	}
	return rows
}

// route 为各行选择分区，并按分区排序，同一分区内保持写入顺序
func (r *mysqlRepo) route(rows []pendingRow) {
	for i := range rows {
		row := &rows[i]
		if row.MessageKey != "" {
			row.partition = hashPartition(row.MessageKey, row.PartitionCount)
		} else {
			row.partition = r.roundRobin[row.Topic] % row.PartitionCount
			r.roundRobin[row.Topic] = row.partition + 1
		}
	}
	slices.SortStableFunc(rows, func(a, b pendingRow) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.partition, b.partition))
	})
}

// hashPartition 使相同的 Key 总是进入同一分区。不能更换算法：升级前后同一个 Key 会进入不同的分区
func hashPartition(key string, partitionCount uint) uint {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return uint(h.Sum64() % uint64(partitionCount))
}

// move 在事务 tx 中把 rows 转发到消息表。rows 已按分区排序，消息的 ID 即为消费序号。
//
// 最先锁计数行：同时转发的实例在此排队，不会死锁；序号的顺序因此就是提交的顺序
func move(tx *gorm.DB, hint string, rows []pendingRow) error {
	base, err := allocate(tx, hint, len(rows))
	if err != nil {
		return err
	}
	var taken, messages, batches jsonRows
	for i := range rows {
		taken.add(rows[i].ID)
	}
	for start, end := 0, 0; start < len(rows); start = end {
		size, newest := int64(0), start
		for ; end < len(rows) && sameBatch(rows[start], rows[end], end-start, size); end++ {
			messages.add(base+int64(end), rows[end].ID, rows[end].partition, rows[end].Topic)
			size += rows[end].SizeBytes
			if rows[end].CreatedAt.After(rows[newest].CreatedAt) {
				newest = end
			}
		}
		batches.add(base+int64(start), base+int64(end)-1, size, base+int64(newest))
	}

	// 以 STRAIGHT_JOIN 按主键逐行访问：用 WHERE id IN (...) 时，优化器在表较小时会扫描全表，被其他未提交的发送阻塞
	marked, err := taken.exec(tx, "UPDATE "+hint, "`id` BIGINT PATH '$[0]'",
		" STRAIGHT_JOIN "+table+" i FORCE INDEX (PRIMARY) ON i.`id` = v.`id` SET i.`pending` = NULL WHERE i.`pending` = 1 AND @@server_uuid = '"+rows[0].ServerID+"'")
	if err != nil {
		return err
	}
	if marked != int64(len(rows)) {
		return errTaken
	}
	inserted, err := messages.exec(tx, "INSERT "+hint+" INTO "+messagerepo.MessagePO{}.TableName()+" (`id`, `topic`, `partition`, `message_key`, `headers`, `payload`, `created_at`)"+
		" SELECT v.`id`, v.`topic`, v.`partition`, i.`message_key`, i.`headers`, i.`payload`, i.`created_at` FROM ",
		"`id` BIGINT PATH '$[0]', `inbox_id` BIGINT PATH '$[1]', `partition` INT UNSIGNED PATH '$[2]', `topic` VARCHAR(255) PATH '$[3]'",
		" STRAIGHT_JOIN "+table+" i FORCE INDEX (PRIMARY) ON i.`id` = v.`inbox_id`")
	if err != nil {
		return err
	}
	// 批次的时间取其中最新的消息的，否则未过期的会随过期的一起清理：各生产者的时钟可能不同。
	// 从消息行复制，使两表的时间采用同一时区约定
	batched, err := batches.exec(tx, "INSERT "+hint+" INTO "+messagerepo.BatchPO{}.TableName()+" (`topic`, `partition`, `first_id`, `last_id`, `size_bytes`, `last_seq`, `created_at`)"+
		" SELECT m.`topic`, m.`partition`, v.`first_id`, v.`last_id`, v.`size_bytes`, v.`last_id`, m.`created_at` FROM ",
		"`first_id` BIGINT PATH '$[0]', `last_id` BIGINT PATH '$[1]', `size_bytes` BIGINT PATH '$[2]', `newest_id` BIGINT PATH '$[3]'",
		" STRAIGHT_JOIN "+messagerepo.MessagePO{}.TableName()+" m FORCE INDEX (PRIMARY) ON m.`id` = v.`newest_id`")
	if err != nil {
		return err
	}
	if inserted != int64(messages.n) || batched != int64(batches.n) {
		return fmt.Errorf("relayed %d of %d messages in %d of %d batches", inserted, messages.n, batched, batches.n)
	}
	return nil
}

// sameBatch 判断 row 能否加入以 first 开始、已有 n 条共 size 字节的批次。
//
// 批次的总大小超过 MaxFetchBytes 后另起一个：拉取时按批次的平均大小估计，大小悬殊的消息在同一批次中时会严重低估，网络慢时一直超时
func sameBatch(first, row pendingRow, n int, size int64) bool {
	return n == 0 || row.Topic == first.Topic && row.partition == first.partition && n < messagerepo.MaxBatchSize && size < messagerepo.MaxFetchBytes
}

var errNoSequenceCounter = errors.New("message sequence counter is not initialized, run AdminClient.InitDB first")

// nowUs 数据库当前时间（Unix 微秒）。不用 UNIX_TIMESTAMP(NOW(6))：会话时区实行夏令时的话，回拨后的一小时内结果会少一小时
const nowUs = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6))"

// allocate 锁住计数行直到事务结束，分配 n 个连续的序号，返回第一个。
//
// 起始序号不小于数据库当前时间：异步复制下主库故障切换会使计数器回退到尚未复制的位置，而运行中的消费者仍以切换前的序号为消费位置；
// 若重复使用这些序号，切换后写入的消息会被永久越过
func allocate(tx *gorm.DB, hint string, n int) (int64, error) {
	result := gorm.WithResult()
	err := tx.Clauses(result).Exec("UPDATE " + hint + messagerepo.SequencePO{}.TableName() +
		" SET `next_seq` = LAST_INSERT_ID(GREATEST(`next_seq`, " + nowUs + ")) + " + strconv.Itoa(n) + " WHERE `id` = 1").Error
	if err != nil {
		return 0, err
	}
	if result.RowsAffected == 0 {
		return 0, errNoSequenceCounter
	}
	return result.Result.LastInsertId()
}

// jsonRows 作为派生表 v 传给数据库的若干行
type jsonRows struct {
	json strings.Builder
	n    int
}

func (r *jsonRows) add(values ...any) {
	row, _ := json.Marshal(values) // 只有整数和字符串，不会失败
	if r.n++; r.n > 1 {
		r.json.WriteByte(',')
	}
	r.json.Write(row)
}

// exec 执行 before + v + after，返回修改的行数。以十六进制传递而不用占位符：默认的 DSN 下带参数的语句需要两次往返
func (r *jsonRows) exec(tx *gorm.DB, before, columns, after string) (int64, error) {
	result := tx.Exec(fmt.Sprintf("%sJSON_TABLE(_utf8mb4 X'%x', '$[*]' COLUMNS (%s)) v%s", before, "["+r.json.String()+"]", columns, after))
	return result.RowsAffected, result.Error
}

func (r *mysqlRepo) DeleteRelayed(ctx context.Context) error {
	db := r.db.WithContext(ctx)
	// 从上一页的末尾继续：有长事务期间，已删除的条目无法清除，每页都从头扫描会越删越慢
	for after := int64(0); ; {
		var ids []int64
		err := db.Raw("SELECT `id` FROM "+table+" FORCE INDEX (`idx_pending`) WHERE `pending` IS NULL AND `id` > ? ORDER BY `id` LIMIT ?", after, deleteChunkSize).Scan(&ids).Error
		if err != nil || len(ids) == 0 {
			return err
		}
		if err := interfaces.DeleteByIDs(db, table, ids, "d.`pending` IS NULL"); err != nil {
			return err
		}
		if len(ids) < deleteChunkSize {
			return nil
		}
		after = ids[len(ids)-1]
	}
}

// DeleteTopic 删除 Topic 待转发的消息，返回删除的数量。
//
// 在删除 Topic 的事务中调用时，该事务须为 READ COMMITTED，并已取得 Topic 行的排他锁，之后再删除消息表：
// 正在转发的消息已被锁住，此处会等到它提交，其后的查询才能看到它写入消息表的内容
func DeleteTopic(db *gorm.DB, topic string) (deleted int64, err error) {
	// 只处理此刻已有的，避免持续写入时永远删不完
	var maxID int64
	if err := db.Raw("SELECT COALESCE(MAX(`id`), 0) FROM " + table).Scan(&maxID).Error; err != nil {
		return 0, err
	}
	for after := int64(0); ; {
		var ids []int64
		err := db.Raw("SELECT `id` FROM "+table+" FORCE INDEX (`idx_pending`) WHERE `pending` = 1 AND `id` > ? AND `id` <= ? AND `topic` = ? ORDER BY `id` LIMIT ?", after, maxID, topic, deleteChunkSize).Scan(&ids).Error
		if err != nil || len(ids) == 0 {
			return deleted, err
		}
		if err := interfaces.DeleteByIDs(db, table, ids, "d.`topic` = ?", topic); err != nil {
			return deleted, err
		}
		deleted += int64(len(ids))
		after = ids[len(ids)-1]
	}
}

var _ inbox.Repo = (*mysqlRepo)(nil)
