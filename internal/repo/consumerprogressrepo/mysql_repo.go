package consumerprogressrepo

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/topic"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/repo/heartbeatrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

type mysqlRepo struct {
	db interfaces.DB
}

// New 创建 MySQL 实现的消费进度仓储
func New(db interfaces.DB) consumerprogress.Repo {
	return &mysqlRepo{db: db}
}

func (r *mysqlRepo) GetCommittedOffsets(ctx context.Context, groupID string, partitions []types.PartitionInfo) (progress []*consumerprogress.Progress, serverID string, err error) {
	for chunk := range slices.Chunk(partitions, commitChunkSize) {
		rows, id, err := r.read(ctx, groupID, chunk, false)
		if err != nil {
			return nil, "", err
		}
		if serverID != "" && id != serverID { // 切换期间，连接池中可能同时有新旧实例的连接
			return nil, "", errors.New("database server changed while reading consumer progress")
		}
		progress, serverID = append(progress, rows...), id
	}
	return progress, serverID, nil
}

// read 同 GetCommittedOffsets，用一条语句读取，没有进度时也返回所在的实例。lock 为 true 时等待并锁住这些分区
func (r *mysqlRepo) read(ctx context.Context, groupID string, partitions []types.PartitionInfo, lock bool) ([]*consumerprogress.Progress, string, error) {
	columns := []string{
		"`group_id`", "`topic`", "`partition`", "`last_consumed_seq`", "`subscription_registered_at`",
		"`subscription_start_watermark`", "`generation_id`", "`last_delivery`", "`metadata`", "`updated_at`",
	}
	args := make([]any, 0, len(partitions)*3)
	for _, p := range partitions {
		args = append(args, groupID, p.Topic, p.Partition)
	}
	bad := interfaces.BadSession
	if lock { // 加锁读取的总是已提交的最新值
		bad = "FALSE"
	}
	query := "SELECT " + strings.Join(columns, ", ") + ", TRUE AS `found`, @@server_uuid AS `server_id`, " + bad + " AS `bad` FROM " + ProgressPO{}.TableName() + " WHERE (`group_id`, `topic`, `partition`)"
	if lock { // 须逐个分区读取：分区较多时，优化器会改为扫描整个索引，从而等待其他分区的锁
		query = strings.Repeat("("+query+" = (?, ?, ?) FOR UPDATE) UNION ALL ", len(partitions))
	} else {
		query = "(" + query + " IN (" + strings.TrimSuffix(strings.Repeat("(?, ?, ?), ", len(partitions)), ", ") + ")) UNION ALL "
	}
	var rows []struct {
		ProgressPO
		Found    bool   `gorm:"column:found"`
		ServerID string `gorm:"column:server_id"`
		Bad      bool   `gorm:"column:bad"`
	}
	query += "(SELECT " + strings.Repeat("NULL, ", len(columns)) + "FALSE, @@server_uuid, " + bad + ")" + interfaces.NoSelectLimit
	db := r.db.WithContext(ctx)
	err := interfaces.RetryBadSession(db, func() error {
		rows = nil
		err := db.Raw(query, args...).Scan(&rows).Error
		if err == nil && len(rows) > 0 && rows[0].Bad {
			err = interfaces.ErrBadSession
		}
		return err
	})
	if err != nil {
		return nil, "", err
	}
	// 数据库比较 Topic 时不区分大小写；统一为请求的名称，否则调用方会当作没有进度。
	// 名称与请求完全相同的除外：区分大小写的库中，可能同时有仅大小写不同的 Topic
	exact, folded := make(map[string]bool), make(map[string]string)
	for _, p := range partitions {
		exact[p.Topic] = true
		folded[utils.FoldCase(p.Topic)] = p.Topic
	}
	var serverID string
	progress := make([]*consumerprogress.Progress, 0, len(rows))
	for i := range rows {
		serverID = rows[i].ServerID
		if !rows[i].Found { // 只含实例标识的一行
			continue
		}
		name := rows[i].Topic
		if requested, ok := folded[utils.FoldCase(name)]; ok && !exact[name] {
			rows[i].Topic = requested
		}
		progress = append(progress, ToDomain(&rows[i].ProgressPO))
	}
	return progress, serverID, nil
}

func (r *mysqlRepo) CommitOffset(ctx context.Context, groupID string, generationID uint, p types.PartitionInfo, lastConsumedSeq int64) error {
	return r.BatchCommitOffsets(ctx, groupID, generationID, map[types.PartitionInfo]int64{p: lastConsumedSeq})
}

func (r *mysqlRepo) BatchCommitOffsets(ctx context.Context, groupID string, generationID uint, consumedIDs map[types.PartitionInfo]int64) error {
	return r.commitMissing(ctx, groupID, generationID, lo.MapValues(consumedIDs, func(seq int64, _ types.PartitionInfo) consumerprogress.Offset {
		return consumerprogress.Offset{Seq: seq}
	}))
}

// commitMissing 写入尚无进度的分区。已有进度时按 BatchCommitOffsets 处理，此时不知道是否有其他投递写入过，因此不记录标识
func (r *mysqlRepo) commitMissing(ctx context.Context, groupID string, generationID uint, offsets map[types.PartitionInfo]consumerprogress.Offset) error {
	if len(offsets) == 0 {
		return nil
	}
	now := time.Now()
	// 进度只进不退：旧代际的写入被忽略，同代际或新代际写入更小的 seq 时保留原进度。
	// 赋值按顺序生效，generation_id 与 last_consumed_seq 参与其他列的判断，必须在它们之后更新
	const updates = "`last_delivery` = IF(VALUES(`generation_id`) >= `generation_id` AND VALUES(`last_consumed_seq`) > `last_consumed_seq`, 0, `last_delivery`)," +
		" `last_consumed_seq` = IF(VALUES(`generation_id`) >= `generation_id`, GREATEST(VALUES(`last_consumed_seq`), `last_consumed_seq`), `last_consumed_seq`)," +
		" `updated_at` = IF(VALUES(`generation_id`) >= `generation_id`, VALUES(`updated_at`), `updated_at`)," +
		" `generation_id` = GREATEST(VALUES(`generation_id`), `generation_id`)"
	return r.upsert(ctx, "`group_id`, `topic`, `partition`, `last_consumed_seq`, `last_delivery`, `generation_id`, `updated_at`", updates, sortedPartitions(offsets), func(p types.PartitionInfo) []any {
		return []any{groupID, p.Topic, p.Partition, offsets[p].Seq, offsets[p].ID, generationID, now}
	})
}

func (r *mysqlRepo) Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset, wait bool) (consumerprogress.Skipped, error) {
	skipped, missing, err := r.commit(ctx, groupID, generationID, serverID, offsets, wait)
	if err != nil || len(missing) == 0 {
		return skipped, err
	}
	if !wait {
		return skipped, r.commitMissing(ctx, groupID, generationID, missing)
	}
	// 其他事务可能刚刚插入了这些行，因此先补上行，再同样核对
	err = r.upsert(ctx, "`group_id`, `topic`, `partition`, `last_consumed_seq`, `last_delivery`, `generation_id`, `updated_at`", "`group_id` = `group_id`", sortedPartitions(missing), func(p types.PartitionInfo) []any {
		return []any{groupID, p.Topic, p.Partition, missing[p].Known, missing[p].ID, generationID, time.Now()}
	})
	if err != nil {
		return skipped, err
	}
	again, missing, err := r.commit(ctx, groupID, generationID, serverID, missing, wait)
	maps.Copy(skipped.Stale, again.Stale)
	maps.Copy(skipped.Advanced, again.Advanced)
	maps.Copy(skipped.Repeated, again.Repeated)
	maps.Copy(skipped.Undone, again.Undone)
	for p := range missing { // 行存在，但名称不完全相同：Topic 已用只差重音、尾部空格的名称重建，而消费者尚未得知
		skipped.Stale[p] = true
	}
	return skipped, err
}

// commit 写入已有进度的分区，并返回没有进度的
func (r *mysqlRepo) commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset, wait bool) (consumerprogress.Skipped, map[types.PartitionInfo]consumerprogress.Offset, error) {
	table := ProgressPO{}.TableName()
	db := r.db.WithContext(ctx)
	// NO_MERGE 避免只有一个分区时派生表并入外层，SKIP LOCKED 随之失效
	lock, hints := " FOR UPDATE SKIP LOCKED)", interfaces.LockWaitHint(ctx, "NO_MERGE(`free`)")
	if wait {
		lock, hints = " FOR UPDATE)", " /*+ NO_MERGE(`free`) */ "
	}
	const untouched = "(`last_consumed_seq` <= ? OR `last_delivery` = ?)" // 见 consumerprogress.Delivery.Untouched
	skipped := consumerprogress.Skipped{
		Locked: make(map[types.PartitionInfo]bool), Stale: make(map[types.PartitionInfo]bool),
		Advanced: make(map[types.PartitionInfo]bool), Repeated: make(map[types.PartitionInfo]bool), Undone: make(map[types.PartitionInfo]bool),
	}
	missing := make(map[types.PartitionInfo]consumerprogress.Offset)
	// 事务中已知投递的由标识判断，不看代际：等待行锁期间代际可能已增加，而分区没有移走，同一次投递中较晚的一批已用新的代际提交
	generationMatters := func(o consumerprogress.Offset) bool { return !wait || o.ID == 0 }
	// check 读取 partitions 的进度，判断能否写入，不能的记入 skipped，不需要写入的见 Offset.Covered。before 表示在写入之前
	check := func(partitions []types.PartitionInfo, before bool) (covered map[types.PartitionInfo]bool, err error) {
		rows, id, err := r.read(ctx, groupID, partitions, wait) // 在事务中须加锁读取：事务的快照可能早于数据库中的进度
		if err != nil {
			return nil, err
		}
		progress := lo.SliceToMap(rows, func(c *consumerprogress.Progress) (types.PartitionInfo, *consumerprogress.Progress) {
			return c.PartitionInfo(), c
		})
		covered = make(map[types.PartitionInfo]bool)
		for _, p := range partitions {
			o, c := offsets[p], progress[p]
			switch {
			case c != nil && before && o.Repeated(c):
				skipped.Repeated[p] = true
			case c != nil && wait && o.Covered(c, id == serverID):
				covered[p] = true
			case id != serverID: // 写明实例：连接被代理分发到多个实例时，会一直如此
				return nil, fmt.Errorf("%w: connected to server %s instead of %s", consumerprogress.ErrLost, id, serverID)
			case c == nil:
				if !before {
					missing[p] = o
				}
			case generationMatters(o) && c.GenerationID > generationID:
				skipped.Stale[p] = true
			case c.LastConsumedSeq < o.Known:
				return nil, fmt.Errorf("%w: progress of %s-%d went back from %d to %d", consumerprogress.ErrLost, p.Topic, p.Partition, o.Known, c.LastConsumedSeq)
			case wait && (!o.Untouched(c) || before && o.Handled(c)):
				skipped.Advanced[p] = true
			case c.LastConsumedSeq < lowest(o, wait), wait && !before && c.LastConsumedSeq < o.Seq:
				skipped.Undone[p] = true
			case !before && c.LastConsumedSeq < o.Seq:
				skipped.Locked[p] = true
			}
		}
		return covered, nil
	}
	for chunk := range slices.Chunk(sortedPartitions(offsets), commitChunkSize) {
		// 是否由其他投递处理过、上一个事务是否已提交，写入之后就无从区分；也不能由影响的行数推断，内容没有改变的行不计入。
		// 因此须先锁住并读取。锁住全部分区，使加锁的顺序与写入时一致，否则可能死锁
		if wait && lo.SomeBy(chunk, func(p types.PartitionInfo) bool {
			return offsets[p].Retry || len(offsets[p].Others) > 0
		}) {
			covered, err := check(chunk, true)
			if err != nil {
				return skipped, nil, err
			}
			if len(skipped.Stale)+len(skipped.Advanced)+len(skipped.Repeated)+len(skipped.Undone) > 0 {
				return skipped, nil, nil
			}
			if chunk = lo.Reject(chunk, func(p types.PartitionInfo, _ int) bool { return covered[p] }); len(chunk) == 0 {
				continue
			}
		}
		selects := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*12+3)
		for i, p := range chunk {
			// 不在事务中时照常写入，但清除标识：否则之后在事务中提交时，会把其他投递处理过的当作自己的。
			// 没有推进进度的不改变标识：否则同一次投递中较早的消息较晚提交时会被拒绝，却不会再投递
			o := offsets[p]
			selects[i] = "(SELECT `group_id`, `topic`, `partition`, GREATEST(`last_consumed_seq`, ?) AS `seq`," +
				" IF(? > `last_consumed_seq`, IF(" + untouched + ", ?, 0), `last_delivery`) AS `delivery` FROM " + table +
				" WHERE `group_id` = ? AND `topic` = ? AND `partition` = ? AND `last_consumed_seq` >= ?"
			args = append(args, o.Seq, o.Seq, o.Base, o.ID, o.ID, groupID, p.Topic, p.Partition, lowest(o, wait))
			if generationMatters(o) {
				selects[i] += " AND `generation_id` <= ?"
				args = append(args, generationID)
			}
			if wait {
				selects[i] += " AND " + untouched
				args = append(args, o.Base, o.ID)
			}
			selects[i] += lock
		}
		// STRAIGHT_JOIN 与 FORCE INDEX 避免表只有几行时优化器先扫描全表，锁住所有分区
		result := db.Exec("UPDATE"+hints+"("+strings.Join(selects, " UNION ALL ")+") AS `free`"+
			" STRAIGHT_JOIN "+table+" AS `p` FORCE INDEX (PRIMARY)"+
			" ON `p`.`group_id` = `free`.`group_id` AND `p`.`topic` = `free`.`topic` AND `p`.`partition` = `free`.`partition`"+
			" SET `p`.`last_consumed_seq` = `free`.`seq`, `p`.`last_delivery` = `free`.`delivery`, `p`.`generation_id` = GREATEST(`p`.`generation_id`, ?), `p`.`updated_at` = ?"+
			" WHERE @@server_uuid = ?", append(args, generationID, time.Now(), serverID)...)
		if result.Error != nil {
			return skipped, nil, result.Error
		}
		if result.RowsAffected == int64(len(chunk)) {
			continue
		}
		// 有分区没有写入：实例已变化、进度已回退、见 consumerprogress.Skipped 或进度被删除；内容没有改变的也不计入
		if _, err := check(chunk, false); err != nil {
			return skipped, nil, err
		}
	}
	return skipped, missing, nil
}

// lowest 数据库中的位置小于它时不能写入
func lowest(o consumerprogress.Offset, wait bool) int64 {
	if wait && o.Floor > 0 {
		return max(o.Known, o.Floor)
	}
	return o.Known
}

const commitChunkSize = 500 // 单条语句读写的分区数

// upsert 每条语句写入多个分区的进度并自动提交，锁不跨越网络往返：
// 若在多语句事务中途主机断电，进度行会一直被锁住，接手的消费者无法提交。
func (r *mysqlRepo) upsert(ctx context.Context, columns, updates string, partitions []types.PartitionInfo, row func(types.PartitionInfo) []any) error {
	for chunk := range slices.Chunk(partitions, commitChunkSize) {
		values := make([]string, len(chunk))
		var args []any
		for i, p := range chunk {
			rowArgs := row(p)
			values[i] = "(" + strings.TrimSuffix(strings.Repeat("?, ", len(rowArgs)), ", ") + ")"
			args = append(args, rowArgs...)
		}
		sql := "INSERT INTO " + ProgressPO{}.TableName() + " (" + columns + ") VALUES " + strings.Join(values, ", ") + " ON DUPLICATE KEY UPDATE " + updates
		if err := r.db.WithContext(ctx).Exec(sql, args...).Error; err != nil {
			return err
		}
	}
	return nil
}

const groupChunkSize = 100 // 单条语句写入的消费组数

// groupsOf 返回有该 Topic 进度的消费组，excluded 除外。
//
// 按 Topic 更新或删除进度时，须先用它查出消费组，再按主键写入：没有以 topic 开头的索引，REPEATABLE READ 下直接按 Topic 写入
// 会扫描并锁住所有消费组的进度，它们直到事务结束都无法提交
//
// Limit 使会话的 sql_select_limit 不起作用：漏掉的消费组没有补全进度，latest 策略下会跳过重建后的消息
func groupsOf(db *gorm.DB, topicName string, excluded []string) ([]string, error) {
	query := db.Model(&ProgressPO{}).Where("`topic` = ?", topicName)
	if len(excluded) > 0 {
		query = query.Where("`group_id` NOT IN ?", excluded)
	}
	var groups []string
	err := query.Distinct("group_id").Order("group_id").Limit(math.MaxInt).Pluck("group_id", &groups).Error
	return groups, err
}

// DeleteTopic 删除各消费组在该 Topic 的进度，excluded 除外
func DeleteTopic(db *gorm.DB, topicName string, excluded []string) error {
	groups, err := groupsOf(db, topicName, excluded)
	if err != nil {
		return err
	}
	for ids := range slices.Chunk(groups, groupChunkSize) {
		if err := interfaces.DeleteUsing(db, ProgressPO{}.TableName(), "PRIMARY", "`group_id` IN ? AND `topic` = ?", ids, topicName); err != nil {
			return err
		}
	}
	return nil
}

// FillPartitions 使删除 Topic 时保留的进度适用于即将重建的 Topic，在写入 Topic 之前调用。
//
//   - 名称统一为新的写法：可能与原来只差大小写、重音或尾部空格，数据库视为同一行，代码中却对应不上，消费者会一直当作没有进度
//   - 补全各分区的进度：否则 latest 策略的消费组会跳过新增分区中、分到该分区之前的消息
func FillPartitions(db *gorm.DB, topicName string, partitionCount uint) error {
	table := ProgressPO{}.TableName()
	groups, err := groupsOf(db, topicName, nil)
	if err != nil {
		return err
	}
	for ids := range slices.Chunk(groups, groupChunkSize) {
		if err := db.Exec("UPDATE "+table+" FORCE INDEX (PRIMARY) SET `topic` = ? WHERE `group_id` IN ? AND `topic` = ?", topicName, ids, topicName).Error; err != nil {
			return err
		}
	}
	for _, group := range groups {
		for partitions := range slices.Chunk(lo.Range(int(partitionCount)), 1000) {
			// 消费组可能刚被删除，不能重新写入它的进度。READ COMMITTED 下须用 FOR SHARE 才会等待正在进行的删除
			err := db.Exec("INSERT IGNORE INTO "+table+" (`group_id`, `topic`, `partition`, `subscription_start_watermark`, `generation_id`)"+
				" SELECT ?, ?, n, 0, 0 FROM JSON_TABLE(?, '$[*]' COLUMNS (n INT UNSIGNED PATH '$')) AS partitions"+
				" WHERE EXISTS (SELECT 1 FROM "+table+" FORCE INDEX (PRIMARY) WHERE `group_id` = ? AND `topic` = ? FOR SHARE)",
				group, topicName, datatypes.NewJSONSlice(partitions), group, topicName).Error
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// sortedPartitions 固定加锁顺序，避免并发写入互相死锁
func sortedPartitions[V any](m map[types.PartitionInfo]V) []types.PartitionInfo {
	return slices.SortedFunc(maps.Keys(m), func(a, b types.PartitionInfo) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
}

func (r *mysqlRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	if len(progressWithWatermarks) == 0 {
		return nil
	}
	now := time.Now()
	return r.upsert(ctx, "`group_id`, `topic`, `partition`, `last_consumed_seq`, `subscription_registered_at`, `subscription_start_watermark`, `generation_id`, `updated_at`",
		"`last_consumed_seq` = `last_consumed_seq`", // 已有进度时不改变
		sortedPartitions(progressWithWatermarks), func(p types.PartitionInfo) []any {
			progress := progressWithWatermarks[p]
			return []any{groupID, p.Topic, p.Partition, progress.LastConsumedSeq, now, progress.SubscriptionStartWatermark, generationID, now}
		})
}

func (r *mysqlRepo) CommitWithSubscriptionRegistration(ctx context.Context, groupID string, generationID uint, p types.PartitionInfo, lastConsumedSeq, subscriptionStartWatermark int64) error {
	return r.BatchCommitOffsetsWithWatermark(ctx, groupID, generationID, map[types.PartitionInfo]consumerprogress.ProgressWithWatermark{
		p: {LastConsumedSeq: lastConsumedSeq, SubscriptionStartWatermark: subscriptionStartWatermark},
	})
}

func (r *mysqlRepo) GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (watermarks map[types.PartitionInfo]int64, serverID string, err error) {
	var members []heartbeatrepo.HeartbeatPO
	var rows []ProgressPO
	// 读取有误会使尚未消费的消息被清理，因此不受会话设置影响，见 interfaces.BadSession
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw("SELECT @@server_uuid").Scan(&serverID).Error; err != nil {
			return err
		}
		online := tx.Model(&heartbeatrepo.HeartbeatPO{}).Where("`offline` = FALSE")
		if err := online.Session(&gorm.Session{}).Select("group_id", "subscribed_topics").Limit(math.MaxInt).Find(&members).Error; err != nil {
			return err
		}
		return tx.Select("group_id", "topic", "`partition`", "last_consumed_seq").
			Where("`group_id` IN (?)", online.Session(&gorm.Session{}).Select("group_id")).Limit(math.MaxInt).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, "", err
	}

	// 数据库比较消费组与 Topic 时不区分大小写，此处保持一致
	type key struct {
		group, topic string
		partition    uint
	}
	progress := make(map[key]int64, len(rows))
	for _, p := range rows {
		k := key{utils.FoldCase(p.GroupID), utils.FoldCase(p.Topic), p.Partition}
		if seq, ok := progress[k]; !ok || p.LastConsumedSeq < seq { // 区分大小写的库中可能重复，取较低的
			progress[k] = p.LastConsumedSeq
		}
	}
	subscribers := make(map[string]map[string]bool) // Topic -> 消费组
	for _, m := range members {
		for _, name := range m.SubscribedTopics {
			name = utils.FoldCase(name)
			if subscribers[name] == nil {
				subscribers[name] = make(map[string]bool)
			}
			subscribers[name][utils.FoldCase(m.GroupID)] = true
		}
	}

	watermarks = make(map[types.PartitionInfo]int64)
	for _, t := range topics {
		name := utils.FoldCase(t.Name)
		for group := range subscribers[name] {
			for i := range t.PartitionCount {
				seq, ok := progress[key{group, name, i}]
				if !ok {
					seq = -1
				}
				p := types.PartitionInfo{Topic: t.Name, Partition: i}
				if low, ok := watermarks[p]; !ok || seq < low {
					watermarks[p] = seq
				}
			}
		}
	}
	return watermarks, serverID, nil
}

func (r *mysqlRepo) DeleteByGroup(ctx context.Context, groupID string) error {
	return interfaces.DeleteUsing(r.db.WithContext(ctx), ProgressPO{}.TableName(), "PRIMARY", "`group_id` = ?", groupID)
}

func (r *mysqlRepo) DeleteByGroupTopicPartition(ctx context.Context, groupID string, topic string, partition uint) error {
	return r.db.WithContext(ctx).
		Where("`group_id` = ? AND `topic` = ? AND `partition` = ?", groupID, topic, partition).
		Delete(&ProgressPO{}).Error
}

// 编译时接口实现检查
var _ consumerprogress.Repo = (*mysqlRepo)(nil)
