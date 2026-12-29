package consumerprogressrepo

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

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
		rows, id, err := r.read(ctx, groupID, chunk)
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

// read 同 GetCommittedOffsets，用一条语句读取，没有进度时也返回所在的实例
func (r *mysqlRepo) read(ctx context.Context, groupID string, partitions []types.PartitionInfo) ([]*consumerprogress.Progress, string, error) {
	columns := []string{
		"`group_id`", "`topic`", "`partition`", "`last_consumed_seq`", "`subscription_registered_at`",
		"`subscription_start_watermark`", "`generation_id`", "`metadata`", "`updated_at`",
	}
	args := make([]any, 0, len(partitions)*3)
	for _, p := range partitions {
		args = append(args, groupID, p.Topic, p.Partition)
	}
	var rows []struct {
		ProgressPO
		Found    bool   `gorm:"column:found"`
		ServerID string `gorm:"column:server_id"`
	}
	err := r.db.WithContext(ctx).Raw("(SELECT "+strings.Join(columns, ", ")+", TRUE AS `found`, @@server_uuid AS `server_id` FROM "+ProgressPO{}.TableName()+
		" WHERE (`group_id`, `topic`, `partition`) IN ("+strings.TrimSuffix(strings.Repeat("(?, ?, ?), ", len(partitions)), ", ")+"))"+
		" UNION ALL (SELECT "+strings.Repeat("NULL, ", len(columns))+"FALSE, @@server_uuid)", args...).Scan(&rows).Error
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

func (r *mysqlRepo) Commit(ctx context.Context, groupID string, generationID uint, serverID string, offsets map[types.PartitionInfo]consumerprogress.Offset) (stale []types.PartitionInfo, err error) {
	c := &consumerprogress.GroupCommit{GroupID: groupID, GenerationID: generationID, Offsets: offsets}
	r.CommitGroups(ctx, serverID, []*consumerprogress.GroupCommit{c})
	return c.Stale, c.Err
}

func (r *mysqlRepo) CommitGroups(ctx context.Context, serverID string, commits []*consumerprogress.GroupCommit) {
	accepted, err := r.write(ctx, serverID, commits)
	for _, c := range commits {
		if c.Stale, c.Err = nil, err; err == nil && !accepted {
			c.Stale, c.Err = r.verify(ctx, serverID, c)
		}
	}
}

// write 写入各消费组的进度。accepted 为 false 时可能有没有生效的，须逐个核对
func (r *mysqlRepo) write(ctx context.Context, serverID string, commits []*consumerprogress.GroupCommit) (accepted bool, err error) {
	type row struct {
		types.PartitionInfo
		commit *consumerprogress.GroupCommit
	}
	var rows []row
	for _, c := range commits {
		for p := range c.Offsets {
			rows = append(rows, row{p, c})
		}
	}
	slices.SortFunc(rows, func(a, b row) int { // 固定加锁顺序，避免并发写入互相死锁
		return cmp.Or(cmp.Compare(a.commit.GroupID, b.commit.GroupID), cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})

	// 进度只进不退；旧代际的写入与已知进度已回退的不生效。赋值按顺序生效，generation_id 参与其他列的判断，须最后更新
	const valid = "`generation_id` <= `new_generation` AND `last_consumed_seq` >= `known`"
	accepted = true
	for chunk := range slices.Chunk(rows, commitChunkSize) {
		selects := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*6+1)
		for i, row := range chunk {
			offset := row.commit.Offsets[row.PartitionInfo]
			selects[i] = "SELECT ? AS `group_id`, ? AS `topic`, ? AS `partition`, ? AS `new_seq`, ? AS `known`, ? AS `new_generation`"
			args = append(args, row.commit.GroupID, row.Topic, row.Partition, offset.Seq, offset.Known, row.commit.GenerationID)
		}
		// 单条语句自动提交，锁不跨越网络往返：否则中途主机断电会使进度行一直被锁住，接手的消费者无法提交
		result := r.db.WithContext(ctx).Exec("INSERT"+interfaces.LockWaitHint(ctx)+" INTO "+ProgressPO{}.TableName()+
			" (`group_id`, `topic`, `partition`, `last_consumed_seq`, `generation_id`, `updated_at`)"+
			" SELECT `group_id`, `topic`, `partition`, `new_seq`, `new_generation`, NOW(3) FROM ("+strings.Join(selects, " UNION ALL ")+") AS v"+
			" WHERE ? IN ('', @@server_uuid)"+
			" ON DUPLICATE KEY UPDATE `last_consumed_seq` = IF("+valid+", GREATEST(`last_consumed_seq`, `new_seq`), `last_consumed_seq`),"+
			" `updated_at` = IF("+valid+", NOW(3), `updated_at`), `generation_id` = IF("+valid+", `new_generation`, `generation_id`)",
			append(args, serverID)...)
		if result.Error != nil {
			return false, result.Error
		}
		// 每个更新的行计为 2，新增的为 1，没有改变的为 0 或 1（clientFoundRows）
		accepted = accepted && result.RowsAffected == int64(2*len(chunk))
	}
	return accepted, nil
}

// verify 读取进度，核对 c 是否已经生效
func (r *mysqlRepo) verify(ctx context.Context, serverID string, c *consumerprogress.GroupCommit) (stale []types.PartitionInfo, err error) {
	for chunk := range slices.Chunk(sortedPartitions(c.Offsets), commitChunkSize) {
		rows, id, err := r.read(ctx, c.GroupID, chunk)
		if err != nil {
			return nil, err
		}
		if serverID != "" && id != serverID { // 写明实例：连接被代理分发到多个实例时，会一直如此
			return nil, fmt.Errorf("%w: connected to server %s instead of %s", consumerprogress.ErrLost, id, serverID)
		}
		progress := lo.KeyBy(rows, (*consumerprogress.Progress).PartitionInfo)
		for _, p := range chunk {
			// 读不到的：Topic 已用只差重音、尾部空格的名称重建，而消费者尚未得知
			if current := progress[p]; current == nil || current.GenerationID > c.GenerationID {
				stale = append(stale, p)
			} else if current.LastConsumedSeq < c.Offsets[p].Seq {
				return nil, fmt.Errorf("%w: progress of %s-%d went back to %d", consumerprogress.ErrLost, p.Topic, p.Partition, current.LastConsumedSeq)
			}
		}
	}
	return stale, nil
}

const commitChunkSize = 500 // 单条语句读写的分区数

const groupChunkSize = 100 // 单条语句写入的消费组数

// groupsOf 返回有该 Topic 进度的消费组，excluded 除外。
//
// 按 Topic 更新或删除进度时，须先用它查出消费组，再按主键写入：没有以 topic 开头的索引，REPEATABLE READ 下直接按 Topic 写入
// 会扫描并锁住所有消费组的进度，它们直到事务结束都无法提交
func groupsOf(db *gorm.DB, topicName string, excluded []string) ([]string, error) {
	query := db.Model(&ProgressPO{}).Where("`topic` = ?", topicName)
	if len(excluded) > 0 {
		query = query.Where("`group_id` NOT IN ?", excluded)
	}
	var groups []string
	err := query.Distinct("group_id").Order("group_id").Pluck("group_id", &groups).Error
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

// sortedPartitions 固定加锁顺序，同 write
func sortedPartitions[V any](m map[types.PartitionInfo]V) []types.PartitionInfo {
	return slices.SortedFunc(maps.Keys(m), func(a, b types.PartitionInfo) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
}

func (r *mysqlRepo) BatchCommitOffsetsWithWatermark(ctx context.Context, groupID string, generationID uint, progressWithWatermarks map[types.PartitionInfo]consumerprogress.ProgressWithWatermark) error {
	for chunk := range slices.Chunk(sortedPartitions(progressWithWatermarks), commitChunkSize) {
		args := make([]any, 0, len(chunk)*6)
		for _, p := range chunk {
			progress := progressWithWatermarks[p]
			args = append(args, groupID, p.Topic, p.Partition, progress.LastConsumedSeq, progress.SubscriptionStartWatermark, generationID)
		}
		err := r.db.WithContext(ctx).Exec("INSERT INTO "+ProgressPO{}.TableName()+
			" (`group_id`, `topic`, `partition`, `last_consumed_seq`, `subscription_start_watermark`, `generation_id`)"+
			" VALUES "+strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?, ?), ", len(chunk)), ", ")+
			" ON DUPLICATE KEY UPDATE `last_consumed_seq` = `last_consumed_seq`", args...).Error // 已有进度时不改变
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *mysqlRepo) GetLowWatermarks(ctx context.Context, topics []*topic.Topic) (watermarks map[types.PartitionInfo]int64, serverID string, err error) {
	var members []heartbeatrepo.HeartbeatPO
	var rows []ProgressPO
	// 读取有误会使尚未消费的消息被清理，因此使用不受会话设置影响的事务
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw("SELECT @@server_uuid").Scan(&serverID).Error; err != nil {
			return err
		}
		online := tx.Model(&heartbeatrepo.HeartbeatPO{}).Where("`offline` = FALSE")
		if err := online.Session(&gorm.Session{}).Select("group_id", "subscribed_topics").Find(&members).Error; err != nil {
			return err
		}
		return tx.Select("group_id", "topic", "`partition`", "last_consumed_seq").
			Where("`group_id` IN (?)", online.Session(&gorm.Session{}).Select("group_id")).Find(&rows).Error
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
