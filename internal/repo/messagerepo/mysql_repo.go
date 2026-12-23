package messagerepo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/types"
	"gorm.io/gorm"
)

const (
	insertChunkSize = 100  // 单条 INSERT 的消息数
	batchChunkSize  = 500  // 单条 INSERT 的批次数
	idChunkSize     = 1000 // 单条 SQL 中 IN 列表的 ID 数
)

type mysqlRepo struct {
	db interfaces.DB
	// 服务端 auto_increment_increment 的缓存，见 CreateBatch
	idIncrement atomic.Int64
}

// New 创建 MySQL 实现的消息仓储
func New(db interfaces.DB) message.Repo {
	r := &mysqlRepo{db: db}
	r.idIncrement.Store(1)
	return r
}

var errIDIncrementChanged = errors.New("auto_increment_increment changed")

// CreateBatch 在同一事务中写入消息及其批次记录
//
// 消息按分区排序后写入：同一条 INSERT 分配的自增 ID 等间隔，排序后同分区的 ID 连续，可合并为一个批次。
// 批内 ID 由首个 ID 按 auto_increment_increment 推算（多主集群中该值不为 1），
// 推算错误会导致消息丢失，因此写批次时由数据库校验该值，不一致则回滚重试。
func (r *mysqlRepo) CreateBatch(ctx context.Context, messages []*message.Message) error {
	if len(messages) == 0 {
		return nil
	}
	ordered := slices.Clone(messages)
	slices.SortStableFunc(ordered, func(a, b *message.Message) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})

	db := r.db.WithContext(ctx)
	var pos []*MessagePO
	var err error
	for range 3 {
		pos = ToPOSlice(ordered)
		for _, po := range pos {
			po.Fix()
		}
		increment := r.idIncrement.Load()
		err = db.Transaction(func(tx *gorm.DB) error { return createWithBatches(tx, pos, increment) })
		if !errors.Is(err, errIDIncrementChanged) {
			break
		}
		var current int64
		if err := db.Raw("SELECT @@auto_increment_increment").Scan(&current).Error; err != nil {
			return err
		}
		r.idIncrement.Store(current)
	}
	if err != nil {
		return err
	}
	for i, po := range pos {
		ordered[i].ID = po.ID
	}
	return nil
}

func createWithBatches(tx *gorm.DB, pos []*MessagePO, increment int64) error {
	var batches []BatchPO
	for chunk := range slices.Chunk(pos, insertChunkSize) {
		if err := tx.Create(chunk).Error; err != nil {
			return err
		}
		firstID := chunk[0].ID
		for i, po := range chunk {
			po.ID = firstID + int64(i)*increment
			if n := len(batches); n > 0 {
				last := &batches[n-1]
				if last.LastID+1 == po.ID && last.Topic == po.Topic && last.Partition == po.Partition {
					last.LastID = po.ID
					last.SizeBytes += int64(len(po.Body))
					continue
				}
			}
			batches = append(batches, BatchPO{Topic: po.Topic, Partition: po.Partition, FirstID: po.ID, LastID: po.ID, SizeBytes: int64(len(po.Body))})
		}
	}
	for chunk := range slices.Chunk(batches, batchChunkSize) {
		result := tx.Exec(insertBatchesSQL(chunk, increment))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != int64(len(chunk)) {
			return errIDIncrementChanged
		}
	}
	return nil
}

// insertBatchesSQL 生成不带占位符的语句，走文本协议，比预处理语句少一次网络往返。
// 语句中只有整数；topic、created_at 从消息行复制，保证两表的时间采用同一时区约定。
// 自增步长不符或推算的 ID 不存在时，插入行数会少于批次数。
func insertBatchesSQL(batches []BatchPO, increment int64) string {
	var firstIDs, lastIDs, sizes strings.Builder
	for i, b := range batches {
		if i > 0 {
			lastIDs.WriteByte(',')
		}
		fmt.Fprintf(&firstIDs, " WHEN %d THEN %d", b.LastID, b.FirstID)
		fmt.Fprintf(&lastIDs, "%d", b.LastID)
		fmt.Fprintf(&sizes, " WHEN %d THEN %d", b.LastID, b.SizeBytes)
	}
	// FORCE INDEX 防止小表时退化为全表扫描而被其他未提交的写入阻塞
	return fmt.Sprintf("INSERT INTO "+BatchPO{}.TableName()+" (`topic`, `partition`, `first_id`, `last_id`, `size_bytes`, `created_at`)"+
		" SELECT `topic`, `partition`, CASE `id`%s END, `id`, CASE `id`%s END, `created_at` FROM "+MessagePO{}.TableName()+" FORCE INDEX (PRIMARY)"+
		" WHERE `id` IN (%s) AND @@auto_increment_increment = %d", firstIDs.String(), sizes.String(), lastIDs.String(), increment)
}

func (r *mysqlRepo) Fetch(ctx context.Context, topic string, partition uint, afterSeq int64, limit int) ([]*message.Message, error) {
	return r.FetchBatch(ctx, []message.FetchRequest{{Topic: topic, Partition: partition, AfterSeq: afterSeq, Limit: limit}})
}

type messageRef struct{ id, seq int64 }

func (r *mysqlRepo) FetchBatch(ctx context.Context, requests []message.FetchRequest) ([]*message.Message, error) {
	var ret []*message.Message
	for len(requests) > 0 {
		pages := make([][]messageRef, len(requests))
		var ids []int64
		for i, req := range requests {
			refs, err := r.nextRefs(ctx, req)
			if err != nil {
				return nil, err
			}
			pages[i] = refs
			for _, ref := range refs {
				ids = append(ids, ref.id)
			}
		}

		found, err := r.findByIDs(ctx, ids)
		if err != nil {
			return nil, err
		}

		// 消息可能已被清理或手工删除。若整页都不存在，继续读下一页，否则消费者会永远停在此处。
		var retry []message.FetchRequest
		for i, refs := range pages {
			n := 0
			for _, ref := range refs {
				if po := found[ref.id]; po != nil {
					m := ToDomain(po)
					m.Seq = ref.seq
					// 数据库按不区分大小写匹配 Topic；统一为请求的名称，保证确认时能对应到已分配的分区
					m.Topic = requests[i].Topic
					ret = append(ret, m)
					n++
				}
			}
			if req := requests[i]; n == 0 && len(refs) > 0 && len(refs) == req.Limit {
				req.AfterSeq = refs[len(refs)-1].seq
				retry = append(retry, req)
			}
		}
		requests = retry
	}
	return ret, nil
}

// nextRefs 返回分区中 AfterSeq 之后最多 Limit 条消息的位置，按 seq 升序
func (r *mysqlRepo) nextRefs(ctx context.Context, req message.FetchRequest) ([]messageRef, error) {
	var batches []BatchPO
	err := r.db.WithContext(ctx).
		Raw("SELECT `first_id`, `last_id`, `last_seq` FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
			" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ? ORDER BY `last_seq` ASC LIMIT ?",
			req.Topic, req.Partition, req.AfterSeq, req.Limit).
		Scan(&batches).Error
	if err != nil {
		return nil, err
	}
	var refs []messageRef
	for _, b := range batches {
		firstSeq := *b.LastSeq - (b.LastID - b.FirstID)
		for seq := max(firstSeq, req.AfterSeq+1); seq <= *b.LastSeq; seq++ {
			if len(refs) == req.Limit {
				return refs, nil
			}
			refs = append(refs, messageRef{id: b.LastID - (*b.LastSeq - seq), seq: seq})
		}
	}
	return refs, nil
}

func (r *mysqlRepo) HasNew(ctx context.Context, requests []message.FetchRequest) (bool, error) {
	if len(requests) == 0 {
		return false, nil
	}
	const exists = "EXISTS(SELECT 1 FROM mq_message_batches FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `partition` = ? AND "
	var conditions []string
	var args []any
	for _, req := range requests {
		conditions = append(conditions, exists+"`last_seq` > ?)", exists+"`last_seq` IS NULL)")
		args = append(args, req.Topic, req.Partition, req.AfterSeq, req.Topic, req.Partition)
	}
	var found bool
	err := r.db.WithContext(ctx).Raw("SELECT "+strings.Join(conditions, " OR "), args...).Scan(&found).Error
	return found, err
}

func (r *mysqlRepo) findByIDs(ctx context.Context, ids []int64) (map[int64]*MessagePO, error) {
	found := make(map[int64]*MessagePO, len(ids))
	for chunk := range slices.Chunk(ids, idChunkSize) {
		var messages []MessagePO
		if err := r.db.WithContext(ctx).Where("`id` IN ?", chunk).Find(&messages).Error; err != nil {
			return nil, err
		}
		for i := range messages {
			found[messages[i].ID] = &messages[i]
		}
	}
	return found, nil
}

func (r *mysqlRepo) GetLatestSeq(ctx context.Context, topic string, partition uint) (int64, error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	seqs, err := r.GetLatestSeqs(ctx, []types.PartitionInfo{p})
	return seqs[p], err
}

type topicPartitionOffset struct {
	Topic     string `gorm:"column:topic"`
	Partition uint   `gorm:"column:partition"`
	MaxSeq    int64  `gorm:"column:max_seq"`
}

func (r *mysqlRepo) GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	if len(partitions) == 0 {
		return map[types.PartitionInfo]int64{}, nil
	}

	var inArgs []any
	placeholders := make([]string, len(partitions))
	for i, tp := range partitions {
		placeholders[i] = "(?, ?)"
		inArgs = append(inArgs, tp.Topic, tp.Partition)
	}

	var results []topicPartitionOffset
	err := r.db.WithContext(ctx).
		Model(&BatchPO{}).
		Select("topic, `partition`, COALESCE(MAX(`last_seq`), 0) AS max_seq").
		Where("(topic, `partition`) IN ("+strings.Join(placeholders, ", ")+")", inArgs...).
		Group("topic, `partition`").
		Find(&results).Error
	if err != nil {
		return nil, err
	}

	latestSeqs := make(map[types.PartitionInfo]int64)
	for _, res := range results {
		// 数据库按不区分大小写匹配 Topic，结果以请求的名称为键
		for _, p := range partitions {
			if p.Partition == res.Partition && strings.EqualFold(p.Topic, res.Topic) {
				latestSeqs[p] = res.MaxSeq
			}
		}
	}
	return latestSeqs, nil
}

// 清理时连续遇到这么多页都没有过期批次，即认为后面也没有，避免每轮都扫描整个分区
const maxUnexpiredPages = 10

// DeleteExpired 按 seq 顺序删除早于 retentionDate 的整批消息，maxSeq 及之后的消息不会被删除。
// 未编号的批次尚未对消费者可见，不参与清理。
func (r *mysqlRepo) DeleteExpired(ctx context.Context, topic string, partition uint, maxSeq int64, retentionDate time.Time, limit int) (int64, error) {
	var expired []BatchPO
	var messages int64
	after := int64(math.MinInt64)
	for unexpiredPages := 0; messages < int64(limit) && unexpiredPages < maxUnexpiredPages; {
		var page []struct {
			BatchPO
			Expired bool
		}
		err := r.db.WithContext(ctx).
			Raw("SELECT `id`, `first_id`, `last_id`, `last_seq`, `created_at` < ? AS expired FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
				" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ? AND `last_seq` < ? ORDER BY `last_seq` ASC LIMIT ?",
				retentionDate, topic, partition, after, maxSeq, limit).
			Scan(&page).Error
		if err != nil {
			return 0, err
		}
		unexpiredPages++
		for _, b := range page {
			after = *b.LastSeq
			if !b.Expired {
				continue // created_at 来自生产者时钟，个别乱序不应阻塞其他批次
			}
			unexpiredPages = 0
			if messages >= int64(limit) {
				break
			}
			expired = append(expired, b.BatchPO)
			messages += b.LastID - b.FirstID + 1
		}
		if len(page) < limit {
			break
		}
	}
	if err := deleteBatches(ctx, r.db, expired); err != nil {
		return 0, err
	}
	return messages, nil
}

// DeleteTopicMessages 分批删除 Topic 的全部消息。
// 按主键逐批删除：按 Topic 一次删完会长时间持有间隙锁，阻塞其他 Topic 写入
func DeleteTopicMessages(ctx context.Context, db interfaces.DB, topic string) error {
	const batchesPerTx, messagesPerTx = 1000, 1000
	// 只处理此刻已有的批次，避免持续写入时永远删不完
	var maxID int64
	if err := db.WithContext(ctx).Raw("SELECT COALESCE(MAX(`id`), 0) FROM " + BatchPO{}.TableName()).Scan(&maxID).Error; err != nil {
		return err
	}
	for {
		var page []BatchPO
		err := db.WithContext(ctx).Raw("SELECT `id`, `first_id`, `last_id` FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `id` <= ? LIMIT ?", topic, maxID, batchesPerTx).
			Scan(&page).Error
		if err != nil || len(page) == 0 {
			return err
		}
		var messages int64
		n := 0
		for n < len(page) && messages < messagesPerTx {
			messages += page[n].LastID - page[n].FirstID + 1
			n++
		}
		if err := deleteBatches(ctx, db, page[:n]); err != nil {
			return err
		}
	}
}

// deleteBatches 在同一事务中删除批次及其消息
func deleteBatches(ctx context.Context, db interfaces.DB, batches []BatchPO) error {
	if len(batches) == 0 {
		return nil
	}
	var batchIDs, messageIDs []int64
	for _, b := range batches {
		batchIDs = append(batchIDs, b.ID)
		for id := b.FirstID; id <= b.LastID; id++ {
			messageIDs = append(messageIDs, id)
		}
	}
	return interfaces.Guarded(db).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for chunk := range slices.Chunk(messageIDs, idChunkSize) {
			if err := tx.Where("`id` IN ?", chunk).Delete(&MessagePO{}).Error; err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(batchIDs, idChunkSize) {
			if err := tx.Where("`id` IN ?", chunk).Delete(&BatchPO{}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// AssignSeqs 实现说明：
//
// 自增 ID 在 INSERT 时分配、COMMIT 后才可见，按 ID 消费会越过“ID 更小但提交更晚”的消息。
// 因此消费位置使用 seq：只给已提交的批次编号，晚提交的批次稍后得到更大的 seq。
//
// 先用一条语句（同一快照）无锁读取计数器和待编号批次，再用一条语句写入编号并推进计数器，条件是计数器仍为读到的值：
//   - 计数行的行锁使编号串行，前一轮 seq 提交可见后才会分配下一轮，故不依赖 Leader 选举；
//   - 计数器未变说明读取之后没有其他实例编号过，待编号批次仍然有效；
//   - 语句自动提交，锁不跨越网络往返。若改为多语句事务，持锁期间主机断电会使所有实例无法编号，直到 wait_timeout。
func (r *mysqlRepo) AssignSeqs(ctx context.Context, limit int) (int, error) {
	db := r.db.WithContext(ctx)
	for range 3 {
		batches, nextSeq, err := pendingBatches(db, limit)
		if err != nil || len(batches) == 0 {
			return 0, err
		}
		result := db.Exec(assignSeqsSQL(batches, nextSeq))
		if result.Error != nil {
			return 0, result.Error
		}
		if result.RowsAffected > 0 {
			return len(batches), nil
		}
		// 其他实例抢先完成了一轮编号，重新读取
	}
	return 0, nil
}

// assignSeqsSQL 生成编号语句，计数器已不是 nextSeq 时不修改任何行。
// 各批次的 ID 区间互不重叠，整体平移同一偏移量即可得到互不重叠的 seq 区间；序号允许有空洞。
func assignSeqsSQL(batches []BatchPO, nextSeq int64) string {
	var ids strings.Builder
	first, last := batches[0].FirstID, batches[0].LastID
	for i, b := range batches {
		if i > 0 {
			ids.WriteByte(',')
		}
		fmt.Fprintf(&ids, "%d", b.ID)
		first, last = min(first, b.FirstID), max(last, b.LastID)
	}
	// STRAIGHT_JOIN 保证先锁计数行再锁批次；FORCE INDEX 防止优化器选择全表扫描而被其他未提交的写入阻塞
	return fmt.Sprintf("UPDATE "+SequencePO{}.TableName()+" s STRAIGHT_JOIN "+BatchPO{}.TableName()+" b FORCE INDEX (PRIMARY)"+
		" SET b.`last_seq` = b.`last_id` + %d, s.`next_seq` = %d"+
		" WHERE s.`id` = 1 AND s.`next_seq` = %d AND b.`id` IN (%s) AND b.`last_seq` IS NULL",
		nextSeq-first, nextSeq+last-first+1, nextSeq, ids.String())
}

// pendingBatches 返回待编号的批次及下一个可分配的 seq，两者来自同一快照
func pendingBatches(db *gorm.DB, limit int) ([]BatchPO, int64, error) {
	var rows []struct {
		BatchPO
		NextSeq *int64
	}
	err := db.Raw("SELECT `id`, `first_id`, `last_id`, (SELECT `next_seq` FROM "+SequencePO{}.TableName()+" WHERE `id` = 1) AS next_seq"+
		" FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_last_seq`) WHERE `last_seq` IS NULL ORDER BY `id` ASC LIMIT ?", limit).Scan(&rows).Error
	if err != nil || len(rows) == 0 {
		return nil, 0, err
	}
	if rows[0].NextSeq == nil {
		return nil, 0, errors.New("message sequence counter is not initialized, run AdminClient.InitDB first")
	}
	batches := make([]BatchPO, len(rows))
	for i, row := range rows {
		batches[i] = row.BatchPO
	}
	return batches, *rows[0].NextSeq, nil
}

// 编译时接口实现检查
var _ message.Repo = (*mysqlRepo)(nil)
