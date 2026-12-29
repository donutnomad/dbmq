package messagerepo

import (
	"cmp"
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

const (
	idChunkSize    = 1000 // 单条 SQL 中 IN 列表的 ID 数
	fetchChunkSize = 100  // 单条 SQL 中查询的分区数

	// MaxBatchSize 单个批次的消息数。清理时每个批次在一个事务中删除，没有上限则可能超时而一直清理不掉
	MaxBatchSize = 1000
)

type mysqlRepo struct{ db interfaces.DB }

// New 创建 MySQL 实现的消息仓储
func New(db interfaces.DB) message.Repo { return &mysqlRepo{db: db} }

type messageRef struct{ id, seq, size int64 }

// 一次拉取的数据量上限。没有上限的话，积压大消息，或者分区多而 Limit 大时，每次都在 PollFetchTimeout 内传输不完，会永远无法消费
const (
	MaxFetchBytes = 1 << 20 // 消息的总字节数，超出时至少拉取一条
	maxFetchRefs  = 20_000  // 读取多少条消息的位置，平分给各分区
	rowOverhead   = 256     // 每条消息除消息体外的估计字节数。不计入的话，空消息体不受上限约束
)

func (r *mysqlRepo) FetchBatch(ctx context.Context, serverID string, requests []message.FetchRequest) (ret []*message.Message, unread bool, err error) {
	budget := int64(MaxFetchBytes)
	requests = slices.Clone(requests)
	for i := range requests {
		requests[i].Limit = min(requests[i].Limit, max(maxFetchRefs/len(requests), 1))
	}
	for len(requests) > 0 {
		pages, err := r.nextRefs(ctx, serverID, requests)
		if err != nil {
			return nil, false, err
		}
		more := make([]bool, len(pages))
		for i, refs := range pages {
			if more[i] = len(refs) > requests[i].Limit; more[i] {
				pages[i] = refs[:requests[i].Limit]
			}
		}
		taken := takeWithin(pages, budget)
		found, err := r.findMessages(ctx, serverID, requests, lo.Map(pages, func(refs []messageRef, i int) []messageRef { return refs[:taken[i]] }))
		if err != nil {
			return nil, false, err
		}

		// 消息可能已被清理或手工删除。若整页都不存在，继续读下一页，否则消费者会永远停在此处。
		var retry, skipped []message.FetchRequest
		for i, refs := range pages {
			req, n := requests[i], 0
			for _, ref := range refs[:taken[i]] {
				if po := found[i][ref.id]; po != nil {
					m := ToDomain(po)
					m.Seq = ref.seq
					// 数据库按不区分大小写匹配 Topic；统一为请求的名称，保证确认时能对应到已分配的分区
					m.Topic = req.Topic
					ret = append(ret, m)
					budget -= int64(len(m.Body)) + rowOverhead
					n++
				}
			}
			left := taken[i] < len(refs) || more[i] // 还有没读的
			switch {
			case !left:
			case n > 0:
				unread = true
			case taken[i] == 0:
				skipped = append(skipped, req)
			default:
				req.AfterSeq = refs[taken[i]-1].seq
				retry = append(retry, req)
			}
		}
		if len(ret) == 0 {
			retry = append(retry, skipped...) // 额度全部被不存在的消息占用
		} else if len(skipped) > 0 {
			unread = true
		}
		requests = retry
	}
	return ret, unread, nil
}

// idxServerChanged 查询结果中表示所在的数据库实例不是指定的，见 serverChanged
const idxServerChanged = -1

// serverChanged 语句所在的数据库实例是否不是指定的，参数为空则不核对。该分支平时没有结果，因此不增加往返。
// 每条语句都须核对：连接池中的各条连接可能不同；若读取位置之后才切换，新实例上同一 ID 可能是其他消息
const serverChanged = "? NOT IN ('', @@server_uuid)"

// nextRefs 返回各分区 AfterSeq 之后最多 Limit+1 条消息的位置，按 seq 升序。多出的一条只用来判断是否还有：
// 恰好 Limit 条时不能当作还有，否则 Limit 很小时，消费者会一直以为有积压（见 ConsumerActor.spaceOut）。
//
// 各分区的查询合并为一条语句：各分支仍各自只读索引中的所需部分，数据库的工作量不变，但网络往返次数不再随分区数增长；
// 否则分区多且网络延迟高的消费者会一直超过 PollFetchTimeout，永远无法消费。
func (r *mysqlRepo) nextRefs(ctx context.Context, serverID string, requests []message.FetchRequest) ([][]messageRef, error) {
	var pages [][]messageRef
	for chunk := range slices.Chunk(requests, fetchChunkSize) {
		selects := []string{"(SELECT " + strconv.Itoa(idxServerChanged) + " AS idx, 0 AS `first_id`, 0 AS `last_id`, 0 AS `last_seq`, 0 AS `size_bytes` FROM DUAL WHERE " + serverChanged + ")"}
		args := []any{serverID}
		for i, req := range chunk {
			selects = append(selects, "(SELECT ?, `first_id`, `last_id`, `last_seq`, `size_bytes` FROM "+batchTable+" FORCE INDEX (`idx_consume`)"+
				" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ? ORDER BY `last_seq` ASC LIMIT ?)")
			args = append(args, i, req.Topic, req.Partition, req.AfterSeq, uint64(req.Limit)+1)
		}
		var rows []struct {
			Idx     int `gorm:"column:idx"`
			BatchPO `gorm:"embedded"`
		}
		if err := r.db.WithContext(ctx).Raw(strings.Join(selects, " UNION ALL "), args...).Scan(&rows).Error; err != nil {
			return nil, err
		}
		batches := make([][]BatchPO, len(chunk))
		for _, row := range rows {
			if row.Idx == idxServerChanged {
				return nil, message.ErrServerChanged
			}
			batches[row.Idx] = append(batches[row.Idx], row.BatchPO)
		}
		for i, req := range chunk {
			slices.SortFunc(batches[i], func(a, b BatchPO) int { return cmp.Compare(a.LastSeq, b.LastSeq) })
			pages = append(pages, refsAfter(batches[i], req))
		}
	}
	return pages, nil
}

// refsAfter 返回 batches（按 seq 升序）中 AfterSeq 之后最多 Limit+1 条消息的位置
func refsAfter(batches []BatchPO, req message.FetchRequest) []messageRef {
	var refs []messageRef
	for _, b := range batches {
		firstSeq := b.LastSeq - (b.LastID - b.FirstID)
		size := b.SizeBytes/(b.LastID-b.FirstID+1) + rowOverhead // 批次只记录总大小，取平均值
		for seq := max(firstSeq, req.AfterSeq+1); seq <= b.LastSeq; seq++ {
			if len(refs) > req.Limit {
				return refs
			}
			refs = append(refs, messageRef{id: b.LastID - (b.LastSeq - seq), seq: seq, size: size})
		}
	}
	return refs
}

// takeWithin 返回各分区本次拉取的消息数，使总字节数大致不超过 budget；budget 大于 0 时至少拉取一条。
// 从随机的分区开始，每次各取一条，避免积压大消息的分区占满额度，使其他分区无法消费。
func takeWithin(pages [][]messageRef, budget int64) []int {
	taken := make([]int, len(pages))
	first := rand.IntN(len(pages))
	for depth, more := 0, true; more; depth++ {
		more = false
		for k := range pages {
			i := (first + k) % len(pages)
			if depth >= len(pages[i]) {
				continue
			}
			if budget <= 0 {
				return taken
			}
			budget -= pages[i][depth].size
			taken[i]++
			more = true
		}
	}
	return taken
}

// findMessages 按 ID 读取各分区的消息，pages、返回值与 requests 一一对应。
// 须限定 Topic 与分区：如果有人只清空了消息表，自增 ID 会从头开始，旧批次便会指向其他 Topic 的新消息
func (r *mysqlRepo) findMessages(ctx context.Context, serverID string, requests []message.FetchRequest, pages [][]messageRef) ([]map[int64]*MessagePO, error) {
	type row struct {
		Idx       int `gorm:"column:idx"`
		MessagePO `gorm:"embedded"`
	}
	found := make([]map[int64]*MessagePO, len(requests))
	var (
		selects []string
		args    []any
		count   int
	)
	query := func() error {
		if count == 0 {
			return nil
		}
		stmt := "(SELECT " + strconv.Itoa(idxServerChanged) + " AS idx, m.* FROM (SELECT 1) one LEFT JOIN " + MessagePO{}.TableName() + " m ON FALSE WHERE " + serverChanged + ") UNION ALL " +
			strings.Join(selects, " UNION ALL ")
		var rows []row
		// 必须先检查错误：读取某行时 ctx 到期的话，gorm 会在该行中填入其他查询留下的值，用其中的 idx 取下标会越界
		if err := r.db.WithContext(ctx).Raw(stmt, append([]any{serverID}, args...)...).Scan(&rows).Error; err != nil {
			return err
		}
		for i := range rows {
			if rows[i].Idx == idxServerChanged {
				return message.ErrServerChanged
			}
			found[rows[i].Idx][rows[i].ID] = &rows[i].MessagePO
		}
		selects, args, count = nil, nil, 0
		return nil
	}
	for i, refs := range pages {
		found[i] = make(map[int64]*MessagePO, len(refs))
		for chunk := range slices.Chunk(refs, idChunkSize) {
			ids := lo.Map(chunk, func(ref messageRef, _ int) int64 { return ref.id })
			selects = append(selects, "(SELECT ?, m.* FROM "+MessagePO{}.TableName()+" m FORCE INDEX (PRIMARY) WHERE m.`id` IN ? AND m.`topic` = ? AND m.`partition` = ?)")
			args = append(args, i, ids, requests[i].Topic, requests[i].Partition)
			if count += len(ids); count >= idChunkSize || len(selects) >= fetchChunkSize {
				if err := query(); err != nil {
					return nil, err
				}
			}
		}
	}
	return found, query()
}

func (r *mysqlRepo) GetLatestSeqs(ctx context.Context, partitions []types.PartitionInfo) (map[types.PartitionInfo]int64, error) {
	seqs := make(map[types.PartitionInfo]int64, len(partitions))
	// 每个分区单独取索引末尾。写成 (topic, partition) IN (...) GROUP BY 会扫描整个索引，积压千万批次时需要数十秒
	for chunk := range slices.Chunk(partitions, 200) {
		selects := make([]string, len(chunk))
		var args []any
		for i, p := range chunk {
			selects[i] = "SELECT ? AS idx, (SELECT MAX(`last_seq`) FROM " + BatchPO{}.TableName() + " FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `partition` = ?) AS max_seq"
			args = append(args, i, p.Topic, p.Partition)
		}
		var rows []struct {
			Idx    int    `gorm:"column:idx"`
			MaxSeq *int64 `gorm:"column:max_seq"`
		}
		if err := r.db.WithContext(ctx).Raw(strings.Join(selects, " UNION ALL "), args...).Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.MaxSeq != nil {
				seqs[chunk[row.Idx]] = *row.MaxSeq
			}
		}
	}
	return seqs, nil
}

// 清理时连续遇到这么多页都没有过期批次即停止，避免每轮都扫描整个分区
const maxUnexpiredPages = 10

// DeleteExpired 按 seq 顺序删除早于 retentionDate 的整批消息
func (r *mysqlRepo) DeleteExpired(ctx context.Context, serverID, topic string, partition uint, after, maxSeq int64, retentionDate time.Time, limit int) (deleted, next int64, err error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	if after == 0 {
		if unexpired, err := r.nothingExpired(ctx, p, retentionDate); err != nil || unexpired {
			return 0, 0, err
		}
	}
	expired, err := r.findExpired(ctx, serverID, p, after, maxSeq, retentionDate, limit)
	if err != nil {
		return 0, 0, err
	}
	if err := deleteBatches(ctx, r.db, serverID, expired, "`topic` = ? AND `partition` = ?", topic, partition); err != nil {
		return 0, 0, err
	}
	for _, b := range expired {
		deleted += b.LastID - b.FirstID + 1
	}
	if deleted >= int64(limit) {
		next = expired[len(expired)-1].LastSeq
	}
	return deleted, next, nil
}

// nothingExpired 从索引确认分区没有过期消息。多数分区如此，可以避免每轮都回表读取大量批次的 created_at。
// 批次的 created_at 与其中一条消息相同，因此最早的消息未过期，就没有过期批次。
//
// 返回 false 时仍须扫描批次：可能只清空了消息表而残留批次；或者正有长事务，需要扫过大量已删除而无法 purge 的消息，
// 批次的数量少得多，因此超过时限后改为扫描批次
func (r *mysqlRepo) nothingExpired(ctx context.Context, p types.PartitionInfo, retentionDate time.Time) (bool, error) {
	var unexpired bool
	err := r.db.WithContext(ctx).Raw("SELECT /*+ MAX_EXECUTION_TIME(100) */ `created_at` >= ? FROM "+MessagePO{}.TableName()+" FORCE INDEX (`idx_topic_partition_created`)"+
		" WHERE `topic` = ? AND `partition` = ? ORDER BY `created_at` LIMIT 1", retentionDate, p.Topic, p.Partition).Scan(&unexpired).Error
	if interfaces.IsQueryTimeout(err) {
		return false, nil
	}
	return unexpired, err
}

// findExpired 从 after 之后查找过期批次，直到凑满 limit 条消息、扫描到末尾或连续多页没有过期批次。
// created_at 来自生产者的时钟，时钟超前的批次可能排在已过期的之前，因此遇到未过期的不能立即停止
func (r *mysqlRepo) findExpired(ctx context.Context, serverID string, p types.PartitionInfo, after, maxSeq int64, retentionDate time.Time, limit int) (expired []BatchPO, err error) {
	var messages int64
	for unexpiredPages := 0; unexpiredPages < maxUnexpiredPages; {
		var page []struct {
			BatchPO
			Expired  bool   `gorm:"column:expired"`
			ServerID string `gorm:"column:server_id"`
		}
		err := r.db.WithContext(ctx).
			Raw("SELECT `id`, `first_id`, `last_id`, `last_seq`, `created_at` < ? AS expired, @@server_uuid AS server_id FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
				" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ? AND `last_seq` <= ? ORDER BY `last_seq` ASC LIMIT ?",
				retentionDate, p.Topic, p.Partition, after, maxSeq, limit).
			Scan(&page).Error
		if err != nil {
			return nil, err
		}
		// 新旧主库的消息 ID 可能重复，在旧主库上查到的不能用于在新主库上删除
		if serverID != "" && len(page) > 0 && page[0].ServerID != serverID {
			return nil, message.ErrServerChanged
		}
		unexpiredPages++
		for _, b := range page {
			after = b.LastSeq
			if !b.Expired {
				continue // 个别时间乱序不应阻塞其他批次
			}
			unexpiredPages = 0
			expired = append(expired, b.BatchPO)
			if messages += b.LastID - b.FirstID + 1; messages >= int64(limit) {
				return expired, nil
			}
		}
		if len(page) < limit {
			return expired, nil
		}
	}
	return expired, nil
}

// DeleteTopicMessages 分批删除 Topic 此刻已有的消息，返回删除的消息数。
// 按主键逐批删除：按 Topic 一次删完会长时间持有间隙锁，阻塞其他 Topic 写入
func DeleteTopicMessages(ctx context.Context, db interfaces.DB, topic string) (deleted int64, err error) {
	const batchesPerTx, messagesPerTx = 1000, 1000
	// 只处理此刻已有的批次，避免持续写入时永远删不完
	var maxID int64
	if err := db.WithContext(ctx).Raw("SELECT COALESCE(MAX(`id`), 0) FROM " + BatchPO{}.TableName()).Scan(&maxID).Error; err != nil {
		return 0, err
	}
	// 按索引顺序从上一页的末尾继续：有写入的长事务期间，已删除的条目无法被 purge 清除，每页都从头扫描会越删越慢
	after, args := "", []any(nil)
	for {
		var page []BatchPO
		err := db.WithContext(ctx).Raw("SELECT `id`, `partition`, `first_id`, `last_id`, `last_seq` FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
			" WHERE `topic` = ? AND `id` <= ?"+after+" ORDER BY `partition`, `last_seq` LIMIT ?", append(append([]any{topic, maxID}, args...), batchesPerTx)...).
			Scan(&page).Error
		if err != nil {
			return deleted, err
		}
		for rest := page; len(rest) > 0; {
			var messages int64
			n := 0
			for n < len(rest) && messages < messagesPerTx {
				messages += rest[n].LastID - rest[n].FirstID + 1
				n++
			}
			if err := deleteBatches(ctx, db, "", rest[:n], "`topic` = ?", topic); err != nil {
				return deleted, err
			}
			deleted += messages
			rest = rest[n:]
		}
		if len(page) < batchesPerTx {
			return deleted, nil
		}
		last := page[len(page)-1]
		after, args = " AND (`partition` > ? OR `partition` = ? AND `last_seq` > ?)", []any{last.Partition, last.Partition, last.LastSeq}
	}
}

// DeleteTopicRemainder 在事务 tx 中删除 DeleteTopicMessages 之后剩余的少量消息。
// 调用前须已在 tx 中删除 Topic 待转发的消息（见 inboxrepo.DeleteTopic），此后不会再有它的消息写入。
//
// 先用普通查询取出 ID，再按主键删除：直接按 Topic 删除，REPEATABLE READ 下会锁住索引间隙，使其他 Topic 的转发停顿
func DeleteTopicRemainder(tx *gorm.DB, topic string) error {
	for _, t := range []struct{ table, index string }{{MessagePO{}.TableName(), "idx_topic_created"}, {batchTable, "idx_consume"}} {
		var ids []int64
		if err := tx.Raw("SELECT `id` FROM "+t.table+" FORCE INDEX (`"+t.index+"`) WHERE `topic` = ?", topic).Scan(&ids).Error; err != nil {
			return err
		}
		slices.Sort(ids)
		for chunk := range slices.Chunk(ids, idChunkSize) {
			if err := interfaces.DeleteByIDs(tx, t.table, chunk, "`topic` = ?", topic); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteBatches 在同一事务中删除批次及其消息。owner 为它们所属的 Topic 与分区，不符合的不删除，原因见 findMessages。
// serverID 不为空时须在该数据库实例上删除，否则返回 ErrServerChanged
func deleteBatches(ctx context.Context, db interfaces.DB, serverID string, batches []BatchPO, owner string, args ...any) error {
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
	deleteAll := func(tx *gorm.DB) error {
		if serverID != "" {
			var id string
			if err := tx.Raw("SELECT @@server_uuid").Scan(&id).Error; err != nil {
				return err
			}
			if id != serverID {
				return message.ErrServerChanged
			}
		}
		for chunk := range slices.Chunk(messageIDs, idChunkSize) {
			if err := interfaces.DeleteByIDs(tx, MessagePO{}.TableName(), chunk, owner, args...); err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(batchIDs, idChunkSize) {
			if err := interfaces.DeleteByIDs(tx, batchTable, chunk, owner, args...); err != nil {
				return err
			}
		}
		return nil
	}
	tx := db.WithContext(ctx)
	return interfaces.RetryDeadlock(tx, func() error { return tx.Transaction(deleteAll) })
}

// 编译时接口实现检查
var _ message.Repo = (*mysqlRepo)(nil)
