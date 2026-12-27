package messagerepo

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

const (
	insertChunkSize = 100  // 单条 INSERT 的消息数，另受 insertChunkBytes 限制
	batchChunkSize  = 500  // 单条 INSERT 的批次数
	idChunkSize     = 1000 // 单条 SQL 中 IN 列表的 ID 数
	maxBatchSize    = 1000 // 单个批次的消息数。清理时每个批次在一个事务中删除，没有上限则可能超时而一直清理不掉
	fetchChunkSize  = 100  // 单条 SQL 中查询的分区数
	hasNewChunkSize = 1000 // HasNew 单条 SQL 中查询的分区数，单条语句最多 65535 个参数
	recentBatches   = 200  // HasNew 在最近多少个批次中查找未编号的

	// insertChunkBytes 单条 INSERT 的大致字节数。服务端的 max_allowed_packet 可能只有几 MB，超出时会断开连接
	insertChunkBytes = 1 << 20

	rollbackTimeout = 5 * time.Second
)

type mysqlRepo struct {
	db interfaces.DB
	// 服务端 auto_increment_increment 的缓存，见 CreateBatch
	idIncrement atomic.Int64
	scanned     atomic.Pointer[scanned] // 上次拉取时已确认的范围，可能为 nil

	assignMu      sync.Mutex // 保护以下字段，见 AssignSeqs
	purgeLagging  bool
	nextPurgeLook time.Time
	lagPage       int

	fetchBytes    atomic.Int64 // 当前一次拉取的消息体总字节数上限，见 maxFetchBytes
	fetchShare    atomic.Int64 // 当前每个分区只读取 Limit 的 shareUnit/fetchShare，见 maxFetchBytes
	fetchFailures atomic.Int64 // 连续失败的次数

	cleanupMu     sync.Mutex
	cleanupHead   map[types.PartitionInfo]int64 // 连续删除时上一批的末尾，见 DeleteExpired
	cleanupResume map[types.PartitionInfo]int64 // 清理扫描的续扫位置，见 DeleteExpired
}

// New 创建 MySQL 实现的消息仓储
func New(db interfaces.DB) message.Repo {
	r := &mysqlRepo{
		db: db, cleanupHead: make(map[types.PartitionInfo]int64), cleanupResume: make(map[types.PartitionInfo]int64),
		purgeLagging: true, // 重启时可能正处于 purge 滞后，先按滞后处理，确认没有后再切换
		lagPage:      lagPageSize,
	}
	r.idIncrement.Store(1)
	r.fetchBytes.Store(maxFetchBytes)
	r.fetchShare.Store(shareUnit)
	return r
}

// CreateBatch 在同一事务中写入消息及其批次记录
//
// 消息按分区排序后写入：同一条 INSERT 分配的自增 ID 等间隔，排序后同分区的 ID 连续，可合并为一个批次。
// 批内 ID 由首个 ID 按 auto_increment_increment 推算（多主集群中该值不为 1），
// 推算错误会导致消息丢失，因此写批次时由数据库校验该值，不一致则按会话的实际值重新推算。
// 同时校验 Topic：调用方按缓存的元数据选择分区，Topic 可能刚被删除或重建，写入的消息将永远不会被消费。
func (r *mysqlRepo) CreateBatch(ctx context.Context, messages []*message.Message) error {
	if len(messages) == 0 {
		return nil
	}
	ordered := slices.Clone(messages)
	slices.SortStableFunc(ordered, func(a, b *message.Message) int {
		return cmp.Or(cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
	condition := topicsUnchanged(ordered)
	pos := ToPOSlice(ordered)
	for _, po := range pos {
		po.Fix()
	}

	err := atomically(ctx, r.db, func(tx *gorm.DB) error {
		for _, po := range pos {
			po.ID = 0 // 重试时由数据库重新分配
		}
		for chunk := range insertChunks(pos) {
			if err := tx.Create(chunk).Error; err != nil {
				return err
			}
		}
		increment := r.idIncrement.Load()
		if ok, err := insertBatches(tx, pos, condition, increment); ok || err != nil {
			return err
		}
		// 不能回滚后重新写入消息，见 atomically
		var current int64
		if err := tx.Raw("SELECT @@auto_increment_increment").Scan(&current).Error; err != nil {
			return err
		}
		if current != increment {
			r.idIncrement.Store(current)
			if ok, err := insertBatches(tx, pos, condition, current); ok || err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(pos, idChunkSize) {
			if err := deleteByIDs(tx, MessagePO{}.TableName(), lo.Map(chunk, func(po *MessagePO, _ int) int64 { return po.ID }), "TRUE"); err != nil {
				return err
			}
		}
		return message.ErrTopicChanged
	})
	if err != nil {
		return err
	}
	for i, po := range pos {
		ordered[i].ID = po.ID
	}
	return nil
}

// atomically 在事务中执行 write，失败时撤销其全部写入；db 已在使用方的事务中时使用保存点。
//
// REPEATABLE READ 下回滚到保存点后，被撤销的行上的锁会变为表末尾的间隙锁，使所有生产者的发送停顿，直到使用方的事务结束。
// 因此 write 返回 ErrTopicChanged 时须已自行删除写入的行：调用方随后会重试，事务会继续执行。
//
// 与删除 Topic 加锁顺序不同，可能死锁，因此 write 可能执行多次；在使用方的事务中时不重试：死锁已使整个事务回滚。
//
// 不用 gorm 的嵌套事务：它用同一个 ctx 回滚到保存点，ctx 已到期时语句不会发出，且不报错。
// 使用方随后提交的话，会留下没有批次的消息，永远不会被消费和清理。
func atomically(ctx context.Context, db interfaces.DB, write func(tx *gorm.DB) error) (err error) {
	tx := db.WithContext(ctx)
	if !interfaces.InTransaction(tx) {
		return interfaces.RetryDeadlock(tx, func() error { return tx.Transaction(write) })
	}
	const savepoint = "dbmq_send"
	if err := tx.SavePoint(savepoint).Error; err != nil {
		return err
	}
	done := false
	defer func() {
		if done && (err == nil || errors.Is(err, message.ErrTopicChanged)) {
			return
		}
		// 忽略错误：保存点不存在说明整个事务已因死锁回滚；连接已断开（执行超时时驱动会断开）时事务也会回滚，均不会残留
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.WithContext(undo).RollbackTo(savepoint).Error
	}()
	err = write(tx)
	done = true
	return err
}

// insertChunks 把消息分成多组，每组由一条 INSERT 写入
func insertChunks(pos []*MessagePO) iter.Seq[[]*MessagePO] {
	return func(yield func([]*MessagePO) bool) {
		start, size := 0, 0
		for i, po := range pos {
			n := len(po.Body) + len(po.MessageKey)
			for k, v := range po.Headers.Data() {
				n += len(k) + len(v)
			}
			if i > start && (i-start == insertChunkSize || size+n > insertChunkBytes) {
				if !yield(pos[start:i]) {
					return
				}
				start, size = i, 0
			}
			size += n
		}
		if start < len(pos) {
			yield(pos[start:])
		}
	}
}

// insertBatches 按自增步长推算已写入消息的 ID 并写入批次。步长不符或不满足 condition 时返回 false，此时没有写入任何批次
func insertBatches(tx *gorm.DB, pos []*MessagePO, condition string, increment int64) (bool, error) {
	var batches []BatchPO
	for chunk := range insertChunks(pos) {
		firstID := chunk[0].ID
		for i, po := range chunk {
			po.ID = firstID + int64(i)*increment
			if n := len(batches); n > 0 {
				last := &batches[n-1]
				if last.LastID+1 == po.ID && last.Topic == po.Topic && last.Partition == po.Partition && po.ID-last.FirstID < maxBatchSize {
					last.LastID = po.ID
					last.SizeBytes += int64(len(po.Body))
					continue
				}
			}
			batches = append(batches, BatchPO{Topic: po.Topic, Partition: po.Partition, FirstID: po.ID, LastID: po.ID, SizeBytes: int64(len(po.Body))})
		}
	}
	for start := 0; start < len(batches); start += batchChunkSize {
		chunk := batches[start:min(start+batchChunkSize, len(batches))]
		result := tx.Exec(insertBatchesSQL(chunk, increment) + condition)
		if result.Error != nil {
			return false, result.Error
		}
		if result.RowsAffected != int64(len(chunk)) {
			if start+int(result.RowsAffected) > 0 {
				return false, fmt.Errorf("inserted %d of %d batches", start+int(result.RowsAffected), len(batches))
			}
			return false, nil
		}
		condition = "" // 只需在第一条语句中校验，Topic 行的锁会持有到事务结束
	}
	return true, nil
}

// insertBatchesSQL 生成不带占位符的语句，走文本协议，比预处理语句少一次网络往返。
// 语句中只有整数和十六进制的 Topic 名；topic、created_at 从消息行复制，保证两表的时间采用同一时区约定。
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

// topicsUnchanged 返回校验各 Topic 存在、分区数未变并锁住 Topic 行的条件。messages 已按 Topic 排序。
// 分区数改变时即使分区号仍有效也不能写入：同一个 Key 会与其他生产者发往不同的分区
func topicsUnchanged(messages []*message.Message) string {
	// 以字面量比较，避免两表排序规则不同时报错或无法使用索引。
	// READ COMMITTED 下须用 FOR SHARE 才会锁住 Topic 行，否则 Topic 可能在本事务提交前被删除
	var condition strings.Builder
	for i, m := range messages {
		if i+1 < len(messages) && messages[i+1].Topic == m.Topic && messages[i+1].PartitionCount == m.PartitionCount {
			continue
		}
		valid := fmt.Sprintf("= %d", m.PartitionCount)
		if m.PartitionCount == 0 {
			valid = fmt.Sprintf("> %d", m.Partition) // 已按分区排序，此为最大的分区号
		}
		fmt.Fprintf(&condition, " AND EXISTS (SELECT 1 FROM "+topicrepo.TopicPO{}.TableName()+" WHERE `topic_name` = _utf8mb4 X'%x' AND `partition_count` %s FOR SHARE)", m.Topic, valid)
	}
	return condition.String()
}

func (r *mysqlRepo) Fetch(ctx context.Context, topic string, partition uint, afterSeq int64, limit int) ([]*message.Message, error) {
	messages, _, err := r.FetchBatch(ctx, "", nil, []message.FetchRequest{{Topic: topic, Partition: partition, AfterSeq: afterSeq, Limit: limit}})
	return messages, err
}

type messageRef struct{ id, seq, size int64 }

// 一次拉取的消息体总字节数上限。没有上限的话，积压大消息时每次都在 PollFetchTimeout 内传输不完，会永远无法消费。
// 网络或磁盘更慢时，连续失败后减半，成功后逐步恢复（见 nextFetchBytes）；至少拉取一条，因此总能前进。
// 只失败一次的不减：多为网络抖动，或消息到达时调用者的 ctx 即将到期，与数据量无关。期限不比往返时间长很多时，这样的失败较多，
// 每次都减半的话来不及恢复，会一直只拉取几条。
//
// 分区多而 Limit 大时，仅读取消息的位置就可能传输不完，因此每个分区读取的条数同样如此（减半即 fetchShare 加倍）。
// 不能只在耗时远小于期限时恢复：网络延迟高时，耗时取决于往返次数，与条数无关。
// 平时不能按字节数上限把条数平分给各分区：只有少数分区有积压时，每次拉取的会很少
const (
	maxFetchBytes = 8 << 20
	minFetchBytes = 1 << 10
	maxFetchShare = 1 << 20
	shareUnit     = 16  // fetchShare 的单位，等于它时不减少条数
	rowOverhead   = 256 // 每条消息除消息体外的估计字节数。不计入的话，空消息体不受上限约束
)

func (r *mysqlRepo) FetchBatch(ctx context.Context, serverID string, assigned []types.PartitionInfo, requests []message.FetchRequest) (ret []*message.Message, unread map[types.PartitionInfo]bool, err error) {
	limit, share, start := r.fetchBytes.Load(), r.fetchShare.Load(), time.Now()
	budget, capped := limit, false
	// 每个分区已减到一条就不再减，否则数据库停机较久后，要成功很多次才开始恢复
	maxShare := int64(shareUnit)
	for _, req := range requests {
		maxShare = max(maxShare, int64(min(req.Limit, maxFetchShare))*shareUnit)
	}
	defer func() {
		switch {
		case err == nil:
			r.fetchFailures.Store(0)
			if budget <= limit/2 { // 实际拉取的数据量远小于上限时，不能说明上限可以提高
				r.fetchBytes.Store(nextFetchBytes(ctx, limit, start))
			}
			if capped {
				r.fetchShare.Store(max(nextFetchShare(ctx, share, start), shareUnit))
			}
		case !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(err, message.ErrServerChanged) && r.fetchFailures.Add(1) > 1:
			// 不只是 ctx 到期：max_execution_time、代理等也可能中断传输较慢的查询。因其他原因失败时减半也无妨，很快就会恢复
			r.fetchBytes.Store(max(limit/2, minFetchBytes))
			r.fetchShare.Store(min(share*2, maxShare))
		}
	}()
	if share > shareUnit {
		requests = slices.Clone(requests)
		for i := range requests {
			requests[i].Limit = max(int(float64(requests[i].Limit)*shareUnit/float64(share)), 1)
		}
	}
	unread = make(map[types.PartitionInfo]bool)
	for len(requests) > 0 {
		pages, err := r.nextRefs(ctx, serverID, assigned, requests)
		if err != nil {
			return nil, nil, err
		}
		more := make([]bool, len(pages))
		for i, refs := range pages {
			if more[i] = len(refs) > requests[i].Limit; more[i] {
				pages[i] = refs[:requests[i].Limit]
			}
			capped = capped || share > shareUnit && more[i]
		}
		taken := takeWithin(pages, budget)
		for i, req := range requests {
			unread[types.PartitionInfo{Topic: req.Topic, Partition: req.Partition}] = more[i] || taken[i] < len(pages[i])
		}
		found, err := r.findMessages(ctx, serverID, requests, lo.Map(pages, func(refs []messageRef, i int) []messageRef { return refs[:taken[i]] }))
		if err != nil {
			return nil, nil, err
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
			switch {
			case n > 0 || len(refs) == 0:
			case taken[i] == 0:
				skipped = append(skipped, req)
			case taken[i] < len(refs) || more[i]:
				req.AfterSeq = refs[taken[i]-1].seq
				retry = append(retry, req)
			}
		}
		if len(ret) == 0 {
			retry = append(retry, skipped...) // 额度全部被不存在的消息占用
		}
		requests = retry
	}
	return ret, unread, nil
}

// nextFetchBytes 返回以 limit 为上限拉取成功后的新上限。
// 耗时远小于期限时加倍，否则缓慢提高：慢速网络下提高过快会频繁超时，白白重传
func nextFetchBytes(ctx context.Context, limit int64, start time.Time) int64 {
	if fast(ctx, start) {
		return min(limit*2, maxFetchBytes)
	}
	return min(limit+limit/16, maxFetchBytes)
}

// nextFetchShare 与 nextFetchBytes 相同，只是 fetchShare 越小，拉取的越多
func nextFetchShare(ctx context.Context, share int64, start time.Time) int64 {
	if fast(ctx, start) {
		return share / 2
	}
	return share - share/shareUnit
}

// fast 从 start 至今的耗时是否远小于 ctx 的期限
func fast(ctx context.Context, start time.Time) bool {
	deadline, ok := ctx.Deadline()
	return !ok || time.Since(start) < deadline.Sub(start)/4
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

// HasNew 只在最近的批次中查找未编号的批次。
// 按 last_seq IS NULL 走索引的话，长事务期间会逐条扫过无法 purge 的旧条目（见 AssignSeqs）。
// 编号之前有大量其他批次写入时会漏判，由消费者在收到通知后持续检查来弥补，编号后即可正常拉取。
func (r *mysqlRepo) HasNew(ctx context.Context, requests []message.FetchRequest) (bool, error) {
	known := r.loadScanned()
	covered, rest := lo.FilterReject(requests, func(req message.FetchRequest, _ int) bool { return known.covers(req) })
	if len(covered) > 0 {
		found, ok, err := r.hasNewSince(ctx, known, covered)
		if err != nil || found {
			return found, err
		}
		if !ok {
			rest = requests
		}
	}
	for chunk := range slices.Chunk(rest, hasNewChunkSize) {
		if found, err := r.hasNew(ctx, chunk); found || err != nil {
			return found, err
		}
	}
	return false, nil
}

// hasNewSince 用一次扫描检查 known 覆盖的分区（见 scanned），ok 为 false 时须逐个分区查询
func (r *mysqlRepo) hasNewSince(ctx context.Context, known *scanned, requests []message.FetchRequest) (found, ok bool, err error) {
	q := newBatchQuery(known.serverID)
	q.addScan(known, scanLimit(len(requests)))
	q.addPending(known)
	rows, seq, err := q.run(r.db.WithContext(ctx))
	if errors.Is(err, message.ErrServerChanged) {
		r.scanned.Store(nil)
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	batches, pending, ok := q.group(known, rows)
	if !ok {
		r.scanned.Store(known.paused())
		return false, false, nil
	}
	r.scanned.Store(known.next(seq, batches))
	return slices.ContainsFunc(requests, func(req message.FetchRequest) bool {
		p := partitionOf(req)
		return pending[p] || slices.ContainsFunc(batches[p], func(b BatchPO) bool { return *b.LastSeq > req.AfterSeq })
	}), true, nil
}

func (r *mysqlRepo) hasNew(ctx context.Context, requests []message.FetchRequest) (bool, error) {
	var conditions, partitions []string
	var args, partitionArgs []any
	for _, req := range requests {
		conditions = append(conditions, "EXISTS(SELECT 1 FROM mq_message_batches FORCE INDEX (`idx_consume`) WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ?)")
		args = append(args, req.Topic, req.Partition, req.AfterSeq)
		partitions = append(partitions, "(?, ?)")
		partitionArgs = append(partitionArgs, req.Topic, req.Partition)
	}
	conditions = append(conditions, "EXISTS(SELECT 1 FROM mq_message_batches FORCE INDEX (PRIMARY)"+
		" WHERE `id` > (SELECT MAX(`id`) FROM mq_message_batches) - ? AND `last_seq` IS NULL AND (`topic`, `partition`) IN ("+strings.Join(partitions, ", ")+"))")
	args = append(append(args, recentBatches), partitionArgs...)
	var found bool
	err := r.db.WithContext(ctx).Raw("SELECT "+strings.Join(conditions, " OR ")+interfaces.NoSelectLimit, args...).Scan(&found).Error
	return found, err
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
		idx, where, checkArgs := connCheck(serverID)
		stmt := "(SELECT " + idx + " AS idx, m.* FROM (SELECT 1) one LEFT JOIN " + MessagePO{}.TableName() + " m ON FALSE WHERE " + where + ") UNION ALL " +
			strings.Join(selects, " UNION ALL ") + interfaces.NoSelectLimit
		db := r.db.WithContext(ctx)
		err := interfaces.RetryBadSession(db, func() error {
			var rows []row
			// 必须先检查错误：读取某行时 ctx 到期的话，gorm 会在该行中填入其他查询留下的值，用其中的 idx 取下标会越界
			if err := db.Raw(stmt, append(checkArgs, args...)...).Scan(&rows).Error; err != nil {
				return err
			}
			for i := range rows {
				switch rows[i].Idx {
				case idxServerChanged:
					return message.ErrServerChanged
				case idxBadSession:
					return interfaces.ErrBadSession
				}
				found[rows[i].Idx][rows[i].ID] = &rows[i].MessagePO
			}
			return nil
		})
		if err != nil {
			return err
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

func (r *mysqlRepo) GetLatestSeq(ctx context.Context, topic string, partition uint) (int64, error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	seqs, err := r.GetLatestSeqs(ctx, []types.PartitionInfo{p})
	return seqs[p], err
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
		if err := r.db.WithContext(ctx).Raw(strings.Join(selects, " UNION ALL ")+interfaces.NoSelectLimit, args...).Scan(&rows).Error; err != nil {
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

// DeleteExpired 按 seq 顺序删除早于 retentionDate 的整批消息，maxSeq 之后的消息不会被删除。
// 未编号的批次尚未对消费者可见，不参与清理。
//
// created_at 来自生产者时钟，大量时间超前的批次可能挡在已过期的批次之前。
// 因此从头扫描没有结果时，再从上次停下的位置续扫一段，经过若干轮即可覆盖整个分区。
//
// 返回值达到 limit 时调用方会接着删下一批，那时从本批末尾开始扫描：有写入的长事务期间，
// 已删除的条目无法被 purge 清除，每批都从头扫描会越删越慢。
func (r *mysqlRepo) DeleteExpired(ctx context.Context, serverID, topic string, partition uint, maxSeq int64, retentionDate time.Time, limit int) (int64, error) {
	p := types.PartitionInfo{Topic: topic, Partition: partition}
	r.cleanupMu.Lock()
	head, ok := r.cleanupHead[p]
	r.cleanupMu.Unlock()
	if !ok {
		head = math.MinInt64
		if unexpired, err := r.nothingExpired(ctx, p, retentionDate); err != nil || unexpired {
			return 0, err
		}
	}
	expired, next, err := r.findExpired(ctx, serverID, p, head, maxSeq, retentionDate, limit)
	if err != nil {
		return 0, err
	}
	if len(expired) == 0 && next != nil {
		r.cleanupMu.Lock()
		from := max(*next, r.cleanupResume[p])
		r.cleanupMu.Unlock()
		if expired, next, err = r.findExpired(ctx, serverID, p, from, maxSeq, retentionDate, limit); err != nil {
			return 0, err
		}
		if len(expired) > 0 {
			next = &from // 其后可能还有过期批次，下次仍从这里开始
		}
		r.cleanupMu.Lock()
		if next != nil {
			r.cleanupResume[p] = *next
		} else {
			delete(r.cleanupResume, p)
		}
		r.cleanupMu.Unlock()
	}
	if err := deleteBatches(ctx, r.db, serverID, expired, "`topic` = ? AND `partition` = ?", topic, partition); err != nil {
		return 0, err
	}
	var messages int64
	for _, b := range expired {
		messages += b.LastID - b.FirstID + 1
	}
	r.cleanupMu.Lock()
	defer r.cleanupMu.Unlock()
	if messages >= int64(limit) {
		r.cleanupHead[p] = *expired[len(expired)-1].LastSeq
	} else {
		delete(r.cleanupHead, p)
	}
	return messages, nil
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
// 最后一种情况下 next 为停下的位置，否则为 nil。
func (r *mysqlRepo) findExpired(ctx context.Context, serverID string, p types.PartitionInfo, after, maxSeq int64, retentionDate time.Time, limit int) (expired []BatchPO, next *int64, err error) {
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
			return nil, nil, err
		}
		// 新旧主库的消息 ID 可能重复，在旧主库上查到的不能用于在新主库上删除
		if serverID != "" && len(page) > 0 && page[0].ServerID != serverID {
			return nil, nil, message.ErrServerChanged
		}
		unexpiredPages++
		for _, b := range page {
			after = *b.LastSeq
			if !b.Expired {
				continue // 个别时间乱序不应阻塞其他批次
			}
			unexpiredPages = 0
			expired = append(expired, b.BatchPO)
			if messages += b.LastID - b.FirstID + 1; messages >= int64(limit) {
				return expired, nil, nil
			}
		}
		if len(page) < limit {
			return expired, nil, nil
		}
	}
	return expired, &after, nil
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
	// 按索引顺序从上一页的末尾继续：有写入的长事务期间，已删除的条目无法被 purge 清除，每页都从头扫描会越删越慢。
	// 同一分区中未编号的批次（NULL）排在最前，期间编号的会移到该分区末尾，稍后仍会扫到
	after, args := "", []any(nil)
	for {
		var page []BatchPO
		err := db.WithContext(ctx).Raw("SELECT `id`, `partition`, `first_id`, `last_id`, `last_seq` FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_consume`)"+
			" WHERE `topic` = ? AND `id` <= ?"+after+" ORDER BY `partition`, `last_seq`, `last_id` LIMIT ?", append(append([]any{topic, maxID}, args...), batchesPerTx)...).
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
		if last.LastSeq != nil {
			after, args = " AND (`partition` > ? OR `partition` = ? AND `last_seq` > ?)", []any{last.Partition, last.Partition, *last.LastSeq}
		} else {
			after = " AND (`partition` > ? OR `partition` = ? AND `last_seq` IS NULL AND `last_id` > ? OR `partition` = ? AND `last_seq` > ?)"
			args = []any{last.Partition, last.Partition, last.LastID, last.Partition, int64(math.MinInt64)}
		}
	}
}

// DeleteTopicRemainder 在事务 tx 中删除 DeleteTopicMessages 之后剩余的少量消息。
// 调用前须已在 tx 中取得 Topic 行的排他锁，此后提交的写入都会因 Topic 不存在而失败。
//
// 先用普通查询取出已提交的行，再按主键删除。直接按 Topic 删除会碰到正在等待上述锁的写入方尚未提交的行，与它们反复死锁，
// 写入频繁时一直删不完；REPEATABLE READ 下还会锁住索引间隙，使其他 Topic 的发送停顿
func DeleteTopicRemainder(tx *gorm.DB, topic string) error {
	for _, t := range []struct{ table, index string }{{MessagePO{}.TableName(), "idx_topic_created"}, {batchTable, "idx_consume"}} {
		var ids []int64
		if err := tx.Raw("SELECT `id` FROM "+t.table+" FORCE INDEX (`"+t.index+"`) WHERE `topic` = ?"+interfaces.NoSelectLimit, topic).Scan(&ids).Error; err != nil {
			return err
		}
		slices.Sort(ids)
		for chunk := range slices.Chunk(ids, idChunkSize) {
			if err := deleteByIDs(tx, t.table, chunk, "`topic` = ?", topic); err != nil {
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
			if err := deleteByIDs(tx, MessagePO{}.TableName(), chunk, owner, args...); err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(batchIDs, idChunkSize) {
			if err := deleteByIDs(tx, batchTable, chunk, owner, args...); err != nil {
				return err
			}
		}
		return nil
	}
	tx := db.WithContext(ctx)
	return interfaces.RetryDeadlock(tx, func() error { return tx.Transaction(deleteAll) })
}

// deleteByIDs 按主键删除符合条件 where 的行。不用 DELETE ... WHERE id IN (...)：删除的行占全表比例较大时，
// 优化器会改为全表扫描，被其他未提交的写入阻塞，等待期间又会阻塞编号，且 FORCE INDEX 无法避免
func deleteByIDs(tx *gorm.DB, table string, ids []int64, where string, args ...any) error {
	return tx.Exec("DELETE d FROM JSON_TABLE('["+joinInts(ids)+"]', '$[*]' COLUMNS (`id` BIGINT PATH '$')) v STRAIGHT_JOIN "+table+" d FORCE INDEX (PRIMARY) ON d.`id` = v.`id` WHERE "+where, args...).Error
}

// AssignSeqs 实现说明：
//
// 自增 ID 在 INSERT 时分配、COMMIT 后才可见，按 ID 消费会越过“ID 更小但提交更晚”的消息。
// 因此消费位置使用 seq：只给已提交的批次编号，晚提交的批次稍后得到更大的 seq。
//
// 先用一条语句（同一快照）无锁读取计数器和待编号批次，再用一条语句写入编号并推进计数器，条件是计数器仍为读到的值：
//   - 计数行的行锁使编号串行，前一轮 seq 提交可见后才会分配下一轮，故不依赖 Leader 选举；
//   - 计数器未变说明读取之后没有其他实例编号过，待编号批次仍然有效；
//   - 起始 seq 不小于数据库当前时间（微秒）：异步复制下主库故障切换会使计数器回退到尚未复制的位置，
//     而运行中的消费者仍以切换前的 seq 为消费位置；若重复使用这些 seq，切换后写入的消息会被永久越过。
//   - 语句自动提交，锁不跨越网络往返。若改为普通的多语句事务，持锁期间主机断电会使所有实例约 15 秒无法编号。
//
// 编号后，idx_last_seq 中 NULL 的旧条目只是标记删除，由 purge 清除。备份、长报表等长事务会使 purge 停滞，旧条目随写入量累积；
// 若同时有未提交的写入，一致性读还要逐条回表判断可见性，空查也需数百毫秒。
// 此时改用 assignPurgeLagging，平时仍用只需一次往返的查询。
func (r *mysqlRepo) AssignSeqs(ctx context.Context, limit int) (n int, err error) {
	r.assignMu.Lock()
	defer r.assignMu.Unlock()
	err = interfaces.RetryBadSession(r.db.WithContext(ctx), func() error {
		assigned, err := r.assignSeqs(ctx, limit)
		n += assigned
		return err
	})
	return n, err
}

func (r *mysqlRepo) assignSeqs(ctx context.Context, limit int) (n int, err error) {
	// 删除 Topic 时可能死锁
	if !r.purgeLagging {
		start := time.Now()
		var elapsed time.Duration
		err = interfaces.RetryDeadlock(r.db.WithContext(ctx), func() (err error) {
			n, elapsed, err = r.assignPending(ctx, limit)
			return err
		})
		// 出错时也要判断：查询慢到超时的话，不切换就会一直超时，新消息永远无法编号
		if elapsed > purgeLagSuspected && (err != nil || start.After(r.nextPurgeLook)) {
			r.purgeLagging = true
		}
		if !interfaces.IsQueryTimeout(err) {
			return n, err
		}
	}
	err = interfaces.RetryDeadlock(r.db.WithContext(ctx), func() error {
		assigned, err := r.assignPurgeLagging(ctx, limit)
		n += assigned
		return err
	})
	return n, err
}

const (
	purgeLagSuspected = 5 * time.Millisecond // 查询待编号批次超过该耗时，可能是 purge 滞后，也可能只是网络慢
	purgeLagConfirmed = time.Millisecond     // 扣除网络往返后仍超过该耗时，才是 purge 滞后
	purgeLookInterval = 10 * time.Second     // 确认不是 purge 滞后之后，多久再检查一次
)

// assignPending 为待编号批次编号，elapsed 为查询待编号批次的耗时
func (r *mysqlRepo) assignPending(ctx context.Context, limit int) (n int, elapsed time.Duration, err error) {
	db := r.db.WithContext(ctx)
	for range 3 {
		start := time.Now()
		batches, counter, now, err := pendingBatches(db, limit)
		elapsed = time.Since(start)
		if err != nil || len(batches) == 0 {
			return 0, elapsed, err
		}
		stmt, _ := assignSeqsSQL(interfaces.LockWaitHint(ctx), batches, counter, max(counter, now))
		result := db.Exec(stmt)
		if result.Error != nil {
			return 0, elapsed, result.Error
		}
		if result.RowsAffected > 0 {
			return len(batches), elapsed, nil
		}
		// 其他实例抢先完成了一轮编号，重新读取
	}
	return 0, elapsed, nil
}

const (
	lagPageSize       = 10_000 // assignPurgeLagging 每轮至少处理的候选数
	snapshotChunkSize = 5_000  // 单条 SQL 中查询的候选数
)

// assignPurgeLagging 在 purge 滞后时为待编号批次编号。
//
// 先以 READ UNCOMMITTED 查出候选 ID：该隔离级别直接跳过标记删除的条目，不回表判断可见性。
// 候选可能含未提交的批次，再用一次快照读按主键取出其中已提交的，之后与 assignPending 相同。
//
// 若批次 A 先于 B 写入（同一事务中，或同一生产者先后发送），则 A 必须先编号或同时编号，否则消息会乱序。为此：
//   - 候选中有 B 就必须有 A，见 lagCandidates；
//   - 是否已提交由同一个快照判断。**不能逐行加锁（SKIP LOCKED）判断**：事务在扫描途中提交时，A 已被跳过，B 却能锁住；
//   - 每轮都从头查找候选。接着上一轮的位置继续的话，事务在两轮之间提交时，A 在上一轮未提交，B 却会在这一轮编号。
func (r *mysqlRepo) assignPurgeLagging(ctx context.Context, limit int) (int, error) {
	assigned := 0
	for {
		serverID, ids, more, slow, err := r.lagCandidates(ctx, r.lagPage)
		if err != nil {
			return assigned, err
		}
		n, err := r.assignCommitted(ctx, serverID, ids, limit)
		assigned += n
		if err != nil {
			return assigned, err
		}
		if !more {
			r.lagPage = max(lagPageSize, 2*(len(ids)-n)) // 下次一轮即可越过仍未提交的批次
			if !slow {
				r.purgeLagging, r.nextPurgeLook = false, time.Now().Add(purgeLookInterval)
			}
			return assigned, nil
		}
		if n < len(ids)/2 { // 本页大多是未提交的批次，扩大范围以找到其后已提交的
			r.lagPage *= 2
		}
	}
}

// lagCandidates 返回待编号批次的 ID（含未提交的），按 ID 升序。超过 size 个时只返回最小的约 size 个，more 为 true。
//
// 查询期间持有计数行的锁：其他实例正在编号的批次不会出现在结果中，若它随后回滚，就会给更晚提交的批次先编号。
//
// 按 ID 降序扫描：扫描到 B 时，先于它写入的 A 已经存在且 ID 更小，稍后必能扫描到。升序扫描则可能先经过 A 的位置，之后 A、B 才写入。
//
// serverID 为查询时所在的数据库实例，候选只对它有效：其上较早的批次可能已编号，因而不在候选中，编号却随异步复制的故障切换丢失
func (r *mysqlRepo) lagCandidates(ctx context.Context, size int) (serverID string, ids []int64, more, slow bool, err error) {
	const pending = " FROM " + batchTable + " FORCE INDEX (`idx_last_seq`) WHERE `last_seq` IS NULL"
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		ids, more = nil, false
		start := time.Now()
		var counter []struct {
			ServerID string `gorm:"column:server_id"`
			Bad      bool   `gorm:"column:bad"`
		}
		if err := tx.Raw("SELECT " + interfaces.LockWaitHint(ctx) + "@@server_uuid AS server_id, " + interfaces.BadSession + " AS bad FROM " + SequencePO{}.TableName() + " WHERE `id` = 1 LIMIT 1 FOR UPDATE").Scan(&counter).Error; err != nil {
			return err
		}
		if len(counter) == 0 {
			return errNoSequenceCounter
		}
		if counter[0].Bad {
			return interfaces.ErrBadSession
		}
		serverID = counter[0].ServerID
		roundTrip := time.Since(start)
		start = time.Now()
		if err := tx.Exec("DO 0").Error; err != nil {
			return err
		}
		roundTrip = min(roundTrip, time.Since(start)) // 取两次中较短的，避免偶尔的网络延迟使 slow 误判为 false
		start = time.Now()
		// 不能用参数：默认的 DSN 下带参数的语句需要两次往返，网络延迟会被当作 purge 滞后
		if err := tx.Raw("SELECT `id`" + pending + " ORDER BY `id` DESC LIMIT " + strconv.Itoa(size+1)).Scan(&ids).Error; err != nil {
			return err
		}
		slow = time.Since(start)-roundTrip >= purgeLagConfirmed
		if len(ids) <= size {
			return nil
		}
		more = true
		var maxID int64
		if err := tx.Raw("SELECT MAX(`id`) FROM (SELECT `id`"+pending+" ORDER BY `id` ASC LIMIT ?) t", size).Scan(&maxID).Error; err != nil {
			return err
		}
		ids = nil
		return tx.Raw("SELECT `id`"+pending+" AND `id` <= ? ORDER BY `id` DESC", maxID).Scan(&ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadUncommitted})
	slices.Reverse(ids)
	return serverID, ids, more, slow, err
}

// assignCommitted 为 ids 中已提交且未编号的批次按 ID 顺序编号，每条语句最多 limit 个。所在的数据库实例已不是 serverID 时不编号
func (r *mysqlRepo) assignCommitted(ctx context.Context, serverID string, ids []int64, limit int) (assigned int, err error) {
	if len(ids) == 0 {
		return 0, nil
	}
	var batches []BatchPO
	var state struct {
		NextSeq  int64  `gorm:"column:next_seq"`
		NowUs    int64  `gorm:"column:now_us"`
		ServerID string `gorm:"column:server_id"`
		Bad      bool   `gorm:"column:bad"`
	}
	err = r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 事务内的查询共用首条查询建立的快照
		if err := tx.Raw("SELECT `next_seq`, " + nowUs + " AS now_us, @@server_uuid AS server_id, " + interfaces.BadSession + " AS bad FROM " + SequencePO{}.TableName() + " WHERE `id` = 1 LIMIT 1").Scan(&state).Error; err != nil {
			return err
		}
		if state.Bad {
			return interfaces.ErrBadSession
		}
		if state.ServerID != serverID {
			return nil // 下次重新查找候选
		}
		for chunk := range slices.Chunk(ids, snapshotChunkSize) {
			var found []BatchPO
			if err := tx.Raw("SELECT `id`, `first_id`, `last_id` FROM " + batchTable + " FORCE INDEX (PRIMARY) WHERE `id` IN (" + joinInts(chunk) + ") AND `last_seq` IS NULL ORDER BY `id` ASC").
				Scan(&found).Error; err != nil {
				return err
			}
			batches = append(batches, found...)
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return 0, err
	}
	counter := state.NextSeq
	for chunk := range slices.Chunk(batches, limit) {
		stmt, next := assignSeqsSQL(interfaces.LockWaitHint(ctx), chunk, counter, max(counter, state.NowUs))
		result := r.db.WithContext(ctx).Exec(stmt)
		if result.Error != nil {
			return assigned, result.Error
		}
		if result.RowsAffected == 0 {
			return assigned, nil // 其他实例在快照之后编过号，下次重新读取
		}
		assigned += len(chunk)
		counter = next
	}
	return assigned, nil
}

// assignSeqsSQL 生成从 nextSeq 开始编号的语句，计数器已不是 counter 时不修改任何行。
// 各批次的 ID 区间互不重叠，整体平移同一偏移量即可得到互不重叠的 seq 区间；序号允许有空洞。
// next 为执行后计数器的值，hints 为优化器提示。
func assignSeqsSQL(hints string, batches []BatchPO, counter, nextSeq int64) (stmt string, next int64) {
	ids := make([]int64, len(batches))
	first, last := batches[0].FirstID, batches[0].LastID
	for i, b := range batches {
		ids[i] = b.ID
		first, last = min(first, b.FirstID), max(last, b.LastID)
	}
	// STRAIGHT_JOIN 保证先锁计数行再锁批次；FORCE INDEX 防止优化器选择全表扫描而被其他未提交的写入阻塞
	next = nextSeq + last - first + 1
	return fmt.Sprintf("UPDATE "+hints+SequencePO{}.TableName()+" s STRAIGHT_JOIN "+BatchPO{}.TableName()+" b FORCE INDEX (PRIMARY)"+
		" SET b.`last_seq` = b.`last_id` + %d, s.`next_seq` = %d"+
		" WHERE s.`id` = 1 AND s.`next_seq` = %d AND b.`id` IN (%s) AND b.`last_seq` IS NULL",
		nextSeq-first, next, counter, joinInts(ids)), next
}

func joinInts(ids []int64) string {
	var b strings.Builder
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(id, 10))
	}
	return b.String()
}

var errNoSequenceCounter = errors.New("message sequence counter is not initialized, run AdminClient.InitDB first")

// nowUs 数据库当前时间（Unix 微秒）。不用 UNIX_TIMESTAMP(NOW(6))：会话时区实行夏令时的话，回拨后的一小时内结果会少一小时
const nowUs = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6))"

// pendingBatches 返回待编号批次、来自同一快照的计数器，以及数据库当前时间（Unix 微秒）
func pendingBatches(db *gorm.DB, limit int) (batches []BatchPO, counter, now int64, err error) {
	var rows []struct {
		BatchPO
		NextSeq *int64 `gorm:"column:next_seq"`
		NowUs   int64  `gorm:"column:now_us"`
		Bad     bool   `gorm:"column:bad"`
	}
	// 限时 1 秒：长事务期间该查询可能需要数分钟，超时后由 AssignSeqs 换用 assignPurgeLagging
	err = db.Raw("SELECT /*+ MAX_EXECUTION_TIME(1000) */ `id`, `first_id`, `last_id`, (SELECT `next_seq` FROM "+SequencePO{}.TableName()+" WHERE `id` = 1) AS next_seq, "+nowUs+" AS now_us, "+interfaces.BadSession+" AS bad"+
		" FROM "+BatchPO{}.TableName()+" FORCE INDEX (`idx_last_seq`) WHERE `last_seq` IS NULL ORDER BY `id` ASC LIMIT ?", limit).Scan(&rows).Error
	if err != nil || len(rows) == 0 {
		return nil, 0, 0, err
	}
	if rows[0].Bad { // 会给未提交的批次编号
		return nil, 0, 0, interfaces.ErrBadSession
	}
	if rows[0].NextSeq == nil {
		return nil, 0, 0, errNoSequenceCounter
	}
	batches = make([]BatchPO, len(rows))
	for i, row := range rows {
		batches[i] = row.BatchPO
	}
	return batches, *rows[0].NextSeq, rows[0].NowUs, nil
}

// 编译时接口实现检查
var _ message.Repo = (*mysqlRepo)(nil)
