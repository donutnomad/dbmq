package messagerepo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

// scanned 已确认没有消息的范围：分区 p 没有 last_seq 在 (ends[p], seq] 之间的批次。创建后不再修改。
//
// 消费序号按可见的顺序递增（见 AssignSeqs），因此该结论一直成立，之后只需查出 seq 之后编号的批次，一次扫描即可得知哪些分区有新消息。
// 逐个分区查询则每个约需 20 微秒，消费者的分区多时，每条消息都要占用数据库数毫秒的 CPU。
//
// ends 只包含上次拉取时仍持有的分区，见 retain
type scanned struct {
	serverID string // 所在的数据库实例，切换后序号可能回退
	seq      int64
	ends     map[types.PartitionInfo]int64
	since    time.Time // 见 scannedMaxAge

	// 期间编号的批次过多时，逐个分区查询更快，暂停扫描一段时间；连续如此时加倍
	resumeAt time.Time
	pause    time.Duration
}

const (
	// scannedMaxAge 每隔这么久重新查询一次全部分区。用 SQL 修改过批次或计数器等意外情况下，结论可能不成立
	scannedMaxAge = time.Minute

	// maxScanned 分区更多时不再记录，单条语句最多 65535 个参数，见 addRecent
	maxScanned = 20_000

	minScanPause = time.Second
	maxScanPause = time.Minute
)

// scanLimit 查询 n 个分区时最多扫描的批次数，更多时逐个分区查询更快
func scanLimit(n int) int {
	return min(50+10*n, 1000)
}

// loadScanned 返回仍然有效的 scanned，没有时为 nil
func (r *mysqlRepo) loadScanned() *scanned {
	s := r.scanned.Load()
	if s == nil || time.Since(s.since) > scannedMaxAge {
		return nil
	}
	return s
}

// covers 是否只需扫描 seq 之后的批次，就能得知 req 有没有新消息
func (s *scanned) covers(req message.FetchRequest) bool {
	if s == nil || time.Now().Before(s.resumeAt) {
		return false
	}
	end, ok := s.ends[partitionOf(req)]
	return ok && req.AfterSeq >= end
}

// retain 只保留仍持有的分区。Topic 可能删除后以不同的大小写重建，数据库视为同一个：若新旧名称同时在 ends 中，
// 以旧名称写入的批次（生产者缓存着旧的元数据）就会归到旧名称，而当作新名称没有消息
func (s *scanned) retain(assigned []types.PartitionInfo) *scanned {
	if s == nil {
		return nil
	}
	held := lo.Keyify(assigned)
	ret := *s
	ret.ends = lo.PickBy(s.ends, func(p types.PartitionInfo, _ int64) bool { return lo.HasKey(held, p) })
	return &ret
}

// next 返回 seq 之前的范围：found 为期间编号的批次，涉及的分区不再列入
func (s *scanned) next(seq int64, found map[types.PartitionInfo][]BatchPO) *scanned {
	ends := maps.Clone(s.ends)
	for p, batches := range found {
		if end, ok := ends[p]; ok && slices.ContainsFunc(batches, func(b BatchPO) bool { return *b.LastSeq > end }) {
			delete(ends, p)
		}
	}
	return &scanned{serverID: s.serverID, seq: seq, ends: ends, since: s.since}
}

// paused 返回暂停扫描的副本
func (s *scanned) paused() *scanned {
	ret := *s
	ret.pause = min(max(2*s.pause, minScanPause), maxScanPause)
	ret.resumeAt = time.Now().Add(ret.pause)
	return &ret
}

func partitionOf(req message.FetchRequest) types.PartitionInfo {
	return types.PartitionInfo{Topic: req.Topic, Partition: req.Partition}
}

// batchQuery 用 UNION ALL 把对批次表的几种查询合并为一条语句：只需一次往返，并且读取的是同一个快照
type batchQuery struct {
	selects []string
	args    []any
	limit   int // 扫描的批次数上限，0 表示没有扫描
}

type batchRow struct {
	Idx     int `gorm:"column:idx"`
	BatchPO `gorm:"embedded"`
}

// batchRow.Idx 不小于 0 时为 addPartition 的 idx，否则：
const (
	idxServerChanged = -1 - iota // 不是指定的实例，见 connCheck
	idxBadSession                // 见 badSession
	idxCounter                   // last_seq 为已分配的最大序号
	idxScanned                   // addScan 查到的批次
	idxPending                   // addPending 查到的批次
	idxOther                     // 上述两种批次中其他 Topic 的
)

const batchColumns = "`topic`, `partition`, `first_id`, `last_id`, `last_seq`, `size_bytes`"

func newBatchQuery(serverID string) *batchQuery {
	q := &batchQuery{}
	idx, where, args := connCheck(serverID)
	q.add("SELECT "+idx+" AS idx, '' AS `topic`, 0 AS `partition`, 0 AS `first_id`, 0 AS `last_id`, 0 AS `last_seq`, 0 AS `size_bytes` FROM DUAL WHERE "+where, args...)
	q.add("SELECT ?, '', 0, 0, 0, `next_seq` - 1, 0 FROM "+SequencePO{}.TableName()+" WHERE `id` = 1", idxCounter)
	return q
}

// connCheck 核对语句所在的连接：不能用于拉取时，该分支返回一行，idx 为原因，否则没有结果，因此不增加往返。
// 每条语句都须核对：连接池中的各条连接可能不同；若读取位置之后才切换，新实例上同一 ID 可能是其他消息。
// 须是 UNION ALL 的第一个分支，否则会被 sql_select_limit 截去。serverID 为空则不核对实例
func connCheck(serverID string) (idx, where string, args []any) {
	idx, where = fmt.Sprintf("IF(%s, %d, %d)", badSession, idxBadSession, idxServerChanged), badSession
	if serverID != "" {
		where, args = where+" OR @@server_uuid <> ?", []any{serverID}
	}
	return idx, where, args
}

// badSession 会造成漏读的会话设置：
//   - READ UNCOMMITTED：编号执行到一半时，会先读到较大的 seq 或已推进的计数器，较小的 seq 会被永久越过
//   - sql_select_limit：查询结果被截断而不报错，没有返回的消息会被当作不存在
const badSession = "(@@transaction_isolation = 'READ-UNCOMMITTED' OR @@sql_select_limit < 18446744073709551615)"

var errBadSession = errors.New("a database connection uses transaction isolation READ-UNCOMMITTED or sql_select_limit, which would lose messages: " +
	"use READ-COMMITTED or REPEATABLE-READ, add sql_select_limit=18446744073709551615 to the DSN if it is set globally, and do not change them with SET SESSION on a shared connection pool")

func (q *batchQuery) add(query string, args ...any) {
	q.selects = append(q.selects, "("+query+")")
	q.args = append(q.args, args...)
}

// addPartition 查询 req.AfterSeq 之后的批次，最多 Limit+1 个，见 nextRefs
func (q *batchQuery) addPartition(idx int, req message.FetchRequest) {
	q.add("SELECT ?, '', 0, `first_id`, `last_id`, `last_seq`, `size_bytes` FROM "+batchTable+" FORCE INDEX (`idx_consume`)"+
		" WHERE `topic` = ? AND `partition` = ? AND `last_seq` > ? ORDER BY `last_seq` ASC LIMIT ?",
		idx, req.Topic, req.Partition, req.AfterSeq, uint64(req.Limit)+1)
}

// addScan 查询 s.seq 之后编号的批次，包括其他 Topic 的，超过 limit 个时多返回一个
func (q *batchQuery) addScan(s *scanned, limit int) {
	q.limit = limit
	q.addRecent(s, idxScanned, "FORCE INDEX (`idx_last_seq`) WHERE `last_seq` > ? ORDER BY `last_seq` ASC LIMIT ?", s.seq, limit+1)
}

// addPending 查询最近的批次中尚未编号的
func (q *batchQuery) addPending(s *scanned) {
	q.addRecent(s, idxPending, "FORCE INDEX (PRIMARY) WHERE `id` > (SELECT MAX(`id`) FROM "+batchTable+") - ? AND `last_seq` IS NULL", recentBatches)
}

// addRecent 由数据库判断是否为 s 中的 Topic：名称只差大小写、重音等也视为相同，见 group
func (q *batchQuery) addRecent(s *scanned, idx int, where string, args ...any) {
	topics := lo.Uniq(lo.MapToSlice(s.ends, func(p types.PartitionInfo, _ int64) any { return p.Topic }))
	q.add("SELECT IF(`topic` IN ("+strings.Join(lo.RepeatBy(len(topics), func(int) string { return "?" }), ", ")+"), ?, ?), "+batchColumns+" FROM "+batchTable+" "+where,
		slices.Concat(topics, []any{idx, idxOther}, args)...)
}

// run 执行查询，seq 为快照中已分配的最大序号，尚未初始化时为 0
func (q *batchQuery) run(db *gorm.DB) (rows []batchRow, seq int64, err error) {
	if err := db.Raw(strings.Join(q.selects, " UNION ALL "), q.args...).Scan(&rows).Error; err != nil {
		return nil, 0, err
	}
	for _, row := range rows {
		switch row.Idx {
		case idxServerChanged:
			return nil, 0, message.ErrServerChanged
		case idxBadSession:
			return nil, 0, errBadSession
		case idxCounter:
			seq = *row.LastSeq
		}
	}
	return rows, seq, nil
}

// group 按分区归类 addScan、addPending 查到的批次。
// 批次过多，或 Topic 名称与 s 中的不完全相同（如删除后以不同的大小写重建）而无法对应到分区时，ok 为 false，须逐个分区查询
func (q *batchQuery) group(s *scanned, rows []batchRow) (found map[types.PartitionInfo][]BatchPO, pending map[types.PartitionInfo]bool, ok bool) {
	topics := make(map[string]bool)
	for p := range s.ends {
		topics[p.Topic] = true
	}
	found, pending = make(map[types.PartitionInfo][]BatchPO), make(map[types.PartitionInfo]bool)
	n := 0
	for _, row := range rows {
		if row.Idx != idxScanned && row.Idx != idxPending && row.Idx != idxOther {
			continue
		}
		if row.LastSeq != nil {
			n++
		}
		if row.Idx == idxOther {
			continue
		}
		if !topics[row.Topic] {
			return nil, nil, false
		}
		p := types.PartitionInfo{Topic: row.Topic, Partition: row.Partition}
		if row.Idx == idxPending {
			pending[p] = true
		} else {
			found[p] = append(found[p], row.BatchPO)
		}
	}
	return found, pending, n <= q.limit
}

// nextRefs 返回各分区 AfterSeq 之后最多 Limit+1 条消息的位置，按 seq 升序。多出的一条只用来判断是否还有：
// 恰好 Limit 条时不能当作还有，否则 Limit 很小时，消费者会一直以为有积压（见 ConsumerActor.spaceOut）。
//
// 已知此前没有消息的分区用一次扫描查出（见 scanned），其余的逐个查询，合并为一条语句：各分支仍各自只读索引中的所需部分，
// 数据库的工作量不变，但网络往返次数不再随分区数增长；否则分区多且网络延迟高的消费者会一直超过 PollFetchTimeout，永远无法消费。
func (r *mysqlRepo) nextRefs(ctx context.Context, serverID string, assigned []types.PartitionInfo, requests []message.FetchRequest) ([][]messageRef, error) {
	known := r.loadScanned().retain(assigned)
	if known != nil && known.serverID != serverID {
		known = nil
	}
	var covered, rest []int
	for i, req := range requests {
		if known.covers(req) {
			covered = append(covered, i)
		} else {
			rest = append(rest, i)
		}
	}
	next := &scanned{serverID: serverID, seq: math.MaxInt64, ends: make(map[types.PartitionInfo]int64), since: time.Now()}
	if known != nil {
		next.since, next.pause, next.resumeAt = known.since, known.pause, known.resumeAt
	}
	batches := make([][]BatchPO, len(requests))
	for len(covered)+len(rest) > 0 {
		q, scan := newBatchQuery(serverID), covered
		if len(scan) > 0 {
			q.addScan(known, scanLimit(len(scan)))
		}
		chunk := rest[:min(fetchChunkSize, len(rest))]
		covered, rest = nil, rest[len(chunk):]
		for _, i := range chunk {
			q.addPartition(i, requests[i])
		}
		rows, seq, err := q.run(r.db.WithContext(ctx))
		if err != nil {
			return nil, err
		}
		seq = min(seq, next.seq) // 以最早的快照为准
		next.seq = seq
		for _, row := range rows {
			if row.Idx >= 0 {
				batches[row.Idx] = append(batches[row.Idx], row.BatchPO)
			}
		}
		if len(scan) == 0 {
			continue
		}
		if found, _, ok := q.group(known, rows); ok {
			next = known.next(seq, found)
			for _, i := range scan {
				batches[i] = found[partitionOf(requests[i])]
			}
		} else {
			rest = append(rest, scan...)
			paused := known.paused()
			next.pause, next.resumeAt = paused.pause, paused.resumeAt
		}
	}
	pages := make([][]messageRef, len(requests))
	for i, req := range requests {
		slices.SortFunc(batches[i], func(a, b BatchPO) int { return cmp.Compare(*a.LastSeq, *b.LastSeq) })
		pages[i] = refsAfter(batches[i], req)
		p, n := partitionOf(req), len(pages[i])
		if n > req.Limit { // 还有没查出的
			continue
		}
		if _, ok := next.ends[p]; n > 0 {
			next.ends[p] = pages[i][n-1].seq
		} else if !ok {
			next.ends[p] = req.AfterSeq
		}
	}
	if serverID != "" {
		r.scanned.Store(lo.Ternary(len(next.ends) <= maxScanned, next, nil))
	}
	return pages, nil
}

// refsAfter 返回 batches（按 seq 升序）中 AfterSeq 之后最多 Limit+1 条消息的位置
func refsAfter(batches []BatchPO, req message.FetchRequest) []messageRef {
	var refs []messageRef
	for _, b := range batches {
		firstSeq := *b.LastSeq - (b.LastID - b.FirstID)
		size := b.SizeBytes/(b.LastID-b.FirstID+1) + rowOverhead // 批次只记录总大小，取平均值
		for seq := max(firstSeq, req.AfterSeq+1); seq <= *b.LastSeq; seq++ {
			if len(refs) > req.Limit {
				return refs
			}
			refs = append(refs, messageRef{id: b.LastID - (*b.LastSeq - seq), seq: seq, size: size})
		}
	}
	return refs
}
