package messagerepo

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/pkg/utils"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/donutnomad/dbmq/logger"
	"github.com/donutnomad/gt"
	"github.com/samber/lo"
)

const (
	recentInterval = 20 * time.Millisecond // 没有新消息时的检查间隔
	recentTimeout  = 5 * time.Second       // 单次读取的时限
	recentBackoff  = time.Second           // 读取失败后的重试间隔
	recentBatches  = 100                   // 一次读取的批次数
	recentMaxLoad  = 2 << 20               // 一次读取的消息体总字节数。须能在时限内传输完，否则一直重复读取同一页；更大的批次不读取

	recentMaxAge   = 10 * time.Second // 消息在内存中保留的时间。已删除的 Topic 的消息在此期间仍可能被读到，因此不宜太长
	recentMaxBytes = 64 << 20         // 内存中的消息的总字节数
	recentStale    = 2 * time.Second  // 超过此时间没有读到最新的消息，则改为直接查询数据库
)

// Recent 把最近转发的消息保存在内存中：每条消息只从数据库读取一次，供所有消费组使用。
//
// 批次的 ID 在转发时持有计数行的锁期间分配，其顺序就是提交的顺序，因此按 ID 读取新批次不会遗漏。
//
// 每个分区记录一个位置 floor，其后的消息都在内存中。从不早于 floor 的位置拉取时不访问数据库；
// 其他的（落后较多、处理较慢或刚启动的消费者）从数据库读取，读完后即可确定或降低 floor。
type Recent struct {
	*mysqlRepo

	mu         sync.Mutex
	last       position  // 已读取到的批次
	loadedAt   time.Time // 最近一次成功读取的开始时间
	resets     int       // reset 的次数
	partitions map[types.PartitionInfo]*recentPartition
	loaded     []recentBatch // 在内存中的批次，按读取的顺序
	bytes      int64
	watchers   map[*Watcher]struct{}
}

type position struct {
	ID       int64  `gorm:"column:id"` // 没有任何批次时为 0
	LastSeq  int64  `gorm:"column:last_seq"`
	ServerID string `gorm:"column:server_id"`
}

type recentPartition struct {
	floor    int64
	messages []*message.Message // 按 seq 升序
}

type recentBatch struct {
	partition *recentPartition
	lastSeq   int64
	count     int
	bytes     int64
	at        time.Time
}

func NewRecent(db interfaces.DB) *Recent {
	return &Recent{mysqlRepo: &mysqlRepo{db: db}, partitions: make(map[types.PartitionInfo]*recentPartition), watchers: make(map[*Watcher]struct{})}
}

// recentKey 数据库按不区分大小写匹配 Topic，此处保持一致
func recentKey(topic string, partition uint) types.PartitionInfo {
	return types.PartitionInfo{Topic: utils.FoldCase(topic), Partition: partition}
}

// Run 持续读取新转发的消息，直到 ctx 取消
func (r *Recent) Run(ctx context.Context) {
	failed := false
	for ctx.Err() == nil {
		start := time.Now()
		more, err := r.load(ctx)
		if err != nil && ctx.Err() == nil {
			if !failed { // 每次故障只记录一次
				logger.GetLogger().Error("读取新消息失败，将持续重试", "component", "recent", "error", err)
			}
			gt.SleepCtx(ctx, recentBackoff)
		} else if !more {
			gt.SleepCtx(ctx, max(recentInterval, time.Since(start))) // 数据库变慢时降低频率
		}
		failed = err != nil
	}
}

// load 读取 last 之后的一页批次及其消息，返回是否可能还有
func (r *Recent) load(ctx context.Context) (more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, recentTimeout)
	defer cancel()
	start := time.Now()
	var rows []struct {
		BatchPO
		ServerID string `gorm:"column:server_id"`
	}
	// 包括 last 本身。它不存在或已改变时，说明已被清理，或主库切换、断电使最近的事务丢失，其后的批次可能使用更小的 ID
	err = r.db.WithContext(ctx).Raw("SELECT `id`, `topic`, `partition`, `first_id`, `last_id`, `size_bytes`, `last_seq`, @@server_uuid AS `server_id` FROM "+batchTable+
		" FORCE INDEX (PRIMARY) WHERE `id` >= ? ORDER BY `id` LIMIT ?", r.last.ID, recentBatches+1).Scan(&rows).Error
	if err != nil {
		return false, err
	}
	if r.last.ServerID == "" || len(rows) > 0 && rows[0].ServerID != r.last.ServerID ||
		r.last.ID > 0 && (len(rows) == 0 || rows[0].ID != r.last.ID || rows[0].LastSeq != r.last.LastSeq) {
		return true, r.reset(ctx, start)
	}
	if r.last.ID > 0 {
		rows = rows[1:]
	}
	more = len(rows) >= recentBatches

	var batches []BatchPO
	size := int64(0)
	for _, row := range rows {
		if n := loadSize(row.BatchPO); n <= recentMaxLoad { // 其余的由消费者拉取时查询数据库
			if size += n; size > recentMaxLoad {
				more = true
				break
			}
		}
		batches = append(batches, row.BatchPO)
	}
	messages, err := r.read(ctx, batches)
	if err != nil {
		return false, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for i, b := range batches {
		r.add(b, messages[i], start)
		r.last.ID, r.last.LastSeq = b.ID, b.LastSeq
	}
	r.loadedAt = start
	r.evict(start)
	for w := range r.watchers {
		w.notify(batches)
	}
	return more, nil
}

func loadSize(b BatchPO) int64 { return b.SizeBytes + (b.LastID-b.FirstID+1)*rowOverhead }

// read 返回各批次的消息，按 seq 升序；过大的批次为空
func (r *Recent) read(ctx context.Context, batches []BatchPO) ([][]*message.Message, error) {
	requests, pages := make([]message.FetchRequest, len(batches)), make([][]messageRef, len(batches))
	for i, b := range batches {
		requests[i] = message.FetchRequest{Topic: b.Topic, Partition: b.Partition, Limit: int(b.LastID - b.FirstID + 1)}
		if loadSize(b) <= recentMaxLoad {
			pages[i] = refsAfter([]BatchPO{b}, requests[i])
		}
	}
	found, err := r.findMessages(ctx, r.last.ServerID, requests, pages)
	if err != nil {
		return nil, err
	}
	messages := make([][]*message.Message, len(batches))
	for i, refs := range pages {
		for _, ref := range refs {
			if po := found[i][ref.id]; po != nil { // 可能已被手工删除
				m := ToDomain(po)
				m.Seq = ref.seq
				messages[i] = append(messages[i], m)
			}
		}
	}
	return messages, nil
}

// reset 清空内存，从最新的批次之后重新开始
func (r *Recent) reset(ctx context.Context, start time.Time) error {
	var last position
	err := r.db.WithContext(ctx).Raw("SELECT COALESCE(b.`id`, 0) AS `id`, COALESCE(b.`last_seq`, 0) AS `last_seq`, @@server_uuid AS `server_id`" +
		" FROM (SELECT 1) AS one LEFT JOIN " + batchTable + " b ON b.`id` = (SELECT MAX(`id`) FROM " + batchTable + ")").Scan(&last).Error
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last, r.loadedAt = last, start
	r.resets++
	r.partitions = make(map[types.PartitionInfo]*recentPartition)
	r.loaded, r.bytes = nil, 0
	for w := range r.watchers {
		w.notifyAll()
	}
	return nil
}

// add 加入一个批次，messages 为空表示没有读取。调用时须持有 mu
func (r *Recent) add(b BatchPO, messages []*message.Message, now time.Time) {
	key := recentKey(b.Topic, b.Partition)
	p := r.partitions[key]
	if p == nil {
		p = &recentPartition{floor: b.LastSeq - (b.LastID - b.FirstID) - 1}
		r.partitions[key] = p
	}
	if loadSize(b) > recentMaxLoad {
		p.floor = max(p.floor, b.LastSeq)
		return
	}
	p.messages = append(p.messages, messages...)
	r.loaded = append(r.loaded, recentBatch{partition: p, lastSeq: b.LastSeq, count: len(messages), bytes: loadSize(b), at: now})
	r.bytes += loadSize(b)
}

// evict 移除过期或超出总量的批次。调用时须持有 mu
func (r *Recent) evict(now time.Time) {
	n := 0
	for ; n < len(r.loaded) && (r.bytes > recentMaxBytes || now.Sub(r.loaded[n].at) > recentMaxAge); n++ {
		b := r.loaded[n]
		b.partition.messages = slices.Delete(b.partition.messages, 0, b.count)
		b.partition.floor = max(b.partition.floor, b.lastSeq)
		r.bytes -= b.bytes
	}
	r.loaded = slices.Delete(r.loaded, 0, n)
}

func (r *Recent) FetchBatch(ctx context.Context, serverID string, requests []message.FetchRequest) (messages []*message.Message, unread bool, err error) {
	messages, unread, before := r.fetch(serverID, requests)
	if before == nil {
		return messages, unread, nil
	}
	messages, unread, err = r.mysqlRepo.FetchBatch(ctx, serverID, requests)
	if err == nil && !unread {
		r.learn(serverID, before, requests, messages)
	}
	return messages, unread, err
}

// floors 查询数据库之前各分区的 floor，未知的不在其中
type floors struct {
	resets int
	known  map[types.PartitionInfo]int64
}

// fetch 从内存中拉取。需要查询数据库时 before 不为空
func (r *Recent) fetch(serverID string, requests []message.FetchRequest) (messages []*message.Message, unread bool, before *floors) {
	r.mu.Lock()
	defer r.mu.Unlock()

	hit := serverID == r.last.ServerID && time.Since(r.loadedAt) < recentStale
	before = &floors{resets: r.resets, known: make(map[types.PartitionInfo]int64, len(requests))}
	pages, refs := make([][]*message.Message, len(requests)), make([][]messageRef, len(requests))
	for i, req := range requests {
		key := recentKey(req.Topic, req.Partition)
		p := r.partitions[key]
		if p == nil {
			hit = false
			continue
		}
		before.known[key] = p.floor
		if hit = hit && req.AfterSeq >= p.floor; !hit {
			continue
		}
		start, _ := slices.BinarySearchFunc(p.messages, req.AfterSeq+1, func(m *message.Message, seq int64) int { return cmp.Compare(m.Seq, seq) })
		pages[i] = p.messages[start:]
		limit := min(len(pages[i]), req.Limit, max(maxFetchRefs/len(requests), 1))
		refs[i] = lo.Map(pages[i][:limit], func(m *message.Message, _ int) messageRef { return messageRef{size: int64(len(m.Body)) + rowOverhead} })
	}
	if !hit {
		return nil, false, before
	}
	if len(requests) == 0 {
		return nil, false, nil
	}
	for i, n := range takeWithin(refs, MaxFetchBytes) {
		for _, m := range pages[i][:n] {
			copied := *m
			copied.Topic = requests[i].Topic // 统一为请求的名称，保证确认时能对应到已分配的分区
			messages = append(messages, &copied)
		}
		unread = unread || n < len(pages[i])
	}
	return messages, unread, nil
}

// learn 从数据库 serverID 读完各分区之后，更新它们的 floor。before 为查询之前的
func (r *Recent) learn(serverID string, before *floors, requests []message.FetchRequest, messages []*message.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.resets != before.resets || serverID != r.last.ServerID {
		return
	}
	seqs := lo.GroupByMap(messages, func(m *message.Message) (types.PartitionInfo, int64) { return recentKey(m.Topic, m.Partition), m.Seq })
	for _, req := range requests {
		key := recentKey(req.Topic, req.Partition)
		floor, known := before.known[key]
		p := r.partitions[key]
		if known != (p != nil) || known && p.floor != floor {
			continue // 查询期间已改变
		}
		// 查询之后的消息都会读取到内存中；查询时除 messages 外，AfterSeq 之后没有其他消息
		end := req.AfterSeq
		for _, seq := range seqs[key] {
			if !known || seq <= floor {
				end = max(end, seq)
			}
		}
		if !known {
			r.partitions[key] = &recentPartition{floor: end}
		} else if end < floor {
			p.floor = end
		}
	}
}

// Watcher 接收若干分区的新消息通知
type Watcher struct {
	r          *Recent
	partitions map[types.PartitionInfo]types.PartitionInfo // 键为 recentKey

	ch      chan struct{}
	pending map[types.PartitionInfo]struct{} // 由 Recent.mu 保护
	all     bool                             // 同上
}

// Watch 开始监听，不再使用时须 Close
func (r *Recent) Watch(partitions []types.PartitionInfo) *Watcher {
	w := &Watcher{
		r:          r,
		partitions: lo.KeyBy(partitions, func(p types.PartitionInfo) types.PartitionInfo { return recentKey(p.Topic, p.Partition) }),
		ch:         make(chan struct{}, 1),
		pending:    make(map[types.PartitionInfo]struct{}),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.watchers[w] = struct{}{}
	return w
}

// C 有通知时可读，之后调用 Take
func (w *Watcher) C() <-chan struct{} { return w.ch }

// Take 返回上次调用之后有新消息的分区；为空表示不确定是哪些
func (w *Watcher) Take() []types.PartitionInfo {
	w.r.mu.Lock()
	defer w.r.mu.Unlock()
	partitions, all := lo.Keys(w.pending), w.all
	clear(w.pending)
	if w.all = false; all {
		return nil
	}
	return partitions
}

func (w *Watcher) Close() {
	w.r.mu.Lock()
	defer w.r.mu.Unlock()
	delete(w.r.watchers, w)
}

func (w *Watcher) notify(batches []BatchPO) {
	for _, b := range batches {
		if p, ok := w.partitions[recentKey(b.Topic, b.Partition)]; ok {
			w.pending[p] = struct{}{}
			w.wake()
		}
	}
}

func (w *Watcher) notifyAll() {
	w.all = true
	w.wake()
}

func (w *Watcher) wake() {
	select {
	case w.ch <- struct{}{}:
	default:
	}
}
