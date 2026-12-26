//go:build integration

package regression

import (
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func serverUUID(t *testing.T, db *gorm.DB) (id string) {
	require.NoError(t, db.Raw("SELECT @@server_uuid").Scan(&id).Error)
	return id
}

// partitionsIn 返回 requests 中的分区
func partitionsIn(requests []message.FetchRequest) []types.PartitionInfo {
	return lo.Map(requests, func(r message.FetchRequest, _ int) types.PartitionInfo {
		return types.PartitionInfo{Topic: r.Topic, Partition: r.Partition}
	})
}

func idsByPartition(ms []*message.Message) map[types.PartitionInfo][]int64 {
	ret := make(map[types.PartitionInfo][]int64)
	for _, m := range ms {
		p := types.PartitionInfo{Topic: m.Topic, Partition: m.Partition}
		ret[p] = append(ret[p], m.ID)
	}
	return ret
}

// 只扫描上次之后编号的批次时，结果须与逐个分区查询相同：并发写入，事务随机推迟提交或回滚；随机拉取部分分区，提交全部、部分或不提交；
// 分区由其他消费者持有过而位置变大，或位置被改小；偶尔一次编号的批次超过扫描的上限
func TestFetch_ScanMatchesFullQuery(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	server := serverUUID(t, db)
	const partitions = 4
	topics := []string{"a", "b", "c"}
	for _, topic := range append(topics, "other") {
		createTopic(t, db, topic, partitions, nil)
	}
	duration := 5 * time.Second
	if s := os.Getenv("DBMQ_TEST_SCAN_SECONDS"); s != "" {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)
		duration = time.Duration(n) * time.Second
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	t.Cleanup(func() {
		close(stop)
		wg.Wait()
	})
	loop := func(f func()) {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					f()
				}
			}
		})
	}
	batch := func(topic string) []*message.Message {
		partition := uint(rand.IntN(partitions))
		return lo.Times(1+rand.IntN(4), func(int) *message.Message {
			return &message.Message{Topic: topic, Partition: partition, Body: []byte("1")}
		})
	}
	rollback := errors.New("rollback")
	for range 4 {
		loop(func() {
			err := db.Transaction(func(tx *gorm.DB) error {
				for range 1 + rand.IntN(3) {
					if err := messagerepo.New(tx).CreateBatch(bg, batch(lo.Sample(append(topics, "other")))); err != nil {
						return err
					}
				}
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
				return lo.Ternary(rand.IntN(5) == 0, rollback, nil)
			})
			assert.True(t, err == nil || errors.Is(err, rollback), err)
			time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
		})
	}
	numberer := messagerepo.New(db)
	loop(func() {
		_, err := numberer.AssignSeqs(bg, 1000)
		assert.NoError(t, err)
		time.Sleep(time.Duration(rand.IntN(5)) * time.Millisecond)
	})

	full := func(requests []message.FetchRequest) (map[types.PartitionInfo][]int64, bool) {
		plain := messagerepo.New(db) // 没有上次的记录，逐个分区查询
		found, err := plain.HasNew(bg, requests)
		require.NoError(t, err)
		ms, _, err := plain.FetchBatch(bg, "", nil, requests)
		require.NoError(t, err)
		return idsByPartition(ms), found
	}
	repo := messagerepo.New(db)
	position := make(map[types.PartitionInfo]int64)
	fetched, rounds := 0, 0
	for deadline := time.Now().Add(duration); time.Now().Before(deadline); rounds++ {
		var requests []message.FetchRequest
		var assigned []types.PartitionInfo
		share := rand.IntN(4)             // 其余的分区有未提交的消息，不拉取
		rebalanced := rand.IntN(200) == 0 // 或已移交给其他消费者，以后又移回
		for _, topic := range topics {
			for p := range uint(partitions) {
				info := types.PartitionInfo{Topic: topic, Partition: p}
				fetch := rand.IntN(4) >= share
				if fetch || !rebalanced {
					assigned = append(assigned, info)
				}
				if fetch {
					requests = append(requests, message.FetchRequest{Topic: topic, Partition: p, AfterSeq: position[info], Limit: lo.Sample([]int{1, 3, 100})})
				}
			}
		}
		if len(requests) == 0 {
			continue
		}
		switch rand.IntN(300) {
		case 0:
			for range 30 {
				require.NoError(t, repo.CreateBatch(bg, slices.Concat(batch("other"), batch("a"), batch("other"), batch("b"), batch("other"), batch("c"), batch("other"))))
			}
			waitNumbered(t, db)
		case 1:
			moved := lo.Sample(requests)
			p := types.PartitionInfo{Topic: moved.Topic, Partition: moved.Partition}
			moved.Limit = 1000
			ms, _, err := messagerepo.New(db).FetchBatch(bg, "", nil, []message.FetchRequest{moved})
			require.NoError(t, err)
			if len(ms) > 0 {
				position[p] = lo.Sample(ms).Seq
			}
			continue
		case 2:
			position[lo.Sample(lo.Keys(position))] -= int64(rand.IntN(1_000_000))
			continue
		}
		before, hadNew := full(requests)
		found, err := repo.HasNew(bg, requests)
		require.NoError(t, err)
		ms, _, err := repo.FetchBatch(bg, server, assigned, requests)
		require.NoError(t, err)
		after, hasNew := full(requests)
		require.True(t, found || !hadNew, "有新消息却没有查到")
		require.True(t, hasNew || !found, "没有新消息却报告有")
		got := idsByPartition(ms)
		for _, req := range requests {
			p := types.PartitionInfo{Topic: req.Topic, Partition: req.Partition}
			require.Subset(t, got[p], before[p], "%v 漏读了消息", p)
			require.Subset(t, after[p], got[p], "%v 读到了不该有的消息", p)
			require.IsIncreasing(t, append([]int64{0}, seqsByPartition(ms, p)...))
			fetched += len(got[p])
		}
		for p, seqs := range lo.GroupBy(ms, func(m *message.Message) types.PartitionInfo {
			return types.PartitionInfo{Topic: m.Topic, Partition: m.Partition}
		}) {
			if n := rand.IntN(len(seqs) + 1); n > 0 && rand.IntN(3) > 0 {
				position[p] = seqs[lo.Ternary(rand.IntN(2) == 0, n, len(seqs))-1].Seq
			}
		}
	}
	t.Logf("%d 轮，读到 %d 条", rounds, fetched)
}

func seqsByPartition(ms []*message.Message, p types.PartitionInfo) []int64 {
	return lo.FilterMap(ms, func(m *message.Message, _ int) (int64, bool) {
		return m.Seq, m.Topic == p.Topic && m.Partition == p.Partition
	})
}

// 拉取过一次之后，检查全部分区不再逐个查询，否则分区多的消费者每收到一条消息都要占用数据库数毫秒的 CPU。
func TestFetch_ScanInsteadOfEachPartition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	server := serverUUID(t, db)
	const partitions = 150
	createTopic(t, db, "t", partitions, nil)
	createTopic(t, db, "other", 1, nil)

	perPartition := 0
	log := &sqlHook{Interface: logger.Default.LogMode(logger.Silent), fn: func(sql string, _ time.Duration) {
		perPartition += strings.Count(sql, "FORCE INDEX (`idx_consume`)")
	}}
	queried := func() (n int) {
		n, perPartition = perPartition, 0
		return n
	}
	repo := messagerepo.New(db.Session(&gorm.Session{Logger: log}))
	requests := lo.Times(partitions, func(i int) message.FetchRequest {
		return message.FetchRequest{Topic: "t", Partition: uint(i), Limit: 10}
	})
	fetch := func() []*message.Message {
		t.Helper()
		ms, _, err := repo.FetchBatch(bg, server, partitionsIn(requests), requests)
		require.NoError(t, err)
		return ms
	}
	hasNew := func() bool {
		t.Helper()
		found, err := repo.HasNew(bg, requests)
		require.NoError(t, err)
		return found
	}
	require.Empty(t, fetch())
	require.Equal(t, partitions, queried())

	for i := range 3 {
		require.False(t, hasNew())
		require.NoError(t, repo.CreateBatch(bg, []*message.Message{{Topic: "t", Partition: 7, Body: []byte("1")}, {Topic: "other", Body: []byte("1")}}))
		require.True(t, hasNew(), "尚未编号的也算")
		require.Empty(t, fetch())
		assignAll(t, db)
		if i == 1 {
			require.True(t, hasNew())
		}
		ms := fetch()
		require.Len(t, ms, 1)
		requests[7].AfterSeq = ms[0].Seq
		require.LessOrEqual(t, queried(), 1)
	}

	// 期间编号的批次过多时改为逐个查询
	for range 1100 {
		require.NoError(t, repo.CreateBatch(bg, []*message.Message{{Topic: "other", Body: []byte("1")}}))
	}
	require.NoError(t, repo.CreateBatch(bg, []*message.Message{{Topic: "t", Partition: 9, Body: []byte("1")}}))
	assignAll(t, db)
	require.True(t, hasNew())
	require.Len(t, fetch(), 1)
	require.GreaterOrEqual(t, queried(), partitions)
}

// 没有读完的分区移交给其他消费者，处理了一部分之后又移交回来，须继续读取其余的
func TestFetch_ScanAfterHandover(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	createTopic(t, db, "t", 1, nil)
	send(t, newProducer(t, db), "t", 6)
	assignAll(t, db)
	seqs := seqsOf(t, db, "t", 0)
	require.Len(t, seqs, 6)
	repo := messagerepo.New(db)
	for _, step := range []struct{ position, limit, want int }{{0, 1, 1}, {3, 1, 1}, {5, 10, 1}, {6, 10, 0}, {2, 10, 4}} {
		req := message.FetchRequest{Topic: "t", Limit: step.limit}
		if step.position > 0 {
			req.AfterSeq = seqs[step.position-1]
		}
		ms, _, err := repo.FetchBatch(bg, serverUUID(t, db), []types.PartitionInfo{{Topic: "t"}}, []message.FetchRequest{req})
		require.NoError(t, err)
		require.Len(t, ms, step.want, "%+v", step)
	}
}

// 数据库按不区分大小写匹配 Topic。批次中的名称与请求的不同时不能漏掉：Topic 删除后可以用不同的大小写重建，
// 之后生产者缓存的元数据过期之前，仍以旧名称写入；消费者还持有其他 Topic 的分区时，保留着上次拉取的记录。
func TestFetch_ScanTopicRenamed(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	server := serverUUID(t, db)
	createTopic(t, db, "orders", 2, nil)
	createTopic(t, db, "x", 1, nil)
	repo := messagerepo.New(db)
	requests := func(name string) []message.FetchRequest {
		return []message.FetchRequest{{Topic: name, Limit: 10}, {Topic: name, Partition: 1, Limit: 10}, {Topic: "x", Limit: 10}}
	}
	fetch := func(name string) []*message.Message {
		t.Helper()
		ms, _, err := repo.FetchBatch(bg, server, partitionsIn(requests(name)), requests(name))
		require.NoError(t, err)
		return ms
	}
	require.Empty(t, fetch("orders"))
	written := 0
	for _, name := range []string{"Orders", "ORDERS", "orders"} {
		require.NoError(t, db.Exec("UPDATE mq_topics SET topic_name = ? WHERE topic_name = ?", name, name).Error)
		require.Len(t, fetch(name), written)
		for _, producer := range []string{"orders", "Orders"} {
			require.NoError(t, repo.CreateBatch(bg, []*message.Message{{Topic: producer, Partition: 1, Body: []byte("1")}}))
			written++
			for range 2 { // 编号之前、之后
				found, err := repo.HasNew(bg, requests(name))
				require.NoError(t, err)
				require.True(t, found)
				assignAll(t, db)
			}
			ms := fetch(name)
			require.Len(t, ms, written, "请求 %s，写入 %s", name, producer)
			require.Equal(t, name, ms[0].Topic)
		}
	}
}
