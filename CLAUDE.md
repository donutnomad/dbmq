# CLAUDE.md

这个文件为在此代码库中工作的Claude Code (claude.ai/code)提供指导。

**先遵守 `AGENTS.md` 中的硬性约束**：只保证至少一次投递，重复投递不是 BUG，禁止为防止重复执行增加代码。

@AGENTS.md

## 开发命令

### 构建和测试
```bash
# 运行示例
make super

# 运行所有测试
go test ./...

# 运行集成测试（需要MySQL和Redis）
go test -tags=integration ./...

# 前端开发
cd dashboard-ui
npm run dev      # 开发服务器
npm run build    # 生产构建
npm run lint     # ESLint检查
```

### 代码生成

修改 API 定义后需要重新生成代码：

```bash
# 重新生成 API 路由代码（修改 dbmqapi/*.go 中的 @GET/@POST 注解后）
cd dbmqapi
go tool gogen ./...
```

**正确示例**：

```go
// ConsumerGroupAPI 消费组管理 API
// @TAG(Consumer-Group)
type ConsumerGroupAPI interface {
    // List 获取消费组列表
    // @GET(/api/v1/consumer-groups)  ← 完整路径，无尾部斜杠
    List(ctx context.Context) ([]ConsumerGroupResp, error)
}
```
### 测试脚本

```bash
# 测试 API 路由是否正确（不带尾部斜杠）
./test-routes.sh

# 测试 CORS 配置
./test-cors.sh

# 重启演示服务
./restart-demo.sh
```

### 数据库设置
`internal/migrations/create_tables.sql` 包含完整的MySQL表结构定义。集成测试需要运行中的MySQL和Redis实例。

不依赖 Docker 的回归测试（每个用例使用独立临时库）：
```bash
DBMQ_TEST_MYSQL_DSN='user:pass@tcp(host:3306)/' DBMQ_TEST_REDIS_ADDR='host:6379' \
  go test -tags=integration -parallel 6 -v ./tests/regression/
```
另设 `DBMQ_TEST_REDIS_CLUSTER_ADDRS='host:7000,host:7001'` 可运行 Redis Cluster 用例，未设置则跳过。

### 从旧版（按消息 ID 消费）升级

表 `mq_consumer_group_consumption_progress` 存在即为旧版结构，`InitDB` 会拒绝执行。必须停机迁移：

1. 停止所有生产者、消费者、协调器，备份数据库
2. `DBMQ_MYSQL_DSN='user:pass@tcp(host:3306)/dbname' go run ./cmd/dbmq-migrate up`（可重复执行，中断后重跑即可）
3. 部署并启动新版

回滚：停止所有服务，执行 `go run ./cmd/dbmq-migrate down`，再启动旧版。

注意：
- 迁移账号需要这些表的 SELECT、INSERT、UPDATE、DELETE、CREATE、ALTER、DROP 权限；按表授权的，还须为服务账号授予 `mq_message_batches`、`mq_message_sequence`、`mq_consumer_group_progress`、`mq_coordinator_leader_lock_members` 的读写权限。缺少权限会使迁移中途报错，此时旧版已无法写入，补齐后重跑即可
- 迁移前确保空闲磁盘不少于 `mq_messages` 表文件的 3 倍，并结束长查询和备份，否则 DDL 会一直等待元数据锁
- 存在未正常下线的消费者或选主记录时，会先观察 10 秒，心跳或锁仍在更新则拒绝执行；`HeartbeatInterval` 大于 10 秒的消费者、使用自定义 `LockTable` 的协调器无法发现，需人工确认
- 生产者没有心跳，工具无法检查；漏停的旧版生产者在迁移开始后写入会报错
- 漏停的旧版消费者会参与分区分配却无法消费，分给它的分区会一直积压：迁移后若有消费组不消费，先检查 `mq_consumer_heartbeats` 中是否有旧版实例
- 用 Ctrl-C 或 SIGTERM 中断时，工具会让数据库终止正在执行的语句；`kill -9` 则不会，需等它执行完才能重跑
- 触发器、视图等引用了 `mq_messages.body` 的，需自行修改

`up`、`down` 都会重建消息表（消息体列在 JSON 与 LONGBLOB 间转换），耗时与磁盘占用随表大小增长。`down` 时空消息体变为 `null`，接近 double 精度上限的小数末位可能改变（旧版的 JSON 列同样如此）；若存在旧版无法保存的消息体，会在修改任何内容之前报错。

## 核心架构

### 系统概览
DBMQ是一个基于MySQL和Redis的消息队列系统，旨在与Apache Kafka保持API兼容性。它使用MySQL作为消息持久化存储，Redis提供可选的实时通知优化。

### 关键组件

**Producer (`producer.go`)**
- 负责消息发送到指定Topic/分区
- 使用哈希或轮询方式进行分区路由
- 可选地通过Redis发送实时通知（智能通知合并机制，避免惊群效应）

**Consumer (`consumer.go`)**
- 支持消费组协议和自动重新均衡
- 实现心跳机制和偏移量管理
- 支持自动和手动提交模式
- 包含Redis实时通知订阅（可选）

**Coordinator (`coordinator.go`)**
- 管理消费组成员和分区分配
- 通过领导者选举确保高可用性
- 负责重新均衡触发和消息清理任务
- 使用MySQL全局锁实现领导者选举

**数据访问层 - DDD + 清洁架构**

项目采用 DDD (领域驱动设计) 和清洁架构，数据库访问分为两种模式：

**1. Domain Repository (领域仓储) - 单表/单领域操作**
- 位置: `internal/domain/<entity>/repo.go` (接口定义)
- 实现: `internal/repo/<entity>repo/mysql_repo.go`
- 用途: 本领域内的 CRUD 操作，不涉及跨表查询
- 特点:
  - 接口定义在 domain 层，保持领域模型的纯净
  - 使用 Mapper 进行 PO (Persistence Object) ↔ Entity 转换
  - 返回领域实体而非数据库模型
- 示例: `topic.Repo.Get()` 返回 `*topic.Topic` 领域实体

```
internal/domain/topic/repo.go     # 接口: Repo interface
internal/repo/topicrepo/
├── po.go                         # 数据库模型 (TopicPO)
├── mapper.go                     # PO ↔ Entity 转换
└── mysql_repo.go                 # MySQL 实现
```

**2. Query Layer (CQRS 查询层) - 跨表/聚合查询**
- 位置: `internal/query/`
- 用途: 复杂的跨表 JOIN 查询、统计聚合、报表数据
- 特点:
  - 直接返回 DTO (Data Transfer Object)，无需领域实体转换
  - 支持复杂 SQL、多表 JOIN、聚合函数
  - 只读操作，遵循 CQRS 读写分离原则
- 示例: `ConsumerQuery.GetConsumerGroupExtended()` 聚合多表数据

```
internal/query/
├── query.go            # 聚合入口 (Queries struct)
├── types.go            # DTO 定义
├── cluster_query.go    # 集群统计查询
├── topic_query.go      # Topic 统计查询
├── consumer_query.go   # 消费组进度、消费者查询
├── group_metrics.go    # 消费组监控指标
├── lag.go              # 积压与已消费数量
├── batch_stats.go      # 按分区统计批次
├── stale_progress.go   # 严重滞后的消费进度、分区首末消息时间
└── message_query.go    # 消息搜索查询
```

**选择指南:**
| 场景 | 使用 | 原因 |
|------|------|------|
| 单实体 CRUD | Domain Repo | 保持领域模型纯净 |
| 单表简单查询 | Domain Repo | 返回领域实体 |
| 多表 JOIN | Query Layer | CQRS 读模型 |
| 统计/聚合 | Query Layer | 直接返回 DTO |
| Dashboard/报表 | Query Layer | 复杂查询优化 |

### 数据模型核心概念

**消费序号 seq（消费位置）**
- 自增 `id` 在 INSERT 时分配、COMMIT 后才可见，按 `id` 消费会越过"ID 更小但提交更晚"的消息，造成永久丢失，因此**不能用 `id` 作为消费位置**
- 编号以批次为单位：一次写入中同一分区的连续消息对应 `mq_message_batches` 一行（`first_id`、`last_id`、`last_seq`），与消息在同一事务写入，超过 1000 条时分为多个批次；批次内消息的 `seq = last_seq - (last_id - id)`。`mq_messages` 写入后不再修改
- 写入时 `last_seq` 为 NULL；提交后由编号器（`coordinator_sequencer.go` → `message.Repo.AssignSeqs`）统一编号，编号后才对消费者可见
- **必须通过 `message.Repo.CreateBatch` 写入消息**：直接 INSERT `mq_messages` 而没有批次行的消息不会被消费，也不会被清理
- 每个 Coordinator 实例都运行编号器，由 `mq_message_sequence` 计数行的行锁保证正确，与 Leader 无关；编号由单条自动提交的语句完成，**不能改为普通的多语句事务**：持锁期间主机断电会使所有实例约 15 秒无法编号。唯一的例外是 `lagCandidates`，它必须在扫描期间持有计数行的锁。**没有 Coordinator 运行时，新消息不可消费**
- Leader 每 `SequenceInterval` 检查一次，其他实例每 500ms 检查一次；Leader 失联到重新选出期间，消息最多晚约 500ms 编号，消费者最多晚约 1.5 秒收到
- 批次的 `size_bytes` 记录消息体总字节数。**统计只查批次表，不要对 `mq_messages` 聚合 `payload`**：需读出全部消息体，会拖慢整个数据库。统计所用的列都在 `idx_consume` 中，**不要在其中聚合 `created_at`**：需要回表，耗时约为 3 倍；分区首末消息时间用 `loadPartitionTimes` 从索引首尾读取
- 每行进度查一条消息的场景（如 `GetStaleProgress`）用常量条件逐个查询、`UNION ALL` 合并，不要写成关联子查询：优化器不会利用索引顺序，每行都会扫描整个分区
- `seq` 不小于编号时的数据库时间（Unix 微秒），使异步复制故障切换后计数器回退时，新消息的 `seq` 仍大于运行中消费者的位置
- 备份、长报表等长事务会阻止 purge，使 `last_seq IS NULL` 的索引查询随写入量变慢，编号器检测到后改用 `assignPurgeLagging`。**不要改为只查最近一段 ID**，也**不要用 `SKIP LOCKED` 判断批次是否已提交**（逐行加锁，不是同一时刻的快照）：先发送的消息可能晚于后发送的编号，造成同一事务或同一生产者的消息乱序。查出的候选只对当时所在的数据库实例有效，编号前须核对
- `seq` 全局递增、允许空洞；拉取、提交、清理、lag 统计都使用 `seq`
- `ConsumerMessage.ID`/`SendResult.Offset` 是消息 ID，`ConsumerMessage.Seq` 才是消费位置

**消息体 payload**
- 旧版的列名是 `body`，现在是恒为 NULL 的生成列，**不要删除**：它使漏停的旧版生产者写入直接报错（否则写入成功却没有批次，永远不会被消费），并阻止旧版 `InitDB` 改动表结构
- 列类型为 LONGBLOB，原样保存与投递。**不能改回 JSON 列**：MySQL 会把超出 64 位的整数和高精度小数转为 double，并重排键、丢弃重复键
- `MessagePO.Body` 必须是 `[]byte`：`datatypes.JSON` 写入时会加 `CAST(? AS JSON)`，同样会改写内容，且空值会变成 NULL
- 生产者只接受空消息体或合法 JSON（保证可以回滚到旧版）
- 在 SQL 中使用 JSON 函数需先转换字符集并排除空消息体：`JSON_EXTRACT(CONVERT(payload USING utf8mb4), '$.x')`

**清空消息**
- 须停止所有服务，并同时清空 `mq_messages` 和 `mq_message_batches`，不要清空 `mq_message_sequence`。只清空消息表时，自增 ID 从头开始，旧批次会指向新消息：同一分区的新消息会重复投递，也可能随旧批次提前清理（拉取与清理会核对 Topic 和分区，不会影响到其他分区）
- 只清空个别 Topic 时，用 `AdminClient.DeleteTopics` 删除后重建，在线消费组的消费位置仍然有效，重建时可以改变分区数，名称也可以略有不同，只要数据库视为相同，如只差大小写（创建时由 `consumerprogressrepo.FillPartitions` 统一名称并补全新增分区的进度）

**修改 Topic**
- 分区数创建后不能修改；只能通过 SQL 修改 `mq_topics` 的 `configs`，如将保留时间改为 1 天（单位毫秒）：`UPDATE mq_topics SET configs = JSON_SET(configs, '$.retention_ms', 86400000) WHERE topic_name = 'x'`
- 保留时间无法识别（如 `"7d"`）时不清理该 Topic 的消息，并每次清理都记录错误；键名写错则等同于未配置，按 `DefaultRetentionAge` 清理
- 写入事务对 Topic 行持有共享锁，防止写入已删除的 Topic。生产者主机断电会遗留该锁约 15 秒；在使用方的事务中发送时则会保留到 `wait_timeout`（默认 8 小时），此时直接 UPDATE 会一直等待，并使该 Topic 的发送排在它后面：先执行 `SET SESSION innodb_lock_wait_timeout = 1`，失败时用 `information_schema.INNODB_TRX` 找出遗留的事务并 `KILL`

**数据库连接**（`internal/interfaces/session.go`）
- 在使用方的事务中写入须用 `messagerepo.atomically`，不要用 gorm 的嵌套事务：ctx 到期后它不会回滚到保存点，也不报错，会留下没有批次的消息
- REPEATABLE READ 下，写入后只回滚到保存点而继续执行该事务，会锁住消息表的末尾，使所有生产者的发送停顿，直到该事务结束。因此可以重试的失败须删除已写入的行，不能回滚到保存点；使用方的嵌套事务同样如此，见 `ProducerConfig.DB` 的注释
- 所有入口（Producer、Consumer、Coordinator、AdminClient、API）都用 `interfaces.Plain` 处理使用方的 DB：只借用其连接池（或事务）、日志、ctx 与超时，SQL 由本库自己的 gorm 实例生成。**不要改为复制使用方的实例**：`PrepareStmt`（语句缓存随发送量增长）、`CreateBatchSize` 与填充 ID 的回调（破坏批内 ID 的推算）、`NamingStrategy`、读写分离与分表插件都会影响正确性，gorm 钩子中的 `tx` 还带有正在执行的语句，会被再次执行。因此使用方注册的 gorm 插件（监控、追踪等）对本库的 SQL 不起作用
- 该实例设置了 `SkipDefaultTransaction`：gorm 默认把单条写入包在事务中，执行后、提交前主机断电会遗留行锁 8 小时，使整个消费组停止消费
- 以上入口开启的事务由 `txPool` 实现，**不要改用 `sql.Tx`**：
  - 主机失联时，事务在约 15 秒后结束（`wait_timeout`，正在返回大量数据时为 `net_write_timeout`），否则会保留到 `wait_timeout`（默认 8 小时）：锁使其他实例等待，快照使整个数据库停止 purge；只写入了消息的事务也会使消息表的 DDL 一直等待，其后的所有读写随之排队，收发全部停摆
  - 提交与回滚受 ctx 限制，否则连接静默时 Leader 会一直挂起，却仍在续约，没有实例接管
- 能写成单条语句的优先写成单条
- ctx 到期只是断开客户端的连接，语句仍在数据库中等待，`SetMaxOpenConns` 限制不住。数据库的写入被挂起时（全局读锁、binlog 磁盘写满、半同步等不到从库应答），每次重试都会多留下一条，几十个空闲的消费者不到一分钟就会占满 `max_connections`，其他应用无法连接，半同步的从库也连不回主库。因此：
  - 后台定期重写同一行的（心跳、选主）使用 `interfaces.WriteGate`：上次失败后，先用不等待的查询确认该行没有被锁住。**不要改为等待原来那条语句返回**：主机断电时它不会返回，切换后很久才能恢复心跳。时限将到而仍被锁住时须断开所用的连接：写入挂起往往是主库出了故障，切换时已有的连接不一定会断开（如修改 DNS），否则会一直留在旧主库上。查询自身失败时下一次直接写入，**不能一直只查询**：数据库过载、每条语句都要排队数秒时，查询总是超时，心跳再也不会更新，在线的消费者会被判为离线
  - 后台重复执行的写入（编号、事务之外提交进度、心跳）用 `interfaces.LockWaitHint` 使等待不超过 ctx 的期限：`lock_wait_timeout` 默认长达一年。行锁的等待由 `innodb_lock_wait_timeout` 限制，它不能用优化器提示设置
- 在使用方的事务中发送时没有上述保护，使用方可自行缩短会话的 `wait_timeout`。对消息表执行 DDL 前，先确认 `information_schema.INNODB_TRX` 中没有长时间未结束的事务，并设置较短的 `lock_wait_timeout`

**消息表与批次表索引**
- 每个二级索引都有写入成本，用途见 `messagerepo.MessagePO`、`BatchPO` 注释
- 增删索引需同步修改：`messagerepo/po.go` 或 `batch_po.go`、`create_tables.sql`，消息表还需修改 `migration/seq.go`（`TestSchema_IndexesConsistent` 会校验）

**Generation ID机制**
- 消费组重新均衡时会递增`generation_id`，且不小于当时的 Unix 秒数。不能从 1 开始计数：删除消费组或异步复制故障切换后代际会变小，之后的提交会被当作旧代际忽略
- 数据库实例变化后，Leader 使各消费组重新均衡一次（`groupSnapshot.serverID`），**不能只比较代际与快照**：丢失的那次重新均衡由另一个实例执行时，现有的代际恰与本实例上次担任 Leader 时的快照相同，而消费者已用丢失的代际在新主库上写入进度，此后的提交都被忽略
- 防止旧代消费者提交无效偏移量
- 实现分布式环境下的状态隔离

**双重偏移量状态**（进度只进不退，乱序或旧代际的提交会被忽略）
- `mq_consumer_group_progress.last_consumed_seq`: 数据库中已确认的最后消息序号
- `offsetsToCommit`: 内存中已确认但未提交的最大序号

**故障切换后重新投递**（`ConsumerActor.progressLost`）
- 异步复制的故障切换会丢失最近的事务，其中可能有使用方的处理结果与进度，而消息已经复制。运行中的消费者须退回数据库中的进度重新投递，**不能从内存中的位置继续**，否则这些消息永远没有处理结果
- 所在的实例（`@@server_uuid`）变化，或进度小于已知写入过的位置，就视为可能丢失。**不能只比较进度**：已处理而尚未提交时（自动提交的间隔内、整批处理完再提交、在业务事务中提交而未经 Poll 确认），进度没有变小，丢失的结果却会被之后的提交越过
- 提交语句自带对实例的核对（`WHERE @@server_uuid = ?`），不符时不写入；没有消息可投递时就没有提交，因此心跳也核对
- 发现后按重新均衡的流程重新读取进度，丢弃全部已确认而未写入的位置，并使各分区此前投递的消息作废（`validEpoch`）：再提交时忽略，在业务事务中则报错。整行进度丢失时，从登记时的位置（`startSeqs`）恢复，不能按 latest 策略重新确定
- Poll 发现实例变化时，先重新读取进度再投递，**不能先按原来的位置投递**：新消息会先于丢失了处理结果的消息处理；其中也可能有已处理过的，使用方与之后的攒在一起而只提交最后一条时，会重复执行。因此拉取消息的每条语句都自带对实例的核对（`message.ErrServerChanged`），没有未提交的消息时，拉取之前不会读取进度
- 计划内的主库切换没有丢失事务，也会如此：无法区分，代价是尚未提交的消息重复投递一次，切换后的首次提交返回错误
- 用 SQL 改小在线消费组的进度，在之后的提交或重新均衡时同样会触发，可用来重新消费。先停止该组的消费者再改更稳妥：改到正在处理的一批中间时，该批作废，其中在新位置之前的部分不会再投递

### REST API (`rest_api.go`)
提供HTTP接口用于监控和管理，支持Dashboard UI的数据获取。

由请求方造成的错误用 `badRequest`、`notFound`、`conflict`（`dbmqapi/0.go`）返回 4xx，其他错误返回 500。
消费组在线时不能删除其进度：下次重新均衡会按消费策略重新确定位置，跳过全部积压或从头重新投递。
仪表板定时刷新，开销随数据量增长的统计用 `internal/query/cache.go` 短暂缓存。
删除消息很多的 Topic 可能需要数分钟，期间断开会中止删除，重新执行即可继续；前面有反向代理时需放宽其超时。
名称含 `/` 的 Topic 和消费组无法通过 HTTP 接口管理，请用 `AdminClient`。

### Dashboard UI (`dashboard-ui/`)
基于Next.js的现代化Web管理界面：
- 实时监控仪表板
- Topic和消费组管理
- 响应式设计，支持桌面和移动设备

内嵌的前端由 `build-single-html.sh` 构建到 `dbmqapi/static`，**修改前端后需重新执行并提交**。它只能挂载在构建时的路径 `/console/dbmq/ui`，并从该路径推导接口地址 `/console/dbmq/api`；用 `RegisterAPIs` 自行挂载时两者须对应，`NewServer` 默认即如此。

**前端 API 配置**：
- 配置文件位置：`dashboard-ui/config/api.config.ts`（唯一配置源）
- 环境变量：创建 `dashboard-ui/.env.local` 设置 `NEXT_PUBLIC_API_BASE_URL`
- 默认后端地址：`http://localhost:8081`
- 详细说明：参考 `dashboard-ui/config/README.md`

## 重要实现细节

### CORS 跨域配置

后端服务器（`dbmqapi/server.go`）已配置 CORS 中间件：

```go
func corsMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        origin := c.Request.Header.Get("Origin")
        if origin == "" {
            origin = "*"
        }

        c.Writer.Header().Set("Access-Control-Allow-Origin", origin)
        c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
        c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
        c.Writer.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type, Content-Length, Accept-Encoding, Authorization, X-CSRF-Token, X-Requested-With")
        c.Writer.Header().Set("Access-Control-Expose-Headers", "Content-Length, Access-Control-Allow-Origin, Access-Control-Allow-Headers")
        c.Writer.Header().Set("Access-Control-Max-Age", "86400")

        if c.Request.Method == "OPTIONS" {
            c.AbortWithStatus(http.StatusNoContent)
            return
        }

        c.Next()
    }
}
```

**注意**：
- 开发环境允许所有源（动态设置 Origin）
- 生产环境应添加源白名单验证
- OPTIONS 预检请求返回 204 No Content
- 预检结果缓存 24 小时（减少预检请求频率）

### 智能通知合并
Producer使用Redis Lua脚本实现"从静默到活跃"的一次性通知，避免高吞吐场景下的惊群效应。每个分区同时只有一个 goroutine 在发送通知，避免 Redis 挂起时堆积。
通知在后台发送：发送后立即退出的进程（命令行工具、定时任务）须在退出前调用 `Producer.Flush`，否则空闲的消费者最多晚 5 秒才能收到。

在使用方的事务中发送时，通知早于提交，因此改发内容为 `uncommitted` 的通知，不参与合并；消费者收到后会在 5 秒内反复检查，提交更晚的消息最多再晚 5 秒收到。

消费者的订阅由后台 goroutine 维护（`notifier.go`），**主循环中不能有访问 Redis 的阻塞操作**，否则 Redis 失联时会耽误心跳。连接空闲 3 秒后主动探测，无应答则重连：go-redis 的 `PubSub.Channel` 在对端断电时不会重连，**不要改用它**。订阅未生效时（Redis 宕机、没有订阅权限）记录一次警告。

空闲的 Poll 每 5 秒检查一次新消息（`idleRecheck`），**不能只在订阅异常时检查**：订阅正常时也可能收不到通知，如 Redis Cluster 中另一个主节点故障使发布失败、主从切换后旧主尚未降级、节点移出集群而进程未停。

通知使用普通的 `PUBLISH`/`SUBSCRIBE`，单机、Sentinel、Cluster 行为一致。**不要改用 `SPUBLISH`/`SSUBSCRIBE`**：一个消费者的多个分区位于不同 slot，而一条连接只能订阅同一节点上的分片频道。

消费者没有积压时，在空闲等待前重置合并状态（`ResetMerge`），之后必须再检查一次是否有新消息（`message.Repo.HasNew`），否则重置前后到达的消息会漏掉唤醒。有积压时不访问 Redis；重置失败后暂停 5 秒，避免 Redis 失联拖慢消费；在此之前通知可能一直被合并掉，因此暂停期不得长于 `idleRecheck`。调用者的 ctx 恰好在重置时到期或取消，不算 Redis 失败；但等待的时间须跨多次 Poll 累计（`resetWaited`），否则 Redis 挂起而 ctx 总是先到期时，每次 Poll 都停在这里，未提交的消息一直不会重新投递。

### Poll 的等待
- 等待前先查有没有尚未投递过的新消息，有就立即拉取，与是否启用通知无关；`timeout` 只在没有新消息时生效（自定义 Waiter 除外）
- 启用通知时，两次投递至少间隔 `MinPollInterval`（`spaceOut`）：否则每条消息都会唤醒订阅它的每个消费组，每次需要数条查询，消费组多时数据库的 CPU 是旧版的十多倍。有分区上次没有读完（`unread`）时不能等待，否则积压的消费速度会受限，**须按分区记录**：攒几次 Poll 再提交时，之后的 Poll 只读取其他分区。恰好读满 `PollFetchLimit` 条不算没有读完；重新投递的、投递超过 1 秒而未提交的分区也不算（`backlogHold`），否则它处理很慢或一直失败时，间隔对其他分区都不起作用。未启用通知时不需要，Poll 本来就等满 `timeout` 才检查。等待之后或有积压时直接拉取，不先检查有没有新消息；**有分区已到重投时间时除外**：把它们包括在内，处理时间超过 `timeout`、异步提交时会提前重投，排除在外，则其他分区一直有新消息时永远不会重投
- 拉取总是从已提交的位置开始，因此会再次投递未提交的消息。**不能只投递其后的新消息**：处理失败的消息会被后续提交越过
- 分区有已投递未提交的消息时，其新消息不使 Poll 提前返回，要等提交（自动提交模式下为 Acknowledge）后或等满 `timeout`；否则每到一条新消息，全部未提交的消息都会重投一次
- 重投的 `timeout` 按分区累计（`redeliverIn`）：之前的 Poll 因 ctx 到期或其他分区的消息而返回时，其等待时间也计入，否则 ctx 期限不长于 `timeout` 时永远不会重投。**不要计入使用方处理消息的耗时**：否则处理时间超过 `timeout`、异步提交时，下一次 Poll 会赶在提交之前重投整批（其他分区有新消息时仍会如此，见 `fetchMessages`）
- 重新投递的可能比原来少（总量有限），提交它们之后，其余的按原来投递的时间计算（`deliveredState.prev`），**不要重新计时**：否则每等满一次 `timeout` 才前进一小批
- 重新均衡或某次提交被拒绝后，**不要使全部投递记录作废**（`uncommitted` 按投递判断）：其他投递的消息可能正在另一个 goroutine 中处理，立即重投会使它们处理两次
- 单次拉取的消息体总量不超过 8MB（至少一条），连续失败后减半、成功后逐步恢复，否则大消息积压或网络慢时，每次拉取都会超时，消费永久停住。每个分区读取的条数同样如此：分区多而 `PollFetchLimit` 大时，仅消息的位置就传输不完。**不能只在 ctx 到期时减半**：数据库设置了 `max_execution_time` 时会先报错。**也不能只在很快完成时才恢复，或只失败一次就减半**：网络延迟高时，耗时取决于往返次数而与条数无关，偶尔失败几次后就会一直只拉取几条
- 各分区的位置用 `UNION ALL` 合并查询：扫描行数与逐个查询相同，服务端耗时更少。**不要改回逐分区查询**：往返次数随分区数增长，网络延迟高时同样会一直超时
- 已确认某个序号之前没有消息的分区，只用一次扫描查出该序号之后编号的批次（`messagerepo.scanned`）：否则每次都要在索引中定位全部分区，消费者的分区多时，每条消息都要占用数据库数毫秒的 CPU。其正确性依赖 `seq` 严格按可见的顺序递增，并且该序号与查询结果来自同一条语句的快照。每次拉取都须先去掉不再持有的分区（`retain`）：Topic 删除后可以用不同的大小写重建，新旧名称同时在记录中时，以旧名称写入的批次会被漏掉。**不要改为只检查收到过通知的分区**：通知可能丢失、被合并，或早于编号
- 因此处理完一批就提交，延迟最低；定时提交时，新消息的延迟约为提交间隔
- 在业务事务中提交时，只要进度没有随之写入（分区已移走、消息在故障切换之前投递、其中有消息已由其他投递处理过）就必须报错，使业务一并回滚：消息还会投递，返回 nil 则业务会重复执行。报错后涉及的投递作废，其中尚未处理的消息立即重投（`reject`），否则紧接着提交的下一批会越过随事务回滚的消息。重投之前须先读取数据库中的进度（`pollSnapshot`）：同一次投递中较早的一批可能已提交；原持有者也可能已处理过，而业务表的唯一键会使处理先于提交报错，不读取就会一直重投，该分区不再前进。事务之外的提交则忽略并返回 nil，以免反复重试的调用者卡住
- 消息是否已由其他投递处理过，由提交语句在数据库中判断（`consumerprogress.Offset`）：每次投递有起点和随机的标识，提交时标识一并写入 `mq_consumer_group_progress.last_delivery`。只有进度仍不超过起点，或标识是自己的，才能在事务中提交。**不要改为在内存中判断，也不要按代际判断**：原持有者的事务可能在本实例读取进度之后才提交；本实例处理过慢而重新投递的、COMMIT 应答丢失的，代际都相同
- 一起提交几次 Poll 的消息时，每次投递都要核对（`Offset.Others`），不能只看最后一次。须先锁住进度行、读取并判断，再写入：写入之后无从区分，**也不要由影响的行数推断**，同一毫秒内再次提交时行没有改变，不计入其中，会误拒而使消息丢失。写入者只算最后一次投递（`delivery.done`）：该事务可能回滚，之后各次又分别提交。没有推进进度的提交不改变标识，否则会掩盖是谁处理过这些消息
- 攒了几次 Poll 而只提交最后一条时，数据库看不出较早的消息已由其他消费者处理。因此投递时若发现上一次投递尚未提交的消息已由其他消费者处理，这次投递的首次提交报错（`delivery.after`）。**只能报错一次，也不能算上本消费者自己写入的**（`writtenSeqs`，包括用重新构造的消息提交的）：否则处理时间超过 `timeout` 时会不停地报错。报错之前，从同一位置重新投递或进度变小时须沿用该标记。各次投递之间不要互相引用，否则会越积越多。应传入全部消息，见 `CommitMessages` 的注释
- 提交时进度行不存在的，先按已知位置（`Offset.Known`）补上再核对一次。**不要反复重试**：Topic 用只差重音、尾部空格的名称重建后，行存在而名称不相同，会一直循环
- 使用方因 COMMIT 报错而原样重试同一批时，那次可能已生效，只是应答丢失（`delivery.retry`）。进度恰为该位置且由这次投递写入的，须报错。**不要扩大到进度更大的情形**：同一次投递中较晚的一批可能先提交，此时无法得知那次是否生效，误拒会使消息丢失。也不要因此作废该次投递（`exceptRepeated`）：这一批已处理过，其余消息可能正由其他 goroutine 处理
- 每次投递记住在事务中提交到过哪里（`delivery.attempts`，无论成败），提交其后的消息时，进度须不小于它（`Offset.Floor`），否则报错：较早的一批因死锁、ctx 到期或业务失败而回滚后，会被后一批越过。须在提交语句返回后才登记，否则并行提交时会误判。此时等满 `timeout` 才重新投递（`delivery.held`），以免处理持续失败时不停地重试
- 事务结束之前，不投递其所在分区的消息（`interfaces.UserTx`）：在一个事务中多次 Poll 时，若重新投递，提交会因消息已处理过而被拒绝，每个事务都回滚；若只投递其后的新消息，事务回滚后，这些消息的提交会越过前面的。超过 1 分钟仍未结束时记录警告，多为使用方漏了回滚
- 提交因分区已移走而被拒绝、又没能得知新的分配时（如心跳写不进去），同样等满 `timeout` 才重新投递，否则会不停地处理、被拒绝。在事务之外提交时虽然忽略并返回 nil，也要立即心跳以得知新的分配，否则直到下一次心跳，每次 Poll 都重新投递同一批
- `Acknowledge` 的确认可能因分区移走、投递作废等被忽略，而它没有返回值，因此下一次在事务中的 `CommitSync` 须报错（`ackDropped`），否则业务随事务提交，消息又重新投递
- 事务之外的提交照常写入，但推进进度且其他投递写入过时须清除标识，否则会掩盖它处理过这些消息，之后在事务中提交的就会重复执行
- 同一次投递的消息由多个 goroutine 并行处理时，较早的可能较晚提交。进度已由它自己越过的必须接受：这些消息不会再投递，报错会使其业务丢失。**投递作废、分区移走、代际增加、主库切换之后同样如此**，只取决于数据库中的进度（`Offset.Covered`）：不小于要提交的位置，且标识是自己的，或已知在同一个实例上曾由自己写入（`delivery.written`）。后者**须在取得行锁、读取进度之后判断**：等待行锁期间，可能刚得知已由自己写入，其后的一次投递又已提交。**不要只凭内存中的记录接受**：进度可能已随故障切换丢失，或已用 SQL 改小，那些消息会重新投递。移走时先读取进度再放弃分区，新的持有者提交之后就无从得知了
- 在事务中提交时，已知投递的不核对代际：取得代际之后、写入之前（如等待行锁），代际可能因其他成员启动或停止而增加，分区却没有移走，同一次投递中较晚的一批已用新的代际提交，拒绝会使较早的丢失
- 使用方的 DB 按 ctx 返回事务时，可以在业务事务中提交进度。该事务可能回滚，因此提交后不推进内存中的位置，也不留给之后的提交，由下次 Poll 读取数据库中的进度来确认（`pollSnapshot`）。事务结束时没有信号，因此等待中的 Poll 会按递增的间隔检查（不超过 5 秒）
- 提交进度（包括事务之外的提交与自动提交）和确认进度都在调用者 goroutine 中访问数据库，主循环只取出位置、登记结果，**不要移到主循环**：业务事务提交进度后，会持有该行的锁和连接直到结束，若主循环等待它们，而事务又等待主循环处理它的下一次提交，消费会几乎停住，心跳也会超时。只有重新均衡与关闭时在主循环中提交
- 事务之外的提交用 `SKIP LOCKED` 跳过被其他事务锁住的分区（`consumerprogress.Repo.Commit`），由提交它的调用者按递增的间隔重试，**不要改为等待锁**：所有分区由同一条语句写入，业务事务较早提交进度或中途主机断电（锁保留到 `wait_timeout`）时，该消费者的全部分区都会无法提交
- 新消息可能尚未编号，因此会短暂重试；仍未取到时每秒检查一次，最近一次得知有新消息（收到通知或查到未编号的批次）20 秒后停止。**不能只依赖 `HasNew`**：它只查最近的批次，而通知只有一次

### 重新均衡安全协议
1. 协调器递增`generation_id`隔离旧代消费者
2. 消费者检测到变化后暂停处理
3. 安全提交被撤销分区的偏移量
4. 获取新分配并恢复处理

分配时先让分区留在当前的持有者，再逐个移动到无法更均衡为止，最后成对交换使每个 Topic 的分区分散（`balance`）。**不要改为每次重新分配**：每移动一个分区，原持有者正在处理的消息都会重复投递，某个成员反复重启时，整个消费组都在重复消费。

进程首次写入心跳用 `heartbeat.Repo.Register`：以相同的 ClientID 再次启动时沿用原来的分配，但分区已被收回的须重置代际，使协调器重新分配。**否则会当作没有分到分区**，Poll 等满 `timeout` 返回空而不是 `ErrRebalanceInProgress`，读到空就退出的定时任务会一直认为没有消息。只能重置一次：成员多于分区时，协调器分配的就是空的，每次都重置会不停地重新均衡。

分区首次分配时登记起始位置，已有进度时不得改变，并以登记后数据库中的为准：先后两个持有者可能同时登记，latest 策略下后来者的位置更靠后，会跳过前者已收到而未提交的消息。

`Close` 等待进行中的回调结束，期间心跳与自动提交照常进行，否则分区会被移交，剩余的消息由两个消费者同时处理。随后**不要立即取消进行中的心跳写入**：语句可能已发出，若晚于标记离线执行，会把本实例改回在线，分区要等到心跳超时才移交。

### 心跳与时间
心跳的写入与超时判断都用数据库时间（`NOW(3)`），不受各服务时钟与 DSN 的 `loc` 影响。**不要与 `time.Now()` 直接比较**：需要在 Go 中比较时，先用 `heartbeatrepo.ClockOffset` 校正。

### 消息清理机制
- 双重条件：消费低水位线（在线且订阅了该 Topic 的消费组中最低的位置，尚无进度的按未消费计）+ 时间保留策略（Topic 的 `retention_ms` 优先于 `retention_hours`，均未配置或为 0 时用 `DefaultRetentionAge`，负数为永久保留）
- 以批次为单位，消息与批次在同一事务删除，因此**批次不能没有上限**（`maxBatchSize`）：一次发送上百万条而数据库较慢时，删除会超时回滚，一直清理不掉；先用 `idx_topic_partition_created` 确认分区有过期消息，再扫描批次
- 每批约 1000 条，各分区轮流删除，每批之后按耗时休息；每轮持续到清理完为止，每分钟重新读取保留策略和低水位线
- 是否过期按读取低水位线之前的时刻判断，**不要用当前时间**：其后上线的消费组不在低水位线中，它尚未消费而刚到期的消息会被清理
- 只能在读取低水位线时所在的数据库实例上清理（`cleanLimits.serverID`）：异步复制的故障切换会丢失最近的处理结果与进度，继续使用旧主库上的低水位线，会删除须重新投递的消息。实例变化后，先等在线的消费者更新心跳，再重新读取（`awaitHeartbeats`）
- 按主键删除须用 `deleteByIDs`，不能用 `DELETE ... WHERE id IN (...)`：表较小时会退化为全表扫描，被任意未提交的发送阻塞，并进而阻塞编号
- 仅在Leader Coordinator中执行

### 心跳记录清理机制
- 定期清理过期的`mq_consumer_heartbeats`记录
- 删除条件：`last_heartbeat < (当前时间 - HeartbeatRetentionAge)`
- 成为 Leader 后，等同一个数据库实例连续可用满一个 `HeartbeatTimeout` 才开始清理心跳与消息（`awaitHeartbeats`），**不要立即清理，也不要只等固定的时间**：数据库停机时间超过 `HeartbeatRetentionAge` 时，恢复后在线消费者的心跳会先被删除，尚未消费的消息随之被清理；等待期间数据库再次中断或切换的，消费者来不及更新心跳
- 分页删除避免锁表，每批删除500条记录
- 集成到消息清理循环中，使用相同的清理间隔

### 提交模式差异
- **自动提交模式**: 确认后拉取位置立即前进；Close()时自动提交，重新均衡时先以旧代际提交再读取新分配的进度
- **手动提交模式**: Close()时不提交，重新均衡时不提交，记录警告日志

## 测试策略

### 单元测试
使用go-sqlmock进行数据库操作测试，专注于单个组件的逻辑正确性。

### 集成测试
需要真实的MySQL和Redis实例，测试完整的生产-消费流程。使用`//go:build integration`标签。

### 关键测试场景
- 多Topic、多分区offset隔离
- 消费组重新均衡流程
- 手动vs自动提交模式差异
- 协调器领导者选举和故障转移
- 消费者初始化流程验证
- 并发消费者初始化和分区分配

## 配置管理

### 生产者配置
- `NotificationEnabled`: 启用Redis优化
- `DB`: 数据库连接
- `Redis`: Redis连接（可选）

### 消费者配置
- `GroupID`: 消费组标识，必填
- `HeartbeatInterval`: 心跳间隔（默认 3 秒），须明显小于协调器的 `HeartbeatTimeout`，否则成员反复被判为离线，消费停摆；连续 5 次心跳都发现重新均衡时记录警告
- `EnableAutoCommit`: 提交模式选择
- `ConsumeStrategy`: earliest/latest消费策略
- `PollFetchLimit`: 批量大小
- `MinPollInterval`: 启用通知且没有积压时，两次投递的最小间隔（默认 50ms，负数表示不限制）。消费组多而数据库负载较高时可调大，消息持续到达时延迟随之增加

### 协调器配置
- `HeartbeatTimeout`: 心跳超时时间（默认 30 秒）
- `RebalanceInterval`: 重新均衡检查间隔
- `RetentionCheckInterval`: 消息清理间隔
- `DefaultRetentionAge`: Topic 未配置保留时间时的消息保留时间（默认7天，负数为永久保留）
- `HeartbeatRetentionAge`: 心跳记录保留期（默认7天，负数为永久保留，不短于 `HeartbeatTimeout`）
- `SequenceInterval`: Leader 编号器的空闲检查间隔（默认20ms），即消息从提交到可消费的附加延迟

## 部署注意事项

### MySQL要求
- 必须连接主库，不能使用会把查询分发到从库的读写分离：从库延迟会使消费者越过尚未同步的消息。也不能把连接分发到多个可写的主库：消费者每次遇到另一个实例，都会当作故障切换而重新投递
- 启动时检查连接的是否为主库（`interfaces.CheckWritable`）：`NewProducer`、`NewConsumer`、`InitDB` 与迁移工具遇到只读实例返回 `ErrReadOnly`，协调器记录错误，恢复可写之前不启动（账号有 SUPER 权限时能写入从库，会破坏主从一致），管理接口仍可监控。查不出没有设置 `read_only` 的从库和读写分离地址，因此从库须开启 `super_read_only`。计划内切换主库期间启动也会报错，重试即可
- 异步复制下主库故障切换可能丢失最近的事务，包括已发送的消息与消费序号计数器的推进；丢失的处理结果与消费进度会自动重新投递（见“故障切换后重新投递”）。不能接受时使用半同步复制，并设置 `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`；前者不为 1 时，主机崩溃后同一实例恢复也会丢失最近的事务，而实例标识不变，此时丢失的处理结果不一定会重新投递
- 版本 >= 8.0（已在 8.0.26、8.0.46、8.4.9、9.6.0 上通过测试）。SQL 中不要使用 `MD5`、`SHA1`：MySQL 9.6 起不再内置
- 隔离级别为 READ COMMITTED 或 REPEATABLE READ；READ UNCOMMITTED 会漏读消息，消费者与编号器会拒绝工作
- 会话不要设置 `sql_select_limit`：查询结果会被截断而不报错，没有返回的消息会被越过。消费者与编号器同样拒绝工作；在全局设置了它的，须在 DSN 中加 `sql_select_limit=18446744073709551615`
- 以上两项由拉取、编号、读取消费进度的每条语句自行核对（`interfaces.BadSession`），**不能只在首次检查一次**：使用方可能在共用的连接池中执行过 `SET SESSION`，或全局变量修改后新建了连接。不符时断开连接池中所有这样的空闲连接并重试（`RetryBadSession`），**不能只报错，也不能每次只断开一条**：`database/sql` 优先使用最近归还的连接，空闲的消费者会每次都用到它们，长时间停住。新建的连接也不符时，每秒最多重试一次，否则会耗尽本机端口。计算低水位线（`GetLowWatermarks`）时使用不受这两项影响的事务，否则会清理尚未消费的消息
- `binlog_format` 为 ROW 或 MIXED；会话的 `autocommit` 不能关闭
- 所有服务 DSN 的 `charset` 使用 `utf8mb4`：使用 `utf8` 的消费者收到的 Key 和 Header 中，表情会变成 `?`
- 所有服务 DSN 的 `loc` 必须一致，并与会话 `time_zone` 相符：不一致时，刚发送的消息可能被当作过期清理，监控页显示的时间也不正确
- 会话 `time_zone`（包括取自主机的 SYSTEM）使用 UTC 或没有夏令时的时区：夏令时结束、时钟回拨的那一小时内，心跳与选主锁的过期判断最多晚 1 小时，已崩溃的消费者仍会分到分区，崩溃的 Leader 无人接管
- 使用方必须设置连接池的 `SetMaxIdleConns`，建议与 `SetMaxOpenConns` 相同。Go 默认只保留 2 个空闲连接，并发高时会不断新建连接，耗尽本机端口后报 `can't assign requested address`，发送与消费随之停顿
- 使用方有自己的业务事务时，在 DSN 中设置 `readTimeout`（须长于最慢的语句）：Go 的 COMMIT、ROLLBACK 不受 ctx 限制，数据库主机挂起、连接却没有断开时会一直等待；若在处理消息，心跳照常进行，分区不会移交，消费随之停住
- 会话的 `completion_type` 保持默认值：设为 CHAIN 时，提交后连接仍处于新事务的快照中，消费者会一直看不到新消息
- 消费者正在接收大批消息时主机断电，该语句会占用消息表约 1 分钟（`net_write_timeout`），期间执行 DDL 会使收发排队；可在 DSN 中加 `net_write_timeout=15` 缩短
- 每次心跳都会把消费者的整行（含订阅与分配的 JSON）写入 binlog，订阅的 Topic 很多时空闲也会产生大量日志：50 个消费者各订阅 200 个 Topic 约 25GB/天，100 个各订阅 1000 个约 250GB/天。可调大 `HeartbeatInterval`（须明显小于协调器的 `HeartbeatTimeout`），或设置 `binlog_row_image=MINIMAL`（约减半，需确认下游的 binlog 订阅程序支持）
- 需要调优`innodb_buffer_pool_size`等参数
- `max_connections` 须留有余量：写入被挂起时，超时的语句仍占用连接，每个消费者约多占 2 个，每个协调器约 6 个，使用方自己的发送与业务语句另计。不要把半同步的 `rpl_semi_sync_source_timeout` 设得很长（默认 10 秒），否则从库停机期间写入一直挂起；`rpl_semi_sync_source_wait_point` 保持默认的 AFTER_SYNC：AFTER_COMMIT 在等待应答之前就释放行锁，`WriteGate` 无法得知上一条语句尚未结束
- 建议启用慢查询日志监控。不要开启 `log_queries_not_using_indexes`：提交进度的语句含派生表，会被算作未使用索引，每次提交都会写一条慢日志

### Redis配置（可选）
- 支持单机、Sentinel或Cluster模式
- 用于性能优化，短暂不可用不影响系统正确性
- 不要关闭客户端的读超时（`ReadTimeout: -1`）：Redis 主机挂起而连接没有断开时，发送与订阅会一直阻塞，恢复后仍收不到通知，消息最多晚约 5 秒

### 协调器部署
- 应部署多个实例形成高可用集群
- 通过MySQL全局锁自动选举Leader；正常停止时释放锁，其他实例约 5 秒内接管，崩溃时约 15 秒
- 锁的归属只按 `leader_ip` 判断，因此 `NodeAddr` 会附加随机后缀，**不要去掉**：两个实例的标识相同时都会成为 Leader，不停地互相触发重新均衡
- 表结构已完整时，`InitDB` 不执行 DDL，运行服务的账号不需要建表权限；需要修改的表被未结束的事务占用时，最多等待 5 秒后报错，重试即可（`ddlLockWait`，等待期间该表的读写都会排队）
- `InitDB` 创建默认锁表 `mq_coordinator_leader_lock` 及其成员表；`LockTable` 使用其他表名时，先调用 `AdminClient.InitLeaderLock`
- 轻量级，主要消耗CPU和数据库连接

## 监控指标

- **消费者延迟**: 每分区 `seq > last_consumed_seq` 及未编号的消息数，由批次区间计算（seq 有空洞，不能直接相减），见 `internal/query/lag.go`
- **未编号批次数**: `SELECT COUNT(*) FROM mq_message_batches WHERE last_seq IS NULL`，持续增长说明没有 Coordinator 在运行或编号跟不上写入
- **消息吞吐率**: `mq_messages`表INSERT速率
- **重新均衡频率**: `mq_consumer_group_generations`表UPDATE频率

## 消费者初始化流程

消费者从启动到能够消费消息需要经历以下步骤：

### 正常初始化流程

1. **创建阶段** (`NewConsumer`)
   - 初始化状态机 (state = Uninitialized)
   - generation_id = 0
   - 创建 Actor 和命令通道

2. **订阅阶段** (`SubscribeTopics`)
   - 状态转换: Uninitialized → Joining
   - 启动心跳循环 (每 HeartbeatInterval 发送一次)
   - 启动自动提交循环 (如果启用)

3. **首次心跳** (t = 0s)
   - Upsert(generation_id=0) 写入数据库
   - Get() 读取 generation_id=0 (协调器尚未分配)
   - 比较: 0 == 0 → 无需重新均衡

4. **协调器检测** (t ≈ RebalanceInterval)
   - 扫描活跃消费者
   - 检测到新成员
   - IncrementGenerationID (0→当前 Unix 秒数，下文以 1 代指)
   - UpdateAssignments 更新分配和 generation_id

5. **第二次心跳** (t = HeartbeatInterval)
   - Upsert 更新 last_heartbeat (保留 generation_id=1)
   - Get() 读取 generation_id=1
   - 比较: 1 != 0 → **触发重新均衡**
   - doRebalance:
     - Joining → Rebalancing → Ready
     - 同步 generation_id=1
     - 获取分区偏移量
   - **初始化完成** ✅

6. **就绪阶段**
   - IsReady() 返回 true
   - 可以开始 Poll() 消息

### 时间估算

- HeartbeatInterval = 3s, RebalanceInterval = 10s
- 最坏情况: ~13秒 (首次心跳 + 协调器检测 + 第二次心跳)
- 最佳情况: ~4秒 (协调器在首次心跳后立即检测)

### 调试初始化问题

如果消费者长时间停留在 Joining 状态：

1. **检查协调器是否运行**
   ```sql
   SELECT GET_LOCK('mq_coordinator_leader_lock_XXX', 0);
   ```
   如果返回 NULL，说明锁被占用 (协调器在运行)

2. **检查心跳记录**
   ```sql
   SELECT * FROM mq_consumer_heartbeats
   WHERE group_id = 'your-group';
   ```

3. **检查 generation_id**
   ```sql
   SELECT generation_id, assigned_partitions
   FROM mq_consumer_heartbeats
   WHERE group_id = 'your-group' AND consumer_id = 'your-consumer';
   ```
   应该看到 generation_id > 0 且有分区分配

4. **启用 Debug 日志**
   关键日志输出：
   - "检测到 generation 变化，触发重新均衡"
   - "✅ 消费者初始化完成"

## 常见问题和故障排查

### API 路由问题

**问题**：前端请求 `/api/v1/consumer-groups` 返回 301 重定向

**原因**：路由定义中包含尾部斜杠（`/api/v1/consumer-groups/`）

**解决方案**：
1. 修改 `dbmqapi/api_*.go` 文件中的路由定义
2. 移除 `@PREFIX` 注解，在 `@GET/@POST` 中写完整路径
3. 运行 `cd dbmqapi && go tool gogen ./...` 重新生成代码
4. 重启服务：`./restart-demo.sh`

### CORS 跨域错误

**问题**：浏览器控制台显示 CORS 错误

**检查步骤**：
1. 确认后端服务运行在 `http://localhost:8081`
2. 检查 `dbmqapi/server.go` 中的 CORS 中间件是否正确配置
3. 清除浏览器缓存（预检请求可能被缓存）
4. 使用 `./test-cors.sh` 测试 CORS 配置

**常见原因**：
- 后端服务未启动或端口不正确
- CORS 中间件未注册到 Gin 引擎
- OPTIONS 预检请求返回错误状态码
- **浏览器缓存了旧的预检请求结果**（最常见）

**浏览器缓存问题** ⚠️：

CORS 预检请求（OPTIONS）会被浏览器缓存，缓存时间由 `Access-Control-Max-Age` 控制：
- 开发环境设置为 **600 秒（10 分钟）**
- 生产环境可以设置为 **86400 秒（24 小时）**

如果修改了后端 CORS 配置或路由，但前端仍报错，可能是缓存问题：

**解决方法**：

1. **清空缓存并硬性重新加载**（推荐）
   - Chrome/Edge：开发者工具（F12）→ 右键点击刷新按钮 → "清空缓存并硬性重新加载"

2. **使用无痕模式**
   - Chrome：Ctrl+Shift+N (Windows) 或 Cmd+Shift+N (Mac)
   - 无痕模式不使用缓存，可以快速验证是否是缓存问题

3. **开发时禁用缓存**
   - 开发者工具（F12）→ Network 标签 → 勾选 "Disable cache"
   - 保持开发者工具打开状态

4. **临时禁用预检缓存**（调试用）
   - 修改 `dbmqapi/server.go` 中的 `Access-Control-Max-Age` 为 `"0"`
   - 重启后端服务
   - 调试完成后改回 `"600"` 或 `"86400"`

### 前端无法加载数据

**问题**：前端页面显示"加载失败"或数据为空

**排查步骤**：

1. **检查后端服务**：
   ```bash
   curl http://localhost:8081/api/v1/health
   ```
   应返回 200 状态码

2. **检查 API 配置**：
   - 查看 `dashboard-ui/config/api.config.ts`
   - 确认 `API_BASE_URL` 是否正确
   - 开发模式下检查页面底部的调试信息面板

3. **检查网络请求**：
   - 打开浏览器开发者工具 → Network 标签
   - 查看请求 URL 是否正确
   - 查看响应状态码和数据

4. **检查环境变量**：
   ```bash
   # 查看前端配置
   cat dashboard-ui/.env.local

   # 应该包含
   NEXT_PUBLIC_API_BASE_URL=http://localhost:8081
   ```

5. **重启服务**：
   ```bash
   # 停止旧进程
   pkill -f integration_demo

   # 重启后端
   ./restart-demo.sh

   # 重启前端（新终端）
   cd dashboard-ui && npm run dev
   ```

### 路由 301 重定向循环

**问题**：请求不断重定向，无法获取数据

**原因**：Gin 默认的 `RedirectTrailingSlash` 配置

**解决方案**：
- 不要依赖自动重定向
- 修改 API 定义，确保路由不包含尾部斜杠
- 重新生成代码：`cd dbmqapi && go tool gogen ./...`

### 代码生成失败

**问题**：运行 `go tool gogen` 报错

**检查步骤**：
1. 确认 gogen 工具已安装：
   ```bash
   go tool gogen -h
   ```

2. 检查 API 定义语法是否正确：
   - `@GET(...)` 路径必须以 `/` 开头
   - 参数占位符使用 `{paramName}` 格式
   - 注释格式必须严格遵守

3. 查看错误信息，定位到具体文件和行号

### 生产环境部署注意事项

**CORS 安全配置**：

生产环境不应允许所有源，需要添加白名单：

```go
// dbmqapi/server.go
func corsMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        origin := c.Request.Header.Get("Origin")

        // 生产环境白名单
        allowedOrigins := []string{
            "https://your-frontend.com",
            "https://www.your-frontend.com",
        }

        allowed := false
        for _, allowed := range allowedOrigins {
            if origin == allowedOrigin {
                allowed = true
                break
            }
        }

        if allowed {
            c.Writer.Header().Set("Access-Control-Allow-Origin", origin)
            // ... 其他 CORS 头
        } else {
            c.AbortWithStatus(http.StatusForbidden)
            return
        }

        // ... 其他逻辑
    }
}
```

**环境变量配置**：

```bash
# 生产环境前端配置
NEXT_PUBLIC_API_BASE_URL=https://api.your-domain.com

# 生产环境后端配置
MYSQL_DSN=user:pass@tcp(mysql-host:3306)/dbmq_prod?charset=utf8mb4&parseTime=true&loc=Local
REDIS_ADDR=redis-host:6379
REDIS_PASSWORD=your-redis-password
```

