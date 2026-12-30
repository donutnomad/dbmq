# AGENTS.md

DBMQ 是基于 MySQL 的消息队列库（Redis 可选，只用于加快通知），接口模仿 Kafka。本文件是在此仓库中工作的唯一指引，适用于所有 AI（包括子 agent）与开发者。

# 一、硬性约束

与其他文档、代码注释或审查意见冲突时，以本节为准。只有项目负责人可以修改本节。

## 边界：只保证至少一次投递

**DBMQ 只保证消息不丢：发送成功的消息，每个消费组最终都能收到。不保证只消费一次，下游必须是幂等的。**

- 同一条消息被投递多次、业务被执行多次，是**正常行为，不是 BUG**。进程重启、重新均衡、处理超时、提交失败、主库切换时都可能发生
- 去重由下游负责，例如用业务主键或唯一索引
- 先提交业务事务，再提交消费进度。反过来的话，业务回滚时消息会丢失

## 禁止

1. **禁止为“防止重复投递”或“防止业务重复执行”增加任何代码**，包括：
   - 支持在业务事务中提交消费进度
   - 记录投递标识，识别、拒绝或报错“已处理过”的消息
   - 为此增加的表、列、索引、SQL 条件、内存状态、锁或重试
2. **禁止把重复投递、重复执行当作 BUG** 来报告、修复或编写测试。审查中发现这类情况，直接忽略
3. **禁止自行扩大产品保证**（恰好一次、去重、跨系统事务等）。即使看起来更好，也必须先问项目负责人，得到明确同意后才能写代码

例外只有一种：不增加机制就能避免的无谓重复，例如重新均衡时尽量不移动分区。它不是保证，不得为它增加复杂度。

## 什么才值得改

只有以下问题算 BUG，并且必须实测复现：

1. **丢消息**：发送成功的消息，有消费组永远收不到
2. **消费停住**：有积压却长时间不消费，且不会自行恢复
3. **明显加重数据库负担**：连接占满、CPU 或磁盘占用明显升高等

其他情况（日志、提示、极少见的错误配置等）只告诉项目负责人，不要主动加代码。

## 新增代码之前必须回答

1. 它解决的是上面三类中的哪一类？都不是就不写
2. 实测复现了吗？没有就不写
3. 能不能靠删除或简化来解决？能就不要新增
4. 同一处机制已经连续修过两次？停下来，先考虑删掉它，并询问项目负责人

派子 agent 审查或检验时，任务说明中必须写明以上边界；不符合的意见不予采纳。

> 教训：曾为“业务只执行一次”增加约 850 行代码，而这从来不是需求。每修一处又引出新的问题，近四分之一的提交都花在它上面，其间还造成过消息丢失。最终全部删除。

# 二、开发

```bash
go build ./... && go test ./...          # 单元测试
go test -tags=integration ./...          # 集成测试，需要 Docker

# 回归测试：不需要 Docker，每个用例使用独立的临时库
DBMQ_TEST_MYSQL_DSN='user:pass@tcp(host:3306)/' DBMQ_TEST_REDIS_ADDR='host:6379' \
  go test -tags=integration -parallel 6 -v ./tests/regression/
# 部分用例有时间上限，机器或数据库繁忙（写入停顿 1 秒以上）时会误报，须空闲时重跑确认
# 另设 DBMQ_TEST_REDIS_CLUSTER_ADDRS='host:7000,host:7001' 可运行 Redis Cluster 用例

(cd internal/rpc && go generate ./...)   # 修改 dbmq.proto 后重新生成，须先安装 protoc、protoc-gen-go@v1.36.11 与 protoc-gen-go-grpc@v1.6.2
cd dbmqapi && go tool gogen ./...        # 修改 dbmqapi/*.go 的 @GET/@POST 注解或接口签名后重新生成
cd dashboard-ui && npm run dev           # 前端开发，lint 用 npm run lint
./build-single-html.sh                   # 修改前端后重新构建内嵌页面并提交
```

- 只支持 MySQL 8.0 及以上，不考虑 5.7。SQL 中不要使用 `MD5`、`SHA1`（9.6 起不再内置）
- 路由不要带尾部斜杠，否则 Gin 会返回 301
- 前端跨域调试：在 `dashboard-ui/.env.local` 中设置 `NEXT_PUBLIC_API_BASE_URL`
- 内嵌前端只能挂载在 `/console/dbmq/ui`，接口随之为 `/console/dbmq/api`（另有 `/dbmq/api/v1`）
- 表结构见 `internal/migrations/create_tables.sql`。增删索引需同步修改对应的 `po.go`（批次表为 `batch_po.go`）与 `create_tables.sql`，消息表还需修改 `migration/seq.go`（`TestSchema_IndexesConsistent` 会校验）

# 三、架构

| 位置 | 职责 |
|---|---|
| `producer.go` | `dbmq.Send(ctx, tx, …)` 把消息写入收件箱 `mq_inbox`，可在使用方的事务中 |
| `consumer*.go` | 消费者。`ConsumerActor` 的状态只在主循环中修改；拉取与提交在调用者 goroutine 中访问数据库 |
| `coordinator*.go` | 把收件箱中的消息转发到消息表并通知消费者（每个实例都运行）；分区分配，收件箱、消息与心跳的清理（只在 Leader 上运行） |
| `dbmqserver`、`dbmqclient` | 使消费者经由 gRPC 消费，不访问数据库。协议见 `internal/rpc/dbmq.proto` |
| `internal/domain`、`internal/repo` | 单表读写：接口在 domain，实现在 repo，返回领域实体 |
| `internal/query` | 跨表与统计查询，只读，直接返回 DTO |
| `internal/interfaces` | 数据库连接的封装 |
| `dbmqapi`、`dashboard-ui` | 管理接口与前端 |

## 收件箱与消费序号 seq

- 所有消息都先写入收件箱 `mq_inbox`，提交后由协调器转发到 `mq_messages`，转发后才可消费。**没有协调器运行时，新消息不可消费**。不要直接写 `mq_messages`：不会被消费，也不会被清理
- 自增 ID 在 INSERT 时分配、COMMIT 后才可见，按它消费会越过“ID 更小但提交更晚”的消息而永久丢失，雪花 ID 同样不行。因此消费位置用转发时分配的 `seq`；新消息的 `mq_messages.id` 就等于 `seq`
- 转发见 `inboxrepo.Relay`：在一个事务中锁住计数行 `mq_message_sequence` 分配序号、把收件箱的行标记为已转发、写入消息与批次。计数行的锁持有到提交，因此序号的顺序就是提交的顺序，不重复、不乱序都由它保证，与 Leader 无关。**必须最先锁计数行**，否则多个实例会死锁
- **逐行标记是否已转发，不能只记录转发到的 ID**，也不能用 `SKIP LOCKED` 或并行转发：都会漏掉提交较晚的消息，或造成乱序
- 已转发的行由 `inboxCleaner` 每 5 秒批量删除，不要在转发时逐行删除
- `seq` 全局递增、允许空洞，且不小于转发时的数据库时间（微秒）：主库故障切换后计数器回退时，新消息的 `seq` 仍大于消费者的位置
- 一次转发中同一分区的连续消息对应 `mq_message_batches` 的一行，最多 1000 条或约 1MB（拉取时按批次的平均大小估计，大小悬殊的不能放在同一批次）。批次内 `seq = last_seq - (last_id - id)`；`created_at` 取其中最新的一条，否则未过期的消息会提前清理
- 读到收件箱的行之后主库可能切换，因此标记时须核对 `@@server_uuid`：新主库上同一 ID 可能是其他 Topic 的消息
- 长时间未提交的写事务会使读取收件箱变慢（期间每转发 10 万条约慢 25 毫秒），由 `relayer` 降低频率，不影响发送

## 消息体

- `mq_messages.payload` 为 LONGBLOB，原样保存。**不能改回 JSON 列**：MySQL 会改写大整数、小数与重复键。`MessagePO.Body` 必须是 `[]byte`
- `mq_messages` 的旧列 `body` 是恒为 NULL 的生成列，**不要删除**：它使漏停的旧版生产者写入直接报错，而不是写入后永远不被消费
- 生产者只接受空消息体或合法 JSON

## 数据库访问

- 使用方传入的 DB 都要经过 `interfaces.Plain`：只借用其连接池、日志与 ctx，SQL 由本库自己的 gorm 实例生成。使用方的 gorm 配置与插件（读写分离、`CreateBatchSize`、填充 ID 的回调等）会影响正确性
- 能写成单条语句的就写成单条。需要事务时由 `txPool` 开启，**不要改用 `sql.Tx`**：主机断电后，它的锁与快照约 15 秒释放，否则会保留 8 小时；提交与回滚也受 ctx 限制
- 一次发送需要多条 INSERT 时，在使用方的事务中须用 `inboxrepo.atomically`，不要用 gorm 的嵌套事务
- 写入收件箱时用 `SELECT ... FOR SHARE` 子查询取得 Topic 名称，不存在则报错：不需要缓存 Topic，也使删除 Topic 等待未提交的发送
- 后台重复执行的写入（心跳、转发、提交进度）须带 `interfaces.LockWaitHint`：ctx 到期只断开客户端，语句仍在数据库中等待，默认长达一年
- 按主键删除须用 `deleteByIDs`：`DELETE ... WHERE id IN (...)` 在表较小时会扫描全表，被未提交的发送阻塞
- **统计只查批次表，不要对 `mq_messages` 聚合 `payload`**，也不要在批次表上聚合 `created_at`（需要回表）
- 每行进度查一条消息时，用常量条件逐个查询再 `UNION ALL`，不要写成关联子查询：优化器会扫描整个分区

## 消费与提交

- `Poll` 总是从已提交的位置开始拉取，未提交的消息会再次投递。**不能只投递其后的新消息**：处理失败的消息会被后续提交越过
- 分区有未提交的消息时，新消息不会使 Poll 提前返回，要等提交后或等满 `timeout`；否则每到一条新消息，未提交的都会重投一次
- 进度只进不退，旧代际的提交会被忽略。在业务事务中提交进度会直接报错，但普通的 `*gorm.DB` 无法识别，见 `Consumer.CommitMessages` 的注释
- 一次拉取的消息体总量不超过 1MB、消息的位置不超过 2 万条，否则大消息积压或网络慢时会一直超时、消费停住
- 各分区的位置用 `UNION ALL` 合并查询，**不要改回逐分区查询**：分区多、网络延迟高时会一直超时
- 没有积压时，两次投递至少间隔 `MinPollInterval`，否则每条消息都会唤醒所有消费组。分区特别多、数据库负担高时可以调大
- 分区首次分配时登记起始位置，已有进度时不得改变，并以数据库中的为准，否则 latest 策略会跳过消息

## 经由 dbmqserver 消费

- 目的是减少数据库的负担：每条消息只读取一次，放在内存中供所有消费组使用（`messagerepo.Recent`）；各消费组的提交合并写入（`committer`）。100 个消费组、每秒 50 条消息时，每秒的语句由约 1800 条降为 500 条
- 消费者仍是 `ConsumerActor`，只是把仓储与通知换成 gRPC 实现。server 不保存消费者的状态，可以运行多个。**不要在 server 中另外实现分区分配、重新投递等逻辑**
- 发送不经过 server：消息须与业务数据在同一个事务中写入收件箱
- `Recent` 按批次的 ID 读取新批次：它在持有计数行的锁期间分配，顺序就是提交的顺序。每次都核对上次读到的最后一个批次是否还在，否则清空内存重新开始：主库切换或断电丢失最近的事务后，新批次的 ID 可能更小，不核对会漏掉它们
- 每个分区的 `floor` 之后的消息都在内存中，从更早的位置拉取时查询数据库。超过 2 秒没有读到最新的消息时也直接查询，不能当作没有新消息
- 合并的提交与读取的一页都有大小上限，**不要去掉或明显调大**：在时限内完不成时会整批重来，一直没有进展
- 客户端只使用其中一个 server（`pick_first`），**不要改为轮流使用**：各 server 读到新消息的时刻略有先后，收到通知后可能拉取不到，要多等一次空闲检查
- 客户端须设置重连间隔的上限与接收消息的大小：gRPC 默认最长等 2 分钟才重连，默认拒收大于 4MB 的响应
- 地址变化而换用其他 server 时，gRPC 会保留原连接上的流，因此 `Client.watch` 在连接状态变化时须主动结束监听，否则收到的一直是原来的 server 的通知

## 主库故障切换

- 异步复制的故障切换会丢失最近的事务，其中可能有使用方的处理结果与进度，而消息已经复制。因此数据库实例（`@@server_uuid`）变化，或进度小于已写入过的位置时，消费者退回数据库中的进度重新投递（`progressLost`），**不能从内存中的位置继续**
- 拉取与提交的语句都自带对实例的核对，不符时重新读取进度
- 实例变化后，Leader 使各消费组重新均衡一次；清理也重新读取低水位线，否则会删除须重新投递的消息

## 重新均衡

- `generation_id` 每次均衡时递增，且不小于当时的 Unix 秒数，否则删除消费组或故障切换后代际变小，之后的提交会被忽略
- 每个 Topic 的分区平均分给其订阅者，再使各成员的总数尽量相等；分配时先让分区留在当前的持有者，再逐个移动（`balance`），**不要每次重新分配**
- 以相同的 ClientID 重启时用 `heartbeat.Repo.Register`，分区已被收回的只重置一次代际，否则读到空就退出的定时任务会一直认为没有消息
- 消费者首次就绪约需 4～13 秒：等协调器检查（`RebalanceInterval`）与下一次心跳
- 心跳的写入与判断都用数据库时间，**不要与 `time.Now()` 直接比较**，需要时先用 `heartbeatrepo.ClockOffset` 校正

## 消息清理

- 只删除同时满足两个条件的：所有在线且订阅的消费组都已消费（低水位线）；超过保留时间（`retention_ms` 优先于 `retention_hours`，都没有时用 `DefaultRetentionAge`，负数为永久保留）
- 是否过期按读取低水位线之前的时刻判断，**不要用当前时间**；只能在读取低水位线时所在的数据库实例上删除
- 成为 Leader 后，须等同一个数据库实例连续可用满一个 `HeartbeatTimeout` 才开始清理（`awaitHeartbeats`），否则数据库长时间停机后，在线消费者会被当作已下线，未消费的消息被删除

## 通知（Redis 可选）

- 由协调器在转发后发出，须设置 `CoordinatorConfig.Redis`，且每个协调器都要设置。因此收到通知时消息必定可以消费，不需要重试
- 使用普通的 `PUBLISH`/`SUBSCRIBE`，**不要改用分片频道**：一个消费者的分区位于不同 slot。也**不要改用 go-redis 的 `PubSub.Channel`**：对端断电时它不会重连
- 转发与消费者的主循环中都不能有访问 Redis 的阻塞操作。空闲的 Poll 每 5 秒检查一次新消息，**不能只依赖通知**：订阅正常时也可能收不到
- **不要在 Redis 中保存“已通知”之类的状态**：任何一方异常都会使通知长时间失效
- 等待时忽略有未提交消息的分区的通知（`wait`），否则它的每条新消息都会使其他分区被反复查询

## 管理接口

- 请求方造成的错误用 `badRequest`、`notFound`、`conflict` 返回 4xx，其他返回 500
- 消费组在线时不能删除其进度：重新均衡时会重新确定位置，跳过积压或从头投递
- 开销随数据量增长的统计用 `internal/query/cache.go` 短暂缓存

# 四、部署与运维

## MySQL

- 所有服务必须连接同一个主库，不能使用读写分离或多个可写的主库。启动时会检查，只读实例返回 `ErrReadOnly`；从库须开启 `super_read_only`
- 隔离级别为 READ COMMITTED 或 REPEATABLE READ，不要设置 `sql_select_limit`，否则会漏读消息。只在启动时检查一次，运行中不要用 `SET SESSION` 修改共用连接池的连接
- `binlog_format` 为 ROW 或 MIXED；`autocommit`、`completion_type` 保持默认
- 所有服务的 DSN：`charset=utf8mb4`、`parseTime=true`，`loc` 一致并与会话 `time_zone` 相符。时区不要有夏令时
- DSN 还应设置 `readTimeout`（长于最慢的语句）；通过 DNS 切换主库的，加 `rejectReadOnly=true`
- DSN 还应设置 `innodb_lock_wait_timeout=5` 与 `lock_wait_timeout=10`（秒，MySQL 默认 50 秒与一年）：客户端超时后，语句仍在数据库中等锁，每次重试都多占一条连接。写入被挂起时（半同步等不到从库、磁盘写满、`mysqldump` 不带 `--single-transaction`），不设置的话每个消费者最多占 11～15 条，协调器则一直增加，实测 1 个消费者加 2 个协调器约 4 分钟占满 151 条。代价是同一连接池的业务语句也只等这么久
- 连接池必须设置 `SetMaxIdleConns`（与 `SetMaxOpenConns` 相同）和 `SetConnMaxIdleTime`（短于 `wait_timeout`）：Go 默认只保留 2 个空闲连接，并发高时会耗尽本机端口
- `max_connections` 留有余量：数据库的写入被挂起时，超时的语句仍占用连接
- 异步复制的故障切换可能丢失最近的事务，不能接受时使用半同步复制，并设置 `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`
- 每次心跳会把消费者的整行写入 binlog，订阅的 Topic 很多时日志量大，可调大 `HeartbeatInterval` 或设置 `binlog_row_image=MINIMAL`
- 对消息表执行 DDL 前，先确认 `information_schema.INNODB_TRX` 中没有长事务，并设置较短的 `lock_wait_timeout`，否则其后的收发都会排队

## Redis

支持单机、Sentinel、Cluster，不可用时只影响延迟。不要关闭客户端的读超时。

## 协调器

- 至少部署两个实例。正常停止时约 5 秒内接管，崩溃时约 15 秒
- `HeartbeatTimeout` 须明显大于所有消费者的 `HeartbeatInterval`（默认 30 秒与 3 秒），否则成员反复被判为离线，消费停摆
- `InitDB` 创建默认锁表；`LockTable` 使用其他表名时，先调用 `AdminClient.InitLeaderLock`
- `NodeAddr` 会附加随机后缀，**不要去掉**：两个实例标识相同时都会成为 Leader

## dbmqserver

- 消费组较多时使用：`cmd/dbmq-server` 可独立运行，也可以在自己的程序中使用 `dbmqserver` 包。自带协调器，不需要另外部署；至少运行两个
- 消费者用 `dbmqclient.New` 与 `Client.NewConsumer` 代替 `dbmq.NewConsumer`，其余代码不变。可以逐个服务切换，与直接连接数据库的消费者可同时存在；后者启用了 Redis 通知的，`Config.Coordinator.Redis` 也须设置
- `dbmqclient.Config` 的 `Addrs` 与 `Conn` 二选一。地址来自 Nacos 等注册中心时，自行用 `grpc.NewClient` 建立连接并传入 `Conn`，须带上 `dbmqclient.DialOptions()`，且不能使用轮询等负载均衡。`dbmq-server` 不会自动注册，须自行登记，或在自己的程序中使用 `dbmqserver` 包并注册
- server 正常停止时，消费者立即改用其他的；server 所在主机断电时约需 15 秒，因此 `HeartbeatTimeout` 不要小于默认值
- 某个 server 自己连不上数据库而进程仍在运行时，连着它的消费者不会改用其他的，要等它恢复、停止它或从注册中心中去掉它
- 各消费组的提交合并写入，其中一个消费组的进度行被长时间锁住时（如手工修改后没有提交事务），同一 server 上的其他消费组也无法提交，释放后自行恢复
- 消费者不连接数据库，在业务事务中提交进度时不会报错：须先提交业务事务，再提交进度
- 不加密时令牌以明文传输，经过不可信的网络时须设置 TLS

## 监控

- 积压：`seq > last_consumed_seq` 的消息数，见 `internal/query/lag.go`（seq 有空洞，不能直接相减），不含尚未转发的
- 待转发的消息：`SELECT COUNT(*) FROM mq_inbox WHERE pending = 1`，持续增长说明没有协调器在运行，或其中有 Topic 不存在的消息
- 默认日志级别为 Debug，上线前应调高

## 消费者一直没有消息

1. 是否有 Coordinator 在运行：`SELECT * FROM mq_coordinator_leader_lock`
2. 是否分到分区：`SELECT consumer_id, generation_id, assigned_partitions, last_heartbeat FROM mq_consumer_heartbeats WHERE group_id = 'x'`。`generation_id` 应大于 0；其中若有旧版实例，分给它的分区会一直积压
3. 消息是否已转发：见上面的监控

## 修改与清空

- 分区数创建后不能修改。保留时间用 SQL 修改（毫秒）：先执行 `SET SESSION innodb_lock_wait_timeout = 1`，再 `UPDATE mq_topics SET configs = JSON_SET(configs, '$.retention_ms', 86400000) WHERE topic_name = 'x'`
- 清空个别 Topic：用 `AdminClient.DeleteTopics` 删除后重建
- 全部清空：停止所有服务，同时清空 `mq_inbox`、`mq_messages` 与 `mq_message_batches`，**不要清空 `mq_message_sequence`**
- 重新消费：先停止该消费组，再用 SQL 改小 `mq_consumer_group_progress.last_consumed_seq`
- 名称含 `/` 的 Topic 和消费组无法通过 HTTP 接口管理，用 `AdminClient`

## 从旧版（按消息 ID 消费）升级

存在表 `mq_consumer_group_consumption_progress` 即为旧版，`InitDB` 会拒绝执行，必须停机迁移：

1. 停止所有生产者、消费者、协调器，备份数据库
2. `DBMQ_MYSQL_DSN='user:pass@tcp(host:3306)/dbname' go run ./cmd/dbmq-migrate up`，中断后重跑即可
3. 部署并启动新版

回滚：停止所有服务，执行 `go run ./cmd/dbmq-migrate down`，再启动旧版。收件箱中的消息会先全部转发；账号还需要 LOCK TABLES 权限。

- 会重建消息表，空闲磁盘须不少于其 3 倍；先结束长查询和备份
- 每 5 秒输出一次百分比与预计剩余时间，同时写入当前目录的 `dbmq-migrate.log`（`-log` 可修改）。重建时的百分比需要 `performance_schema` 的 SELECT 权限，没有时只显示已用时间
- 账号需要这些表的 SELECT、INSERT、UPDATE、DELETE、CREATE、ALTER、DROP 权限；按表授权的，还须为服务账号授予新表的读写权限
- 工具会检查未停止的消费者与协调器，但升级时**查不到生产者**，也查不到使用自定义 `LockTable` 的协调器，须人工确认
- 引用了 `mq_messages.body` 的触发器、视图需自行修改
- 用 Ctrl-C 或 SIGTERM 中断，不要用 `kill -9`：语句会继续执行，须等它结束才能重跑
