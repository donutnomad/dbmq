-- 创建dbmq消息队列系统的数据库表
-- 基于 /internal/db/schema.go 生成

-- Topic元数据表
CREATE TABLE `mq_topics` (
    `topic_name` VARCHAR(255) NOT NULL COMMENT 'Topic名称',
    `partition_count` INT UNSIGNED NOT NULL COMMENT '分区数量，创建后不可修改',
    `configs` JSON NOT NULL COMMENT 'Topic级别配置, e.g. {"retention_ms": 604800000}',
    `created_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (`topic_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='Topic元数据表';

-- 收件箱：生产者在自己的事务中写入，由协调器转发到消息表，之后定时删除
CREATE TABLE `mq_inbox` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `topic` VARCHAR(255) NOT NULL COMMENT 'Topic名称',
    `message_key` VARCHAR(255) NOT NULL COMMENT '消息的业务Key, 用于分区策略',
    `headers` JSON NOT NULL COMMENT '消息头信息',
    `payload` LONGBLOB NOT NULL COMMENT '消息体，原样保存',
    `size_bytes` BIGINT NOT NULL COMMENT '消息体的字节数，使转发时无需读取消息体',
    `created_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '消息创建时间',
    `pending` TINYINT NULL DEFAULT 1 COMMENT '1表示待转发，NULL表示已转发',
    PRIMARY KEY (`id`),
    INDEX `idx_pending` (`pending`) COMMENT '查找待转发与待删除的消息'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='收件箱';

-- 消息持久化日志表
CREATE TABLE `mq_messages` (
    `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '全局唯一ID，转发时分配',
    `created_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '消息创建时间',
    `topic` VARCHAR(255) NOT NULL COMMENT '消息所属Topic',
    `partition` INT UNSIGNED NOT NULL COMMENT '消息所属分区',
    `message_key` VARCHAR(255) NOT NULL COMMENT '消息的业务Key, 用于分区策略',
    `headers` JSON NOT NULL COMMENT '消息头信息',
    `payload` LONGBLOB NOT NULL COMMENT '消息体，原样保存。不使用 JSON 列：它会改写数字',
    `body` LONGBLOB GENERATED ALWAYS AS (NULL) VIRTUAL COMMENT '旧版消息体列，保留以拒绝旧版写入',
    PRIMARY KEY (`id`),
    INDEX `idx_topic_partition_created` (`topic`, `partition`, `created_at`) COMMENT '分区消息列表',
    INDEX `idx_topic_created` (`topic`, `created_at`) COMMENT 'Topic消息列表'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消息持久化日志表';

-- 消息批次表：一次转发中同一分区的一段连续消息，与消息在同一事务中写入
-- 批次内消息的 seq = last_seq - (last_id - id)
CREATE TABLE `mq_message_batches` (
    `id` BIGINT NOT NULL AUTO_INCREMENT,
    `topic` VARCHAR(255) NOT NULL COMMENT 'Topic名称',
    `partition` INT UNSIGNED NOT NULL COMMENT '分区号',
    `first_id` BIGINT NOT NULL COMMENT '首条消息ID',
    `last_id` BIGINT NOT NULL COMMENT '末条消息ID',
    `size_bytes` BIGINT NOT NULL DEFAULT 0 COMMENT '消息体总字节数，使统计无需读取消息体',
    `last_seq` BIGINT NOT NULL COMMENT '末条消息的消费序号',
    `created_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '消息创建时间，用于按保留时间清理',
    PRIMARY KEY (`id`),
    INDEX `idx_consume` (`topic`, `partition`, `last_seq`, `last_id`, `first_id`, `size_bytes`) COMMENT '消费拉取、清理、延迟与分区统计；后三列用于避免回表'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消息批次表';

-- 消费序号计数器（仅一行）
CREATE TABLE `mq_message_sequence` (
    `id` INT UNSIGNED NOT NULL,
    `next_seq` BIGINT NOT NULL COMMENT '下一个可分配的seq',
    PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消费序号计数器';
INSERT INTO `mq_message_sequence` (`id`, `next_seq`) VALUES (1, 1);

-- 消费组代际与元数据表
CREATE TABLE `mq_consumer_group_generations` (
    `group_id` VARCHAR(255) NOT NULL COMMENT '消费组ID',
    `generation_id` INT UNSIGNED NOT NULL COMMENT '代际ID, 每次再均衡时递增, 不小于当时的Unix秒数',
    `protocol_type` VARCHAR(50) NOT NULL DEFAULT 'consumer' COMMENT '协议类型',
    `leader_id` VARCHAR(255) NOT NULL DEFAULT '' COMMENT '消费组领导者ID',
    `updated_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后更新时间',
    PRIMARY KEY (`group_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消费组代际与元数据表';

-- 消费者心跳与分区分配表
CREATE TABLE `mq_consumer_heartbeats` (
    `group_id` VARCHAR(255) NOT NULL COMMENT '消费组ID',
    `consumer_id` VARCHAR(255) NOT NULL COMMENT '消费者唯一ID',
    `generation_id` INT UNSIGNED NOT NULL COMMENT '消费者当前所属的代际ID',
    `subscribed_topics` JSON NOT NULL COMMENT '订阅的Topic列表',
    `assigned_partitions` JSON NOT NULL COMMENT '被分配的分区',
    `offline` BOOLEAN NOT NULL DEFAULT FALSE COMMENT '是否已下线：true=主动下线，false=在线或超时',
    `last_heartbeat` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '最后心跳时间',
    `offline_at` TIMESTAMP(3) NULL COMMENT '下线时间，仅当offline=true时有效',
    PRIMARY KEY (`group_id`, `consumer_id`),
    INDEX `idx_last_heartbeat` (`last_heartbeat`),
    INDEX `idx_offline_status` (`offline`, `last_heartbeat`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消费者心跳与分区分配表';

-- 消费组消费进度跟踪表
CREATE TABLE `mq_consumer_group_progress` (
    `group_id` VARCHAR(255) NOT NULL COMMENT '消费组ID',
    `topic` VARCHAR(255) NOT NULL COMMENT 'Topic名称',
    `partition` INT UNSIGNED NOT NULL COMMENT '分区号',
    `last_consumed_seq` BIGINT NOT NULL DEFAULT -1 COMMENT '最后成功消费的消息序号(seq)，-1表示还未消费任何消息',
    `subscription_registered_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '消费组首次订阅此分区的时间',
    `subscription_start_watermark` BIGINT NULL COMMENT '订阅时topic的最新消息seq，用于区分消费策略',
    `generation_id` INT UNSIGNED NOT NULL COMMENT '最后更新此记录时的代际ID，用于并发控制',
    `metadata` VARCHAR(255) DEFAULT '' COMMENT '可选的元数据信息',
    `updated_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后更新时间',
    PRIMARY KEY (`group_id`, `topic`, `partition`),
    INDEX `idx_topic_partition` (`topic`, `partition`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消费组消费进度跟踪表';

-- 手动分区分配配置表
-- 用于覆盖默认的自动分区分配策略，支持将特定分区固定分配给特定消费者
-- 匹配规则说明:
--   - 精确匹配: consumer_id_pattern = "worker-1" 匹配 ConsumerID = "worker-1"
--   - 前缀匹配: consumer_id_pattern = "myhost:aa:bb:cc:dd:ee:ff:*" 匹配该前缀开头的所有 ConsumerID
CREATE TABLE `mq_manual_partition_assignments` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '自增主键',
    `group_id` VARCHAR(255) NOT NULL COMMENT '消费组ID',
    `consumer_id_pattern` VARCHAR(255) NOT NULL COMMENT '消费者ID匹配模式：精确值或前缀（以*结尾表示前缀匹配）',
    `topic` VARCHAR(255) NOT NULL COMMENT 'Topic名称',
    `partition` INT UNSIGNED NOT NULL COMMENT '分区号',
    `created_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    `updated_at` TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后更新时间',
    UNIQUE KEY `idx_unique_assignment` (`group_id`, `consumer_id_pattern`, `topic`, `partition`) COMMENT '确保同一分配规则不重复'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='手动分区分配配置表';

-- 协调器 Leader 选举锁表（基于 CAS 方式，由 dbleader 库管理）
-- 若 CoordinatorConfig.LockTable 使用其他表名，本表与下方成员表需同时改名
CREATE TABLE IF NOT EXISTS `mq_coordinator_leader_lock` (
    `lock_name`   VARCHAR(64)     NOT NULL COMMENT '锁名称/组件名',
    `leader_ip`   VARCHAR(64)     NOT NULL COMMENT '当前持有锁的节点地址',
    `expire_time` DATETIME(3)     NOT NULL COMMENT '锁的绝对过期时间',
    `version`     BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '每次易主 +1，Fencing Token',
    PRIMARY KEY (`lock_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='协调器Leader选举锁表';

-- 参与 Leader 选举的协调器实例，用于查看集群成员。表名必须是锁表名加 _members
CREATE TABLE IF NOT EXISTS `mq_coordinator_leader_lock_members` (
    `lock_name`       VARCHAR(64)  NOT NULL COMMENT '锁名称，与锁表对应',
    `instance_id`     CHAR(36)     NOT NULL COMMENT '进程实例ID，每次启动重新生成',
    `node_ip`         VARCHAR(64)  NOT NULL COMMENT '节点地址',
    `mac_address`     VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '第一个非回环网卡的MAC',
    `hostname`        VARCHAR(128) NOT NULL DEFAULT '' COMMENT '主机名',
    `pid`             INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '进程号',
    `os`              VARCHAR(16)  NOT NULL DEFAULT '' COMMENT '操作系统',
    `go_version`      VARCHAR(32)  NOT NULL DEFAULT '' COMMENT 'Go版本',
    `service_version` VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '业务服务版本',
    `description`     VARCHAR(256) NOT NULL DEFAULT '' COMMENT '备注',
    `start_time`      DATETIME(3)  NOT NULL COMMENT '进程启动时间',
    `last_seen`       DATETIME(3)  NOT NULL COMMENT '最近一次心跳时间',
    PRIMARY KEY (`lock_name`, `instance_id`),
    KEY `idx_lock_lastseen` (`lock_name`, `last_seen`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='协调器Leader选举成员表';
