// API响应类型
export interface APIResponse<T = unknown> {
  success: boolean;
  data?: T;
  error?: string;
  message?: string;
}

// 以下类型与后端 dbmqapi/types.go 的 JSON 一一对应，增删字段时两边一起改

// Topic
export interface TopicMetrics {
  name: string;
  partitionCount: number;
  messageCount: number;
  sizeBytes: number;
  createdAt: string;
  partitionStats?: PartitionStats[]; // 仅查询单个 Topic 时返回
}

// 分区统计信息，没有消息时 firstMessageId 与 lastMessageId 为 -1
export interface PartitionStats {
  partition: number;
  firstMessageId: number;
  lastMessageId: number;
  messageCount: number;
  sizeBytes: number;
  createdAt?: string;
  updatedAt?: string;
}

// 消费组在一个分区的进度与积压
export interface PartitionLag {
  topic: string;
  partition: number;
  currentOffset: number; // 没有进度时为 -1
  latestOffset: number; // 没有消息时为 -1
  lag: number;
  firstMessageId: number;
  lastMessageId: number;
  totalMessageCount: number;
  partitionSizeBytes: number;
  consumedMessages: number;
  remainingMessages: number;
  consumedPercentage: number;
  initialTopicWatermark: number;
  metadata?: string;
  generationId?: number;
  updatedAt?: string;
}

// 消费组
export interface ConsumerGroupMetrics {
  groupId: string;
  state: 'Active' | 'Dead';
  memberCount: number; // 在线成员数
  totalLag: number;
  partitionLags: PartitionLag[]; // 列表接口返回空数组
  members?: GroupMember[]; // 列表接口不返回
  generationId?: number;
  lastActivity?: string;
}

// 消费组成员
export interface GroupMember {
  memberId: string;
  clientId: string;
  generationId: number;
  offline: boolean;
  lastHeartbeat: string;
  offlineAt?: string;
  subscribedTopics?: string[];
  assignment: Record<string, number[]>;
  status: 'online' | 'offline' | 'timeout';
}

export interface Consumer extends GroupMember {
  groupId: string;
}

// 仪表板数据类型
export interface DashboardData {
  topics: TopicMetrics[];
  consumerGroups: ConsumerGroupMetrics[];
  stats: DBMQStats;
  manualAssignments: ManualAssignment[];
  system: {
    uptime: number;
    version: string;
  };
  timestamp: string;
}

// 消息类型
export interface Message {
  id: number;
  topic: string;
  partition: number;
  offset: number;
  key: string;
  value: string;
  timestamp: string;
  size: number;
  headers: Record<string, string> | null;
}

// Topic创建请求类型
export interface NewTopicRequest {
  name: string;
  numPartitions: number;
  config?: {
    retention_ms?: number;
  };
}

// 集群相关类型
export interface ClusterInfo {
  clusterId: string;
  name: string;
  brokerCount: number;
  status: string;
}

export interface ClusterMetricsDetail {
  topicCount: number;
  partitionCount: number;
  consumerGroupCount: number;
  totalMessages: number;
  totalSizeBytes: number;
  pendingMessages: number;
}

export interface BrokerInfo {
  brokerId: number;
  host: string;
  port: number;
  version: string;
  uptime: string;
}

// DBMQ 统计信息类型
export interface DBMQStats {
  cluster: ClusterMetricsDetail;
  broker: BrokerInfo;
  system: {
    uptime: number;
    version: string;
  };
}

// 手动分区分配相关类型
export interface ManualAssignment {
  id: number;
  group_id: string;
  consumer_id_pattern: string;
  topic: string;
  partition: number;
  created_at: string;
  updated_at: string;
}

export interface CreateManualAssignmentRequest {
  group_id: string;
  consumer_id_pattern: string;
  topic: string;
  partition: number;
}

// 消费严重滞后的进度
export interface StaleProgress {
  groupId: string;
  topic: string;
  partition: number;
  lastConsumedMessageId: number;
  consumedMsgAt: string;
  latestMsgId: number;
  latestMsgAt: string;
  staleDays: number;
  lagCount: number;
  progressUpdatedAt: string;
}

// 孤立残留进度（group 已被废弃，但 progress 残留）
export interface DetachedProgress {
  groupId: string;
  topic: string;
  partition: number;
  lastConsumedMessageId: number;
  progressGenerationId: number;
  progressUpdatedAt: string;
  detachedDays: number;
}

// 重发消息相关类型
export interface ResendMessageItem {
  topic: string;
  messageId: number;
  key?: string;
}

export interface ResendMessagesRequest {
  messages: ResendMessageItem[];
  targetTopic?: string;
  overrideHeaders?: Record<string, string>;
}

export interface ResendResult {
  originalMessageId: number;
  success: boolean;
  error?: string;
}

export interface ResendMessagesResponse {
  successCount: number;
  failedCount: number;
  results: ResendResult[];
}
