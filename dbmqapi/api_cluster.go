package dbmqapi

import (
	"context"
	"fmt"
	"time"

	"github.com/donutnomad/dbmq"
)

// ClusterAPI 集群管理 API
// @TAG(Cluster)
// @PREFIX(/clusters)
type ClusterAPI interface {
	// List 获取集群列表
	// @GET(/)
	List(ctx context.Context) ([]ClusterResp, error)
	// GetMetrics 获取集群指标
	// @GET(/{clusterId}/metrics)
	GetMetrics(ctx context.Context, clusterId string) (ClusterMetricsResp, error)
	// GetBrokers 获取 Broker 列表
	// @GET(/{clusterId}/brokers)
	GetBrokers(ctx context.Context, clusterId string) ([]BrokerResp, error)
}

type clusterAPI struct {
	deps *Deps
}

func NewClusterAPI(deps *Deps) ClusterAPI {
	return &clusterAPI{deps: deps}
}

func (a *clusterAPI) List(ctx context.Context) ([]ClusterResp, error) {
	return []ClusterResp{
		{
			ClusterID:   "dbmq-cluster",
			Name:        "DBMQ Cluster",
			BrokerCount: 1,
			Status:      "online",
		},
	}, nil
}

func (a *clusterAPI) GetMetrics(ctx context.Context, clusterId string) (ClusterMetricsResp, error) {
	metrics, err := a.deps.ClusterQuery.GetClusterMetrics(ctx)
	if err != nil {
		return ClusterMetricsResp{}, err
	}

	return ClusterMetricsResp{
		TopicCount:         metrics.TopicCount,
		PartitionCount:     metrics.PartitionCount,
		ConsumerGroupCount: metrics.ConsumerGroups,
		TotalMessages:      metrics.MessageCount,
		TotalSizeBytes:     metrics.SizeBytes,
		PendingMessages:    metrics.Pending,
	}, nil
}

func (a *clusterAPI) GetBrokers(ctx context.Context, clusterId string) ([]BrokerResp, error) {
	return []BrokerResp{
		{
			Host:    "localhost",
			Port:    9092,
			Version: dbmq.Version(),
			Uptime:  fmt.Sprintf("%ds", time.Now().Unix()-a.deps.StartTime()),
		},
	}, nil
}
