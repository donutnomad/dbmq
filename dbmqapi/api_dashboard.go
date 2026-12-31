package dbmqapi

import (
	"context"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/query"
	"golang.org/x/sync/errgroup"
)

// DashboardAPI 仪表板 API
// @TAG(Dashboard)
type DashboardAPI interface {
	// GetDashboardData 获取仪表板数据
	// @GET(/dashboard/data)
	GetDashboardData(ctx context.Context) (DashboardDataResp, error)
}

type dashboardAPI struct {
	deps *Deps
}

func NewDashboardAPI(deps *Deps) DashboardAPI {
	return &dashboardAPI{deps: deps}
}

func buildManualAssignmentResponses(assignments []*manualassignment.Assignment) []ManualAssignmentResp {
	result := make([]ManualAssignmentResp, len(assignments))
	for i, assign := range assignments {
		result[i] = ManualAssignmentResp{
			ID:                assign.ID,
			GroupID:           assign.GroupID,
			ConsumerIDPattern: assign.ConsumerIDPattern,
			Topic:             assign.Topic,
			Partition:         assign.Partition,
			CreatedAt:         assign.CreatedAt,
			UpdatedAt:         assign.UpdatedAt,
		}
	}
	return result
}

func (a *dashboardAPI) GetDashboardData(ctx context.Context) (DashboardDataResp, error) {
	var (
		topics      []query.TopicMetrics
		groups      []query.ConsumerGroupMetrics
		assignments []*manualassignment.Assignment
		cluster     *query.ClusterMetrics
	)

	g, gCtx := errgroup.WithContext(ctx)
	if interfaces.InTransaction(a.deps.DB.WithContext(ctx)) {
		g.SetLimit(1) // 一个事务只有一个连接，不能并发使用
	}
	g.Go(func() (err error) {
		topics, err = a.deps.TopicQuery.GetAllTopicsMetrics(gCtx, false)
		return err
	})
	g.Go(func() (err error) {
		groups, err = a.deps.ConsumerQuery.GetAllConsumerGroupsSummary(gCtx)
		return err
	})
	g.Go(func() (err error) {
		assignments, err = a.deps.ManualAssignmentRepo.GetAll(gCtx)
		return err
	})
	g.Go(func() (err error) {
		cluster, err = a.deps.ClusterQuery.GetClusterMetrics(gCtx)
		return err
	})
	if err := g.Wait(); err != nil {
		return DashboardDataResp{}, err
	}

	stats := buildStats(cluster, a.deps.uptime())
	return DashboardDataResp{
		Topics:            buildTopics(topics),
		ConsumerGroups:    buildConsumerGroups(groups, false),
		Stats:             stats,
		ManualAssignments: buildManualAssignmentResponses(assignments),
		System:            stats.System,
		Timestamp:         time.Now().Format(time.RFC3339),
	}, nil
}
