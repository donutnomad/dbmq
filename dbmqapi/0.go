package dbmqapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/donutnomad/dbmq"
	"github.com/donutnomad/dbmq/internal/domain/consumergroup"
	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/heartbeat"
	"github.com/donutnomad/dbmq/internal/domain/manualassignment"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/query"
	"github.com/donutnomad/dbmq/internal/repo/manualassignmentrepo"
	"github.com/gin-gonic/gin"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

//go:generate go tool gogen ./...

type Deps struct {
	DB            interfaces.DB
	TopicQuery    query.TopicQuery
	ConsumerQuery query.ConsumerQuery
	MessageQuery  query.MessageQuery
	ClusterQuery  query.ClusterQuery

	AdminClient          *dbmq.AdminClient
	Producer             *dbmq.Producer // 用于重发消息，启动时连接的是只读实例则为 nil。没有 Redis，不发送通知：空闲的消费者最长在一次 Poll 的 timeout 后收到
	ManualAssignmentRepo manualassignment.Repo
	ConsumerGroupRepo    consumergroup.Repo
	HeartbeatRepo        heartbeat.Repo
	ProgressRepo         consumerprogress.Repo
	StartTime            func() int64 // 返回启动时间戳（秒）
}

func (d *Deps) GetBrokerMetrics(ctx context.Context) (*query.BrokerMetrics, error) {
	result, err := d.ClusterQuery.GetBrokerMetrics(ctx, d.StartTime)
	if err != nil {
		return nil, err
	}
	result.Version = dbmq.Version()
	return result, nil
}

// checkGroup 消费组不存在时返回 404，以免写错名称时误以为没有积压或已删除
func (d *Deps) checkGroup(ctx context.Context, groupID string) error {
	exists, err := d.ConsumerQuery.GroupExists(ctx, groupID)
	if err == nil && !exists {
		err = notFound("consumer group not found: %s", groupID)
	}
	return err
}

// checkTopic Topic 或分区不存在时返回 404，partition 为 nil 时只检查 Topic
func (d *Deps) checkTopic(ctx context.Context, name string, partition *uint) error {
	topics, err := d.AdminClient.DescribeTopics(ctx, []string{name})
	if err == nil && partition != nil && *partition >= uint(topics[name].NumPartitions) {
		err = notFound("partition %d not found: topic %s has %d partitions", *partition, name, topics[name].NumPartitions)
	}
	return err
}

// onGinBind 绑定请求参数
func onGinBind(c *gin.Context, val any, typ string) bool {
	var err error
	switch typ {
	case "JSON":
		err = c.ShouldBindJSON(val)
	case "FORM":
		err = c.ShouldBind(val)
	case "QUERY":
		err = c.ShouldBindQuery(val)
	default:
		err = c.ShouldBind(val)
	}
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return true
}

// apiError 由请求方造成的错误，以指定的状态码返回；其他错误一律返回 500
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func badRequest(format string, args ...any) error {
	return &apiError{http.StatusBadRequest, fmt.Sprintf(format, args...)}
}

func notFound(format string, args ...any) error {
	return &apiError{http.StatusNotFound, fmt.Sprintf(format, args...)}
}

func conflict(format string, args ...any) error {
	return &apiError{http.StatusConflict, fmt.Sprintf(format, args...)}
}

// onGinResponse 响应处理
func onGinResponse[T any](c *gin.Context, data T, err error) {
	if err != nil {
		status := http.StatusInternalServerError
		var (
			apiErr       *apiError
			invalidTopic *dbmq.ErrInvalidTopic
			unknownTopic *dbmq.ErrUnknownTopicOrPartition
			topicExists  *dbmq.ErrTopicAlreadyExists
			mysqlErr     *mysql.MySQLError
		)
		switch {
		case errors.As(err, &apiErr):
			status = apiErr.status
		case errors.As(err, &unknownTopic), errors.Is(err, gorm.ErrRecordNotFound), errors.Is(err, manualassignmentrepo.ErrNotFound):
			status = http.StatusNotFound
		case errors.As(err, &topicExists), errors.Is(err, manualassignmentrepo.ErrDuplicate):
			status = http.StatusConflict
		case errors.As(err, &invalidTopic),
			errors.As(err, &mysqlErr) && (mysqlErr.Number == 1264 || mysqlErr.Number == 1406): // 数值超出范围、内容过长
			status = http.StatusBadRequest
		}
		c.JSON(status, gin.H{"success": false, "error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

// onGinBindErr 绑定错误处理
func onGinBindErr(c *gin.Context, err error) {
	c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
}
