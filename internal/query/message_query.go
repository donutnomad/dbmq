package query

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"

	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/messagerepo"
)

// MessageQuery 消息查询接口
type MessageQuery interface {
	// Search 搜索消息
	Search(ctx context.Context, req MessageSearchRequest) (*MessageSearchResult, error)
	// GetByID 按消息主键 ID 查询单条消息，未找到返回 (nil, nil)
	GetByID(ctx context.Context, id int64) (*MessageRecord, error)
}

// messageQueryMySQL 消息查询 MySQL 实现
type messageQueryMySQL struct {
	db interfaces.DB
}

// NewMessageQuery 创建消息查询实例
func NewMessageQuery(db interfaces.DB) MessageQuery {
	return &messageQueryMySQL{db: db}
}

// likeEscaper 转义 LIKE 的通配符。不用默认的反斜杠：sql_mode 含 NO_BACKSLASH_ESCAPES 时无效
var likeEscaper = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")

// Search 搜索消息
func (q *messageQueryMySQL) Search(ctx context.Context, req MessageSearchRequest) (*MessageSearchResult, error) {
	limit := req.Limit
	if limit <= 0 || limit > 500 {
		limit = 50
	}

	query := q.db.WithContext(ctx).Where("topic = ?", req.Topic)

	if req.Partition != nil {
		query = query.Where("`partition` = ?", *req.Partition)
	}

	from, to := req.FromTime, req.ToTime
	if from != nil && to != nil && from.Truncate(time.Microsecond).Equal(to.Truncate(time.Microsecond)) { // 起止相同时（驱动只保留到微秒），MySQL 不按 ORDER BY 倒序返回 >= x AND <= x 的结果
		query, from, to = query.Where("created_at = ?", *from), nil, nil
	}
	if from != nil {
		query = query.Where("created_at >= ?", *from)
	}
	if to != nil {
		query = query.Where("created_at <= ?", *to)
	}

	if req.Search != "" {
		pattern := "%" + likeEscaper.Replace(req.Search) + "%"
		query = query.Where("(message_key LIKE ? ESCAPE '!' OR `payload` LIKE ? ESCAPE '!')", pattern, pattern)
	}

	// 按关键字搜索需要读取全部消息体。限制时长：客户端断开后，数据库仍会继续执行。
	// 两条语句合计不超过 Server 的 WriteTimeout（30 秒），否则客户端收不到错误信息
	const maxTime = "/*+ MAX_EXECUTION_TIME(14000) */ "

	// 统计总数
	var total int64
	if err := query.Session(&gorm.Session{}).Model(&messagerepo.MessagePO{}).Select(maxTime + "COUNT(*)").Scan(&total).Error; err != nil {
		return nil, searchError(err)
	}

	// 查询消息
	var messages []messagerepo.MessagePO
	if err := query.Session(&gorm.Session{}).Select(maxTime + "*").Order("created_at DESC, id DESC").Offset(int(req.Offset)).Limit(limit).Find(&messages).Error; err != nil {
		return nil, searchError(err)
	}

	// 转换为查询层 DTO
	records := make([]MessageRecord, len(messages))
	for i, msg := range messages {
		records[i] = MessageRecord{
			ID:         msg.ID,
			Topic:      msg.Topic,
			Partition:  msg.Partition,
			MessageKey: msg.MessageKey,
			Body:       msg.Body,
			Headers:    msg.Headers.Data(),
			CreatedAt:  msg.CreatedAt,
		}
	}

	return &MessageSearchResult{
		Messages: records,
		Total:    total,
	}, nil
}

func searchError(err error) error {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 3024 {
		return errors.New("search took too long, narrow it down by partition or time range")
	}
	return err
}

// GetByID 按消息主键 ID 查询单条消息，未找到返回 (nil, nil)
func (q *messageQueryMySQL) GetByID(ctx context.Context, id int64) (*MessageRecord, error) {
	var msg messagerepo.MessagePO
	err := q.db.WithContext(ctx).Where("id = ?", id).First(&msg).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		return nil, err
	}

	return &MessageRecord{
		ID:         msg.ID,
		Topic:      msg.Topic,
		Partition:  msg.Partition,
		MessageKey: msg.MessageKey,
		Body:       msg.Body,
		Headers:    msg.Headers.Data(),
		CreatedAt:  msg.CreatedAt,
	}, nil
}
