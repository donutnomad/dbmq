package inboxrepo

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/inbox"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"github.com/donutnomad/dbmq/internal/interfaces"
	"github.com/donutnomad/dbmq/internal/repo/topicrepo"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

const (
	insertChunkSize = 100 // 单条 INSERT 的消息数，另受 insertChunkBytes 限制
	// insertChunkBytes 单条 INSERT 的大致字节数。服务端的 max_allowed_packet 可能只有几 MB，超出时会断开连接
	insertChunkBytes = 1 << 20

	rollbackTimeout = 5 * time.Second
)

func (r *mysqlRepo) Add(ctx context.Context, messages []*message.Message) error {
	chunks := insertChunks(messages)
	var err error
	if len(chunks) == 1 { // 单条语句本身要么成功要么不写入，省去开启事务或保存点的往返
		tx := r.db.WithContext(ctx)
		err = interfaces.RetryDeadlock(tx, func() error { return insert(tx, chunks[0]) })
	} else {
		err = atomically(ctx, r.db, func(tx *gorm.DB) error {
			for _, chunk := range chunks {
				if err := insert(tx, chunk); err != nil {
					return err
				}
			}
			return nil
		})
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1048 { // topic 列为 NULL，见 insert
		return inbox.ErrUnknownTopic
	}
	return err
}

// insertChunks 把消息分成多组，每组由一条 INSERT 写入
func insertChunks(messages []*message.Message) (chunks [][]*message.Message) {
	start, size := 0, 0
	for i, m := range messages {
		n := len(m.Body) + len(m.MessageKey)
		for k, v := range m.Headers {
			n += len(k) + len(v)
		}
		if i > start && (i-start == insertChunkSize || size+n > insertChunkBytes) {
			chunks = append(chunks, messages[start:i])
			start, size = i, 0
		}
		size += n
	}
	if start < len(messages) {
		chunks = append(chunks, messages[start:])
	}
	return chunks
}

// insert 以一条语句写入消息，并确认各 Topic 存在：不存在时子查询为 NULL，语句报错。
//
// FOR SHARE 使删除 Topic 须等待本事务结束，否则删除之后仍会有它的消息提交。
// 指定 sql_mode：非严格模式下，多行 INSERT 中的 NULL 会变成空字符串而不报错
func insert(tx *gorm.DB, messages []*message.Message) error {
	var values strings.Builder
	args := make([]any, 0, 6*len(messages))
	checked := make(map[string]bool)
	for i, m := range messages {
		if i > 0 {
			values.WriteByte(',')
		}
		if checked[m.Topic] {
			values.WriteString("(?,?,?,?,?,?)")
		} else {
			checked[m.Topic] = true
			values.WriteString("((SELECT `topic_name` FROM " + topicrepo.TopicPO{}.TableName() + " WHERE `topic_name` = ? FOR SHARE),?,?,?,?,?)")
		}
		headers := []byte("{}")
		if len(m.Headers) > 0 {
			var err error
			if headers, err = json.Marshal(m.Headers); err != nil {
				return err
			}
		}
		body := m.Body
		if body == nil {
			body = []byte{} // nil 会写成 NULL，空消息体应存为空串
		}
		args = append(args, m.Topic, m.MessageKey, string(headers), body, len(body), m.CreatedAt)
	}
	return tx.Exec("INSERT /*+ SET_VAR(sql_mode='STRICT_ALL_TABLES') */ INTO "+table+
		" (`topic`, `message_key`, `headers`, `payload`, `size_bytes`, `created_at`) VALUES "+values.String(), args...).Error
}

// atomically 在事务中执行 write，失败时撤销其全部写入；db 已在使用方的事务中时使用保存点。
//
// 与删除 Topic 加锁顺序不同，可能死锁，因此 write 可能执行多次；在使用方的事务中时不重试：死锁已使整个事务回滚。
//
// 不用 gorm 的嵌套事务：它用同一个 ctx 回滚到保存点，ctx 已到期时语句不会发出，且不报错。
// 使用方随后提交的话，返回了错误的发送仍会写入一部分
func atomically(ctx context.Context, db interfaces.DB, write func(tx *gorm.DB) error) (err error) {
	tx := db.WithContext(ctx)
	if !interfaces.InTransaction(tx) {
		return interfaces.RetryDeadlock(tx, func() error { return tx.Transaction(write) })
	}
	const savepoint = "dbmq_send"
	if err := tx.SavePoint(savepoint).Error; err != nil {
		return err
	}
	done := false
	defer func() {
		if done && err == nil {
			return
		}
		// 忽略错误：保存点不存在说明整个事务已因死锁回滚；连接已断开（执行超时时驱动会断开）时事务也会回滚，均不会残留
		undo, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		_ = tx.WithContext(undo).RollbackTo(savepoint).Error
	}()
	err = write(tx)
	done = true
	return err
}
