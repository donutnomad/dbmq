package dbmq_test

import (
	"context"
	"log"
	"time"

	"github.com/donutnomad/dbmq"
	"gorm.io/gorm"
)

type (
	txKey  struct{}
	gormDB = gorm.DB // 避免嵌入的字段名 DB 与方法 DB() 冲突
)

// txDB 使用 ctx 中的事务，没有时使用连接池
type txDB struct{ *gormDB }

func (d txDB) WithContext(ctx context.Context) *gorm.DB {
	if tx, ok := ctx.Value(txKey{}).(*gorm.DB); ok {
		return tx.WithContext(ctx)
	}
	return d.gormDB.WithContext(ctx)
}

// 消费进度与业务数据在同一个事务中提交，业务恰好生效一次
func ExampleConsumer_CommitMessages_transaction() {
	var db *gorm.DB // 使用方的数据库连接
	ctx := context.Background()

	consumer, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: txDB{db}, GroupID: "stock"})
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()
	consumer.SubscribeTopics("orders")

	// 处理失败的消息约在 timeout 之后重新投递，在此之前该分区的新消息也不会投递，因此不宜过长
	err = consumer.PollLoop(ctx, 5*time.Second, func(messages []dbmq.ConsumerMessage) {
		err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, m := range messages {
				// gorm 会把括号中的 []byte 逐个字节展开，因此转为 string
				if err := tx.Exec("INSERT INTO stock_log (body) VALUES (?)", string(m.Value)).Error; err != nil {
					return err
				}
			}
			return consumer.CommitMessages(context.WithValue(ctx, txKey{}, tx), messages...)
		})
		if err != nil { // 事务已回滚，消息会重新投递
			log.Println(err)
		}
	})
	log.Println(err)
}
