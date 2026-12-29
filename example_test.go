package dbmq_test

import (
	"context"
	"log"
	"time"

	"github.com/donutnomad/dbmq"
	"gorm.io/gorm"
)

// 先提交业务事务，再提交消费进度。同一条消息可能投递多次，因此业务须是幂等的，例如以业务主键去重
func ExampleConsumer_CommitMessages() {
	var db *gorm.DB // 使用方的数据库连接
	ctx := context.Background()

	consumer, err := dbmq.NewConsumer(dbmq.ConsumerConfig{DB: db, GroupID: "stock"})
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()
	consumer.SubscribeTopics("orders")

	// 处理失败的消息约在 timeout 之后重新投递，在此之前该分区的新消息也不会投递，因此不宜过长
	err = consumer.PollLoop(ctx, 5*time.Second, func(messages []dbmq.ConsumerMessage) {
		err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, m := range messages {
				// order_id 是唯一键，已处理过的不会再次生效
				if err := tx.Exec("INSERT IGNORE INTO stock_log (order_id, body) VALUES (?, ?)", m.Key, string(m.Value)).Error; err != nil {
					return err
				}
			}
			return nil
		})
		if err == nil {
			err = consumer.CommitMessages(ctx, messages...)
		}
		if err != nil { // 消息会重新投递
			log.Println(err)
		}
	})
	log.Println(err)
}

// 消息与业务数据在同一个事务中写入，要么都生效，要么都不生效
func ExampleSend() {
	var db *gorm.DB // 使用方的数据库连接
	ctx := context.Background()

	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO orders (id) VALUES (?)", 1).Error; err != nil {
			return err
		}
		return dbmq.Send(ctx, tx, dbmq.ProducerMessage{Topic: "orders", Key: "1", Value: []byte(`{"id":1}`)})
	})
	log.Println(err)
}
