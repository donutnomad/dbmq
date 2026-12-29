package interfaces

import (
	"strconv"
	"strings"

	"gorm.io/gorm"
)

// DeleteUsing 按指定的索引删除符合条件 where 的行。
//
// 删除的行占全表比例较大时，优化器会选择全表扫描，等待并锁住无关的行（如其他消费组的心跳和进度），直到事务结束；
// 会话开启 sql_safe_updates 时则会报错。
// 单表 DELETE 不支持 FORCE INDEX，多表 DELETE 中它不能避免全表扫描，因此使用优化器提示（需要 8.0.20，更早的版本会忽略）
func DeleteUsing(db *gorm.DB, table, index, where string, args ...any) error {
	return db.Exec("DELETE /*+ INDEX("+table+" "+index+") */ FROM "+table+" WHERE "+where, args...).Error
}

// DeleteByIDs 按主键删除表中符合条件 where 的行，表的别名为 d。不用 DELETE ... WHERE id IN (...)：删除的行占全表比例较大时，
// 优化器会改为全表扫描，被其他未提交的写入阻塞，等待期间又会阻塞其他写入，且 FORCE INDEX 无法避免
func DeleteByIDs(db *gorm.DB, table string, ids []int64, where string, args ...any) error {
	var list strings.Builder
	for i, id := range ids {
		if i > 0 {
			list.WriteByte(',')
		}
		list.WriteString(strconv.FormatInt(id, 10))
	}
	return db.Exec("DELETE "+LockWaitHint(db.Statement.Context)+" d FROM JSON_TABLE('["+list.String()+"]', '$[*]' COLUMNS (`id` BIGINT PATH '$')) v STRAIGHT_JOIN "+table+" d FORCE INDEX (PRIMARY) ON d.`id` = v.`id` WHERE "+where, args...).Error
}
