package interfaces

import "gorm.io/gorm"

// DeleteUsing 按指定的索引删除符合条件 where 的行。
//
// 删除的行占全表比例较大时，优化器会选择全表扫描，等待并锁住无关的行（如其他消费组的心跳和进度），直到事务结束；
// 会话开启 sql_safe_updates 时则会报错。
// 单表 DELETE 不支持 FORCE INDEX，多表 DELETE 中它不能避免全表扫描，因此使用优化器提示（需要 8.0.20，更早的版本会忽略）
func DeleteUsing(db *gorm.DB, table, index, where string, args ...any) error {
	return db.Exec("DELETE /*+ INDEX("+table+" "+index+") */ FROM "+table+" WHERE "+where, args...).Error
}
