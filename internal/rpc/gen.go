// Package rpc 是 dbmqclient 与 dbmqserver 之间的协议
package rpc

// 修改 dbmq.proto 后重新生成，需要 protoc 与 protoc-gen-go
//go:generate protoc --go_out=. --go_opt=paths=source_relative dbmq.proto
