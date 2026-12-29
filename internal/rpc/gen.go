// Package rpc 是 dbmqserver 与 dbmqclient 之间的 gRPC 协议
package rpc

// 修改 dbmq.proto 后重新生成，需要 protoc、protoc-gen-go 与 protoc-gen-go-grpc
//go:generate protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative dbmq.proto
