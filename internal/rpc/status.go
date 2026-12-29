package rpc

import (
	"context"
	"errors"
	"time"

	"github.com/donutnomad/dbmq/internal/domain/consumerprogress"
	"github.com/donutnomad/dbmq/internal/domain/message"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	TokenHeader       = "dbmq-token"
	KeepaliveInterval = 10 * time.Second // 客户端探测连接的间隔，gRPC 允许的最小值
)

// ToStatus 把 server 端的错误转换为 gRPC 状态，消费者据此还原 ErrServerChanged 与 ErrLost
func ToStatus(err error) error {
	if _, ok := status.FromError(err); ok { // 包括 nil
		return err
	}
	code := codes.Internal
	switch {
	case errors.Is(err, message.ErrServerChanged), errors.Is(err, consumerprogress.ErrLost):
		code = codes.Aborted
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	}
	return status.Error(code, err.Error())
}
