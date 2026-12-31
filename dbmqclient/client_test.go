package dbmqclient

import (
	"context"
	"testing"
	"time"

	"github.com/donutnomad/dbmq/internal/rpc"
	"github.com/donutnomad/dbmq/internal/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// transport 不理会取消、仍返回成功时，接收通知也须停止，否则会一直空转占满 CPU。
func TestReceive_StopsWhenTransportIgnoresCancel(t *testing.T) {
	response, err := proto.Marshal(&rpc.Response{Status: rpc.Response_OK})
	require.NoError(t, err)
	called := make(chan struct{}, 1)
	b := &broker{interval: time.Millisecond, transport: func(context.Context, []byte) ([]byte, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		return response, nil
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.receive(ctx, nil, func() {}, func(types.PartitionInfo) {}) }()
	<-called
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("取消后仍在请求")
	}
}
