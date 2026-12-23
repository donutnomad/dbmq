package messagerepo

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNextFetchBytes(t *testing.T) {
	const limit = 1 << 20
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := time.Now()
	assert.EqualValues(t, 2*limit, nextFetchBytes(ctx, limit, now), "很快完成：加倍")
	assert.EqualValues(t, limit+limit/16, nextFetchBytes(ctx, limit, now.Add(-5*time.Second)), "已用去三分之一的时间：缓慢提高")
	assert.EqualValues(t, maxFetchBytes, nextFetchBytes(ctx, maxFetchBytes, now))
	assert.EqualValues(t, 2*limit, nextFetchBytes(context.Background(), limit, now), "没有期限")
}
