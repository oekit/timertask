package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

type traceKeyRT struct{}

// TestTaskTraceID_RedisRoundtrip 跨进程持久化契约（timertask#341）：Send 时
// 提取器落的 TraceID 存独立 trace hash（#433 起不参与 member 去重身份），
// claim 解码后按 member 恢复且经桥回注 handler ctx——「触发链路 →（redis
// 中转）→ 执行日志」同源贯穿。
func TestTaskTraceID_RedisRoundtrip(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	const want = "fedcba9876543210fedcba9876543210"
	handlerDone := make(chan struct{})
	var gotCtx string

	b := NewRedisBackend("trace_rt", c, func(ctx context.Context, task *timertask.Task) error {
		if v, ok := ctx.Value(traceKeyRT{}).(string); ok {
			gotCtx = v
		}
		close(handlerDone)
		return nil
	},
		timertask.WithTraceExtractor(func(ctx context.Context) string {
			if v, ok := ctx.Value(traceKeyRT{}).(string); ok {
				return v
			}
			return ""
		}),
		timertask.WithTraceBridge(func(ctx context.Context, traceID string) context.Context {
			return context.WithValue(ctx, traceKeyRT{}, traceID)
		}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Start(ctx) }()

	sendCtx := context.WithValue(context.Background(), traceKeyRT{}, want)
	if err := b.Send(sendCtx, &timertask.Task{ID: "trace-rt", EndTime: time.Now().Unix(), Action: "t"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout: handler 未执行")
	}
	if gotCtx != want {
		t.Errorf("handler ctx trace = %q，want %q（redis 往返断链）", gotCtx, want)
	}
}
