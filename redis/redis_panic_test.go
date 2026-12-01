package redis

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// TestRedisBackend_HandlerPanic_TreatedAsFailure 回归：processTask 裸调 handler
// 时，一次 panic 会穿透 workerLoop 打死该 worker goroutine（async.GoSafe 的
// recover 在 goroutine 出口、不重启），N 个 panic 任务耗尽 worker 池后消费瘫痪，
// 且任务已从 ZSet claim、不会进死信 ZSet——永久丢失。钉住：panic 就地收编为
// 任务失败，走重试且 worker 存活。
func TestRedisBackend_HandlerPanic_TreatedAsFailure(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	retried := make(chan struct{}, 1)
	var attempts atomic.Int32
	handler := func(ctx context.Context, task *timertask.Task) error {
		if attempts.Add(1) == 1 {
			panic("handler boom")
		}
		signalChan(retried)
		return nil // 重试成功
	}
	cfg := timertask.ResolveOptions([]timertask.TimerTaskOption{
		timertask.WithBuckets(4),
		timertask.WithWorkers(1),
		timertask.WithRetry(1, 10*time.Millisecond),
	}...)
	b := &RedisBackend{
		client:       c,
		buzType:      "test",
		handler:      handler,
		buckets:      cfg.Buckets,
		workers:      cfg.Workers,
		retryCount:   cfg.RetryCount,
		retryDelay:   cfg.RetryDelay,
		localQueue:   make(chan *claim, 1000),
		stopChan:     make(chan struct{}),
		shardManager: NewShardManager("test", c, cfg.Buckets),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Send(ctx, &timertask.Task{
		ID:       "panic-1",
		EndTime:  time.Now().Unix(),
		Action:   "test",
		MaxRetry: 1,
	}); err != nil {
		t.Fatal(err)
	}

	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	// 第一次 panic 后应重试并成功
	select {
	case <-retried:
	case <-time.After(5 * time.Second):
		t.Fatalf("expected retry after handler panic, got %d attempts", attempts.Load())
	}
	if got := attempts.Load(); got < 2 {
		t.Fatalf("expected retry after handler panic, got %d attempts", got)
	}
	cancel()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}
}

// TestRedisBackend_HandlerPanicAlways_DeadLetter 钉住：恒 panic 的任务重试耗尽后
// 必须写入持久死信 ZSet（修复前 panic 直接打死 worker，任务已 claim 却静默丢失）。
func TestRedisBackend_HandlerPanicAlways_DeadLetter(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Logf("close redis client: %v", err)
		}
	})

	failed := make(chan struct{}, 1)
	handler := func(ctx context.Context, task *timertask.Task) error {
		panic("handler always boom")
	}
	cfg := timertask.ResolveOptions([]timertask.TimerTaskOption{
		timertask.WithBuckets(4),
		timertask.WithWorkers(1),
		timertask.WithRetry(0, 10*time.Millisecond),
	}...)
	b := &RedisBackend{
		client:  c,
		buzType: "test",
		handler: handler,
		onFailure: func(task *timertask.Task, err error) {
			signalChan(failed)
		},
		buckets:      cfg.Buckets,
		workers:      cfg.Workers,
		retryCount:   cfg.RetryCount,
		retryDelay:   cfg.RetryDelay,
		localQueue:   make(chan *claim, 1000),
		stopChan:     make(chan struct{}),
		shardManager: NewShardManager("test", c, cfg.Buckets),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Send(ctx, &timertask.Task{
		ID:       "panic-dead-1",
		EndTime:  time.Now().Unix(),
		Action:   "test",
		MaxRetry: 0,
	}); err != nil {
		t.Fatal(err)
	}

	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	// onFailure 在 sendToDeadLetter 完成后同步触发，收到信号即死信已落盘
	select {
	case <-failed:
	case <-time.After(5 * time.Second):
		t.Fatal("expected onFailure after panic exhaustion")
	}
	deadKey := "{timertask.test}.dead"
	n, err := c.ZCard(context.Background(), deadKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected task in dead letter ZSet %s after panic exhaustion, got zcard=%d", deadKey, n)
	}
	cancel()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}
}

// TestRedisBackend_NegativeMaxRetry_Normalized 回归：负 MaxRetry 的任务此前
// "未执行即进死信"（循环体不执行、err 保持 nil），handler 从未运行却产生持久
// 死信。钉住：负值归一为 0，至少执行一次。
func TestRedisBackend_NegativeMaxRetry_Normalized(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	var executed atomic.Int32
	handler := func(ctx context.Context, task *timertask.Task) error {
		executed.Add(1)
		return nil
	}
	cfg := timertask.ResolveOptions([]timertask.TimerTaskOption{timertask.WithBuckets(4), timertask.WithWorkers(1)}...)
	b := &RedisBackend{
		client:       c,
		buzType:      "test",
		handler:      handler,
		buckets:      cfg.Buckets,
		workers:      cfg.Workers,
		retryCount:   cfg.RetryCount,
		retryDelay:   cfg.RetryDelay,
		localQueue:   make(chan *claim, 1000),
		stopChan:     make(chan struct{}),
		shardManager: NewShardManager("test", c, cfg.Buckets),
	}

	b.processTask(context.Background(), &claim{task: &timertask.Task{ID: "neg-1", MaxRetry: -1}})
	if executed.Load() != 1 {
		t.Fatalf("expected handler executed exactly once for negative MaxRetry, got %d", executed.Load())
	}
}
