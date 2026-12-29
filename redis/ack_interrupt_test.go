package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// TestAtLeastOnce_InterruptDuringRetry_TaskTraceableAfterShutdown 验证「重试
// 窗口内被中断」时任务不被释放/丢失——任务已从分片 ZSet claim 走，中断路径
// 不得 Ack 掉租约；它必须始终留在可追踪的位置：租约仍在 processing（等到期
// 回扫），或（#456 停机主动回投后）已回到分片 ZSet。任务绝不能「哪都不是」
// （不在分片 ZSet、不在 processing、不在死信 ZSet）⇒ 永久丢失。
//
// 修复前：defer 里的 Ack 在**每条**返回路径上都执行（含重试窗口内的
// ctx.Done / stopChan 中断），与同处注释「仅 handler 仍在重试窗口内不 Ack」矛盾。
func TestAtLeastOnce_InterruptDuringRetry_TaskTraceableAfterShutdown(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	entered := make(chan struct{}, 1)
	b := NewRedisBackend("rel", client, func(ctx context.Context, task *timertask.Task) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		return errors.New("handler always fails")
	},
		timertask.WithAtLeastOnce(30*time.Second),
		timertask.WithRetry(5, time.Hour), // 停在重试窗口里，便于精确中断
	)

	task := &timertask.Task{ID: "interrupt-1", EndTime: time.Now().Unix() - 1, MaxRetry: 5}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	// 等 handler 第一次失败、进入重试等待
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	time.Sleep(200 * time.Millisecond) // 真·时间依赖：等 worker 退出 handler 并落入 RunWithRetry 退避 select 窗口（无进入退避前的观测钩子）

	// 中断：ctx 取消 → processTask 在重试窗口内 return，等 Start 排空 workerWG 即 defer 里的 Ack 路径已跑完
	cancel()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	pkey := b.processingKey()
	leased, err := client.ZCard(context.Background(), pkey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if leased != 0 {
		// 租约仍在 processing：任务可追踪，由到期回扫捡回。
		return
	}
	// #456：停机主动回投本实例在途租约后租约集清空、任务回到分片 ZSet。
	// 不变量不变：任务绝不能「哪都不是」（永久丢失）——租约为空时必须已在分片。
	pending, err := b.PendingCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pending != 1 {
		t.Fatalf("租约被释放且任务未回投分片（processing=0 pending=%d）⇒ 任务永久丢失，at-least-once 失效", pending)
	}
}

// TestAtLeastOnce_InterruptDuringRetry_TaskComesBack 验证中断的任务不只是
// 「租约还在」，而是真的会被回扫捡回重投（租约到期 → reapExpiredLeases）。
//
// 这是 at-least-once 的闭环：中断 ⇒ 租约保留 ⇒ 回扫重投 ⇒ 任务再被执行。
func TestAtLeastOnce_InterruptDuringRetry_TaskComesBack(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	now := time.Unix(1700000000, 0)
	fake := newSyncClock(now)
	entered := make(chan struct{}, 1)
	b := NewRedisBackend("rel", client, func(ctx context.Context, task *timertask.Task) error {
		signalChan(entered)
		return errors.New("handler always fails")
	},
		timertask.WithAtLeastOnce(1*time.Second), // 短租补偿按 2s 计，用假时钟推进到期
		timertask.WithRetry(5, time.Hour),
		timertask.WithClock(fake),
	)

	task := &timertask.Task{ID: "interrupt-2", EndTime: now.Unix() - 1, MaxRetry: 5}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	time.Sleep(200 * time.Millisecond) // 真·时间依赖：等 worker 退出 handler 并落入 RunWithRetry 退避 select 窗口（无进入退避前的观测钩子）
	cancel()                           // 中断：停在重试窗口里
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	// 推进假时钟越过租约到期时间（短租补偿 2s），再由回扫捡回重投
	// ⇒ 任务回到分片 ZSet（可被再次消费）。
	fake.Advance(3 * time.Second)
	b.reapExpiredLeases(context.Background())

	n, err := client.ZCard(context.Background(), b.processingKey()).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("回扫后租约集应已清空，zcard=%d", n)
	}
	requeued, err := client.ZCard(context.Background(), b.taskKey("interrupt-2")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if requeued == 0 {
		t.Fatal("中断的任务没有被回扫重投回分片 ZSet：at-least-once 闭环断裂")
	}
}
