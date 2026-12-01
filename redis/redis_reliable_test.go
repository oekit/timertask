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

func newReliableBackend(t *testing.T, vis time.Duration, handler timertask.Handler, extraOpts ...timertask.TimerTaskOption) *RedisBackend {
	t.Helper()
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Logf("close redis client: %v", err)
		}
	})
	opts := append([]timertask.TimerTaskOption{timertask.WithAtLeastOnce(vis)}, extraOpts...)
	return NewRedisBackend("rel", client, handler, opts...)
}

// TestAtLeastOnce_AckOnSuccess 验证成功后租约被释放（processing 清空）。
func TestAtLeastOnce_AckOnSuccess(t *testing.T) {
	done := make(chan struct{}, 1)
	b := newReliableBackend(t, 30*time.Second, func(ctx context.Context, task *timertask.Task) error {
		signalChan(done)
		return nil
	})
	task := &timertask.Task{ID: "ack-1", EndTime: time.Now().Unix() - 1, MaxRetry: 0}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}
	// 取消 ctx 并等 Start 排空 workerWG：handler 已返回 nil（RetrySuccess），
	// processTask 的 defer Ack 必然在 Start 返回前同步落盘。
	cancel()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	n, err := b.client.ZCard(context.Background(), b.processingKey()).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("processing lease not acked, zcard=%d", n)
	}
}

// TestAtLeastOnce_LeaseExpireRequeue 验证租约超时后任务被重投（kill -9 等价路径）。
func TestAtLeastOnce_LeaseExpireRequeue(t *testing.T) {
	var calls atomic.Int32
	b := newReliableBackend(t, 1*time.Second, func(ctx context.Context, task *timertask.Task) error {
		calls.Add(1)
		return nil
	})
	task := &timertask.Task{ID: "lease-1", EndTime: time.Now().Unix() - 1, MaxRetry: 5}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	// 直接 claim 进租约集（模拟 worker 拿到后进程崩溃，未 Ack）。
	// member 从 ZSet 读真实条目——与生产一致（member 由 Send 规范化写入，
	// 测试不可自造逐字节副本，CreateTime 钉死即对不上）
	member, err := b.client.ZRange(context.Background(), b.taskKey(task.ID), 0, 0).Result()
	if err != nil || len(member) != 1 {
		t.Fatalf("read member: %v (%d)", err, len(member))
	}
	ok, err := b.claimTaskWithLease(context.Background(), b.taskKey(task.ID), member[0], time.Now().Unix())
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	// 手动把租约拨成已过期，触发回扫重投
	past := time.Now().Unix() - 10
	if err = b.client.ZAdd(context.Background(), b.processingKey(), goredis.Z{
		Score:  float64(past),
		Member: member[0],
	}).Err(); err != nil {
		t.Fatal(err)
	}

	b.reapExpiredLeases(context.Background())

	// 应重投回分片 ZSet，且 processing 已清
	pending, err := b.PendingCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pending != 1 {
		t.Fatalf("pending=%d, want 1 (requeued)", pending)
	}
	n, _ := b.client.ZCard(context.Background(), b.processingKey()).Result()
	if n != 0 {
		t.Fatalf("processing zcard=%d, want 0", n)
	}
}

// TestAtMostOnce_DefaultUnchanged 默认路径仍为 claim 即删。
func TestAtMostOnce_DefaultUnchanged(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	b := NewRedisBackend("amo", client, func(ctx context.Context, task *timertask.Task) error {
		return nil
	}, timertask.WithBuckets(4))
	// 不启 Start，手动把全部分片划给本实例
	for i := 0; i < 4; i++ {
		b.shardManager.myShards = append(b.shardManager.myShards, i)
	}
	task := &timertask.Task{ID: "amo-1", EndTime: time.Now().Unix() - 1, MaxRetry: 0}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	// consumeRemoteOnce 应 deleteScript 删除，不进 processing
	b.consumeRemoteOnce(context.Background())
	n, _ := client.ZCard(context.Background(), b.processingKey()).Result()
	if n != 0 {
		t.Fatalf("at-most-once 不应写入 processing, zcard=%d", n)
	}
	pending, _ := b.PendingCount(context.Background())
	if pending != 0 {
		t.Fatalf("pending=%d, want 0 after claim", pending)
	}
	if b.LocalPendingCount() != 1 {
		t.Fatalf("local=%d, want 1", b.LocalPendingCount())
	}
}

// waitForLeaseRenew 事件驱动等待 processing 集中唯一 member 的 score 超过 min
// （由 redisCmdHook 在每次续租 ZADD 完成后触发 renewed，无 sleep 轮询）。
func waitForLeaseRenew(t *testing.T, b *RedisBackend, renewed <-chan struct{}, min float64) float64 {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case <-renewed:
			members, err := b.client.ZRangeWithScores(context.Background(), b.processingKey(), 0, -1).Result()
			if err == nil && len(members) == 1 && members[0].Score > min {
				return members[0].Score
			}
		case <-timeout:
			t.Fatalf("processing 租约 score 未在 5s 内超过 %v", min)
			return 0
		}
	}
}

// TestAtLeastOnce_LeaseRenewedDuringSlowHandler 钉住 #93/#95：handler 执行
// 期间必须有租约续期——跑得比 visibilityTimeout 慢的 handler 不被回扫误判
// 死亡而重投。此前 claim 后租约永不续期，慢 handler 到点必被重投、至少执行
// 两次（必现重复，非偶发），首次成功后的 Ack 拦不住已重投的副本。
func TestAtLeastOnce_LeaseRenewedDuringSlowHandler(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fake := newSyncClock(now)
	vis := 600 * time.Millisecond // 租约实际按 2s 计（短租补偿规则），续租周期 200ms
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	handlerDone := make(chan struct{}, 1)
	var calls atomic.Int32
	b := newReliableBackend(t, vis, func(ctx context.Context, task *timertask.Task) error {
		calls.Add(1)
		signalChan(entered)
		<-release // 模拟慢 handler：阻塞到测试放行
		signalChan(handlerDone)
		return nil
	}, timertask.WithClock(fake))

	renewed := make(chan struct{}, 1)
	pkey := b.processingKey()
	b.client.AddHook(&redisCmdHook{
		after: func(cmd goredis.Cmder, err error) {
			if err != nil || cmd.Name() != "zadd" {
				return
			}
			args := cmd.Args()
			if len(args) >= 2 && args[1] == pkey {
				signalChan(renewed)
			}
		},
	})

	task := &timertask.Task{ID: "slow-1", EndTime: now.Unix() - 1, MaxRetry: 5}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startDone := make(chan error, 1)
	go func() { startDone <- b.Start(ctx) }()

	// 等任务被 claim 进 processing 并进入 handler（claim 同步先于入队，此刻 processing 已有条目）
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not called")
	}

	members, err := b.client.ZRangeWithScores(context.Background(), pkey, 0, -1).Result()
	if err != nil || len(members) != 1 {
		t.Fatalf("expected 1 leased member in processing, got %d (err=%v)", len(members), err)
	}
	initial := members[0].Score

	// 推进假时钟 1s，等续租把 deadline 推高（证明 renewal 在跑）
	fake.Advance(1 * time.Second)
	waitForLeaseRenew(t, b, renewed, initial)

	// 推进假时钟到达初始 deadline（initial == now+2）：此刻若无续期，租约已过期
	// （reapExpiredLeases 的 ZRangeByScore Max=now 包含等于），而续期后 score >= initial+1。
	fake.Advance(1 * time.Second)

	// handler 仍在执行（未 Ack）：回扫不得把它重投（旧实现此处必重投）
	b.reapExpiredLeases(context.Background())
	pending, err := b.PendingCount(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("慢 handler 执行中租约被回扫重投（#93/#95），pending = %d", pending)
	}

	close(release) // 放行 handler → 成功 → Ack
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not complete after release")
	}
	cancel()
	select {
	case <-startDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	n, err := b.client.ZCard(context.Background(), pkey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("handler 成功后租约未被 Ack（processing 仍有条目，zcard=%d）", n)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler 执行 %d 次，want 1（无重复投递）", got)
	}
}
