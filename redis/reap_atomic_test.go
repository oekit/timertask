package redis

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// seedExpiredLease 直接在 processing 租约集种一条已过期租约（等价持有者崩溃
// 后租约到期），返回 canonical member。调用方负责确保 backend buzType 一致。
func seedExpiredLease(t *testing.T, b *RedisBackend, task *timertask.Task) string {
	t.Helper()
	member, err := b.canonicalMember(task)
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	if err := b.client.ZAdd(context.Background(), b.processingKey(), goredis.Z{
		Score:  float64(time.Now().Unix() - 100),
		Member: member,
	}).Err(); err != nil {
		t.Fatalf("seed lease: %v", err)
	}
	return member
}

// TestReapExpiredLeases_ConcurrentRequeueAtomic 钉住并发回扫的原子性：
// 多个实例/停机双入口同时回扫同一条过期租约时，retry_count 只能 +1、
// 只回投一次（分片 1 条、租约摘空，不同时留在 shard 与 processing）。
func TestReapExpiredLeases_ConcurrentRequeueAtomic(t *testing.T) {
	b := newReliableBackend(t, 30*time.Second, func(context.Context, *timertask.Task) error { return nil })
	ctx := context.Background()
	task := &timertask.Task{ID: "reap-conc-requeue", EndTime: time.Now().Unix() - 10, MaxRetry: 5}
	member := seedExpiredLease(t, b, task)

	const n = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			b.reapExpiredLeases(ctx)
		}()
	}
	close(start)
	wg.Wait()

	got, err := b.client.HGet(ctx, b.retryCountKey(), b.retryCountField(task)).Int64()
	if err != nil {
		t.Fatalf("read retry_count: %v", err)
	}
	if got != 1 {
		t.Fatalf("retry_count = %d, want 1（并发回扫不得重复 HIncrBy）", got)
	}
	proc, err := b.client.ZCard(ctx, b.processingKey()).Result()
	if err != nil {
		t.Fatal(err)
	}
	if proc != 0 {
		t.Fatalf("processing zcard = %d, want 0（回投后必须摘租约，不得同时留在 shard 与 processing）", proc)
	}
	shardMembers, err := b.client.ZRange(ctx, b.taskKey(task.ID), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(shardMembers) != 1 || shardMembers[0] != member {
		t.Fatalf("shard members = %v, want single canonical %q", shardMembers, member)
	}
}

// TestReapExpiredLeases_ConcurrentDeadLetterAtomic 钉住并发回扫耗尽路径：
// 死信只能写一条、onFailure 恰好一次、retry_count 字段清理干净。
func TestReapExpiredLeases_ConcurrentDeadLetterAtomic(t *testing.T) {
	var failures atomic.Int32
	b := newReliableBackend(t, 30*time.Second, func(context.Context, *timertask.Task) error { return nil },
		timertask.WithRetry(0, 0),
		timertask.WithOnFailure(func(*timertask.Task, error) { failures.Add(1) }))
	ctx := context.Background()
	task := &timertask.Task{ID: "reap-conc-dead", EndTime: time.Now().Unix() - 10, MaxRetry: 0}
	seedExpiredLease(t, b, task)

	const n = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			b.reapExpiredLeases(ctx)
		}()
	}
	close(start)
	wg.Wait()

	deadKey := "{timertask.rel}.dead"
	deadMembers, err := b.client.ZRange(ctx, deadKey, 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(deadMembers) != 1 {
		t.Fatalf("dead letter entries = %d, want 1（死信不得重复）", len(deadMembers))
	}
	deadTask := b.parseTask(deadMembers[0])
	if deadTask == nil || deadTask.ID != task.ID || deadTask.RetryCount != 1 {
		t.Fatalf("dead letter task = %+v, want ID=%s RetryCount=1", deadTask, task.ID)
	}
	if got := failures.Load(); got != 1 {
		t.Fatalf("onFailure fired %d times, want 1", got)
	}
	proc, err := b.client.ZCard(ctx, b.processingKey()).Result()
	if err != nil || proc != 0 {
		t.Fatalf("processing zcard = %d err=%v, want 0", proc, err)
	}
	exists, err := b.client.HExists(ctx, b.retryCountKey(), b.retryCountField(task)).Result()
	if err != nil || exists {
		t.Fatalf("retry_count field exists=%v err=%v, want cleaned", exists, err)
	}
}

// TestReapLoop_ExitDoesNotRescanShutdown 钉住停机回扫只有 Start 一个入口：
// reapLoop 退出分支不再自行调用 requeueLeasesOnShutdown，租约留给 Start
// join 后的单次回扫处理（旧实现 Start 与 reapLoop 双入口并发回扫）。
func TestReapLoop_ExitDoesNotRescanShutdown(t *testing.T) {
	b := newReliableBackend(t, 30*time.Second, func(context.Context, *timertask.Task) error { return nil })
	ctx := context.Background()
	task := &timertask.Task{ID: "reap-loop-exit", EndTime: time.Now().Unix() - 10, MaxRetry: 3}
	seedExpiredLease(t, b, task)

	loopCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.reapLoop(loopCtx)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reapLoop did not exit after ctx cancel")
	}

	// reapLoop 退出不得发起停机回扫：租约仍在 processing、计数未推进。
	if _, err := b.client.ZScore(ctx, b.processingKey(), mustRequeuedMember(t, b, task)).Result(); err != nil {
		t.Fatalf("reapLoop exit unexpectedly rescan/removed lease: %v", err)
	}
	if exists, _ := b.client.HExists(ctx, b.retryCountKey(), b.retryCountField(task)).Result(); exists {
		t.Fatal("reapLoop exit unexpectedly advanced retry_count")
	}

	// Start 的停机入口（requeueLeasesOnShutdown）执行单次回扫后收敛。
	b.requeueLeasesOnShutdown()
	proc, err := b.client.ZCard(ctx, b.processingKey()).Result()
	if err != nil || proc != 0 {
		t.Fatalf("processing after shutdown rescan = %d err=%v, want 0", proc, err)
	}
	got, err := b.client.HGet(ctx, b.retryCountKey(), b.retryCountField(task)).Int64()
	if err != nil || got != 1 {
		t.Fatalf("retry_count after shutdown rescan = %d err=%v, want 1", got, err)
	}
}

// TestReapExpiredLeases_DeadLetterCleansTrace 回归 timertask#468：启用 trace
// 透传（WithTraceExtractor）后，租约到期重试耗尽进死信是终态——reaper 的
// 耗尽分支必须与 worker 侧死信（deadLetterTaskAck→deadLetterAck→hdelTrace）
// 同口径清掉 {timertask.<buz>}.trace 字段；否则任务不再被 claim、Remove 只扫
// 分片，该字段永久残留（无 TTL 的 hash 无界增长）。
func TestReapExpiredLeases_DeadLetterCleansTrace(t *testing.T) {
	const traceID = "trace-reap-dead-0001"
	b := newReliableBackend(t, 30*time.Second, func(context.Context, *timertask.Task) error { return nil },
		timertask.WithRetry(0, 0),
		timertask.WithTraceExtractor(func(context.Context) string { return traceID }),
	)
	ctx := context.Background()
	task := &timertask.Task{ID: "reap-dead-trace", EndTime: time.Now().Unix() - 10, MaxRetry: 0}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}
	member := seedExpiredLease(t, b, task)
	if ok, err := b.client.HExists(ctx, b.traceKey(), member).Result(); err != nil || !ok {
		t.Fatalf("Send 后 trace hash 字段应存在：exists=%v err=%v", ok, err)
	}

	b.reapExpiredLeases(ctx)

	deadMembers, err := b.client.ZRange(ctx, fmt.Sprintf(deadLetterKey, b.buzType), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(deadMembers) != 1 {
		t.Fatalf("死信条目数 = %d, want 1（耗尽路径应执行）", len(deadMembers))
	}
	if ok, err := b.client.HExists(ctx, b.traceKey(), member).Result(); err != nil || ok {
		t.Fatalf("reap 耗尽进死信后 trace hash 字段残留：exists=%v err=%v（终态须清，与 deadLetterAck 同口径）", ok, err)
	}
}

// TestReapPoisonLease_CleansTrace 回归 timertask#468 同类面：毒丸租约到期
// 回扫（reapPoisonLease）同样进死信终态——若该 member 在 trace hash 里有
// 残留字段（如 schema 演进后旧 member 解析失败），成功后须一并清掉。
func TestReapPoisonLease_CleansTrace(t *testing.T) {
	b := newReliableBackend(t, 30*time.Second, func(context.Context, *timertask.Task) error { return nil },
		timertask.WithTraceExtractor(func(context.Context) string { return "trace-poison" }),
	)
	ctx := context.Background()
	poison := `{"task_id":"poison-trace","truncated`
	if err := b.client.HSet(ctx, b.traceKey(), poison, "trace-poison").Err(); err != nil {
		t.Fatal(err)
	}
	if err := b.client.ZAdd(ctx, b.processingKey(), goredis.Z{
		Score:  float64(time.Now().Unix() - 100),
		Member: poison,
	}).Err(); err != nil {
		t.Fatal(err)
	}

	b.reapExpiredLeases(ctx)

	deadMembers, err := b.client.ZRange(ctx, fmt.Sprintf(deadLetterKey, b.buzType), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(deadMembers) != 1 || deadMembers[0] != poison {
		t.Fatalf("死信 ZSet = %v, want [%q]（毒丸应原样进死信）", deadMembers, poison)
	}
	if ok, err := b.client.HExists(ctx, b.traceKey(), poison).Result(); err != nil || ok {
		t.Fatalf("毒丸租约进死信后 trace hash 字段残留：exists=%v err=%v", ok, err)
	}
}

// mustRequeuedMember 返回 seed 时的 canonical member（与 seedExpiredLease 一致）。
func mustRequeuedMember(t *testing.T, b *RedisBackend, task *timertask.Task) string {
	t.Helper()
	m, err := b.canonicalMember(task)
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	return m
}
