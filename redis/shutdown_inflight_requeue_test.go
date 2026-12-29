package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// newShutdownLeaseBackend 构造用于 #456 停机租约回投测试的 backend（miniredis，
// 零真实 Redis 依赖）。投递语义/时钟由调用方经 opts 显式传入。
func newShutdownLeaseBackend(t *testing.T, client goredis.UniversalClient, buzType string, handler timertask.Handler, opts ...timertask.TimerTaskOption) *RedisBackend {
	t.Helper()
	base := make([]timertask.TimerTaskOption, 0, 2+len(opts))
	base = append(base, timertask.WithBuckets(4), timertask.WithWorkers(1))
	return NewRedisBackend(buzType, client, handler, append(base, opts...)...)
}

func newShutdownLeaseClient(t *testing.T) (*miniredis.Miniredis, goredis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

// TestShutdownRequeuesOwnedInFlightLeaseImmediately 钉住 #456：优雅停机必须
// 主动回投本实例持有的 in-flight 租约，而不是复用按 now 上限的过期回扫。
//
// 旧实现 requeueLeasesOnShutdown 直接调 reapExpiredLeases（ZRangeByScore
// Max=now）：停机瞬间 in-flight 租约 deadline = claim + visibilityTimeout
// （默认 60s）必然晚于 now，永远选不中 ⇒ processing 仍为 1、分片为 0，任务
// 要等满 visibilityTimeout 才被任意实例的 reapLoop 捡回（本用例在旧实现上
// processing=1 判红）。
//
// 表驱动覆盖 MaxRetry 三态（#444 纪律）：member 字节必须与 Send 逐字节一致
// （负 MaxRetry 原样保留），且停机回投不推进 retry_count（打断不是真失败）。
func TestShutdownRequeuesOwnedInFlightLeaseImmediately(t *testing.T) {
	for _, tc := range []struct {
		name     string
		maxRetry int
	}{
		{name: "default-maxretry", maxRetry: 0},
		{name: "negative-maxretry-run-once", maxRetry: -1},
		{name: "explicit-maxretry", maxRetry: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client := newShutdownLeaseClient(t)
			entered := make(chan struct{}, 1)
			b := newShutdownLeaseBackend(t, client, "shut456", func(ctx context.Context, task *timertask.Task) error {
				signalChan(entered)
				<-ctx.Done()
				return ctx.Err()
			}, timertask.WithAtLeastOnce(60*time.Second))

			task := &timertask.Task{
				ID:       "inflight-" + tc.name,
				EndTime:  time.Now().Unix() - 1,
				MaxRetry: tc.maxRetry,
			}
			if err := b.Send(context.Background(), task); err != nil {
				t.Fatal(err)
			}
			key := b.taskKey(task.ID)
			sendMembers, err := client.ZRange(context.Background(), key, 0, -1).Result()
			if err != nil || len(sendMembers) != 1 {
				t.Fatalf("Send 后分片条目数 = %d err=%v, want 1", len(sendMembers), err)
			}
			sendMember := sendMembers[0]

			ctx, cancel := context.WithCancel(context.Background())
			startDone := make(chan error, 1)
			go func() { startDone <- b.Start(ctx) }()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				cancel()
				t.Fatal("handler 未进入 in-flight（正对照失败）")
			}

			// 此刻租约 deadline = claim + visibilityTimeout(60s)，远未到期。
			cancel()
			select {
			case <-startDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Start 未在 cancel 后返回")
			}

			proc, err := client.ZCard(context.Background(), b.processingKey()).Result()
			if err != nil {
				t.Fatal(err)
			}
			if proc != 0 {
				t.Fatalf("停机后 processing = %d, want 0（#456：本实例在途租约须主动回投，不能等满 visibilityTimeout）", proc)
			}
			pending, err := b.PendingCount(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if pending != 1 {
				t.Fatalf("停机后分片待处理数 = %d, want 1（在途任务须回投回分片）", pending)
			}
			after, err := client.ZRange(context.Background(), key, 0, -1).Result()
			if err != nil || len(after) != 1 {
				t.Fatalf("回投后分片条目数 = %d err=%v, want 1", len(after), err)
			}
			if after[0] != sendMember {
				t.Fatalf("停机回投 member != Send member（#444：负 MaxRetry 等字节须原样保留）：send=%s requeue=%s", sendMember, after[0])
			}
			if exists, err := client.HExists(context.Background(), b.retryCountKey(), b.retryCountField(task)).Result(); err != nil || exists {
				t.Fatalf("停机回投不应推进 retry_count：exists=%v err=%v", exists, err)
			}
		})
	}
}

// TestShutdownLeaseRequeue_DoesNotTouchForeignLease 钉住安全性边界：停机回投
// 只能动本实例持有的在途租约，绝不能扫全表误摘其他实例的在途租约。
func TestShutdownLeaseRequeue_DoesNotTouchForeignLease(t *testing.T) {
	_, client := newShutdownLeaseClient(t)
	const buzType = "shut456b"
	bForeign := newShutdownLeaseBackend(t, client, buzType, func(context.Context, *timertask.Task) error {
		return nil
	}, timertask.WithAtLeastOnce(60*time.Second))
	for i := 0; i < bForeign.buckets; i++ {
		bForeign.shardManager.myShards = append(bForeign.shardManager.myShards, i)
	}

	task := &timertask.Task{ID: "foreign-1", EndTime: time.Now().Unix() - 1, MaxRetry: 3}
	if err := bForeign.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	memberList, err := client.ZRange(context.Background(), bForeign.taskKey(task.ID), 0, -1).Result()
	if err != nil || len(memberList) != 1 {
		t.Fatalf("Send 后分片条目数 = %d err=%v, want 1", len(memberList), err)
	}
	member := memberList[0]
	bForeign.consumeRemoteOnce(context.Background())
	if proc, procErr := client.ZCard(context.Background(), bForeign.processingKey()).Result(); procErr != nil || proc != 1 {
		t.Fatalf("B claim 后 processing = %d err=%v, want 1", proc, procErr)
	}
	scoreBefore, err := client.ZScore(context.Background(), bForeign.processingKey(), member).Result()
	if err != nil {
		t.Fatal(err)
	}

	// 实例 A（本地无任何持有记录）停机：不得动 B 的在途租约。
	bA := newShutdownLeaseBackend(t, client, buzType, func(context.Context, *timertask.Task) error {
		return nil
	}, timertask.WithAtLeastOnce(60*time.Second))
	bA.requeueLeasesOnShutdown()

	if proc, err := client.ZCard(context.Background(), bA.processingKey()).Result(); err != nil || proc != 1 {
		t.Fatalf("A 停机后 B 的租约被误摘：processing = %d err=%v, want 1", proc, err)
	}
	if scoreAfter, err := client.ZScore(context.Background(), bA.processingKey(), member).Result(); err != nil || scoreAfter != scoreBefore {
		t.Fatalf("A 停机后 B 的租约 score 被改写：got %v err=%v, want %v", scoreAfter, err, scoreBefore)
	}
	if pending, err := bA.PendingCount(context.Background()); err != nil || pending != 0 {
		t.Fatalf("A 停机后外实例租约被回投：pending = %d err=%v, want 0", pending, err)
	}
}

// TestShutdownLeaseRequeue_DoesNotStealReclaimedLease 钉住归属复核：本地持有
// 记录可能滞后（租约曾被回扫摘除、又被另一实例重新 claim 并写入更大
// deadline）；停机脚本 ZSCORE 复核 score ≤ 本实例最后写入 deadline，不满足则
// 不回投、不误摘他人活跃租约。
func TestShutdownLeaseRequeue_DoesNotStealReclaimedLease(t *testing.T) {
	_, client := newShutdownLeaseClient(t)
	b := newShutdownLeaseBackend(t, client, "shut456c", func(context.Context, *timertask.Task) error {
		return nil
	}, timertask.WithAtLeastOnce(60*time.Second))
	for i := 0; i < b.buckets; i++ {
		b.shardManager.myShards = append(b.shardManager.myShards, i)
	}

	task := &timertask.Task{ID: "reclaim-1", EndTime: time.Now().Unix() - 1, MaxRetry: 3}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	memberList, err := client.ZRange(context.Background(), b.taskKey(task.ID), 0, -1).Result()
	if err != nil || len(memberList) != 1 {
		t.Fatalf("Send 后分片条目数 = %d err=%v, want 1", len(memberList), err)
	}
	member := memberList[0]
	b.consumeRemoteOnce(context.Background()) // 本实例 claim → 进入本地持有记录

	// 模拟另一实例重新 claim：processing score 换成更大的新 deadline。
	reclaimed := b.leaseDeadline(b.now().Unix()) + 10
	if err := client.ZAdd(context.Background(), b.processingKey(), goredis.Z{
		Score:  float64(reclaimed),
		Member: member,
	}).Err(); err != nil {
		t.Fatal(err)
	}

	b.requeueLeasesOnShutdown()

	if proc, err := client.ZCard(context.Background(), b.processingKey()).Result(); err != nil || proc != 1 {
		t.Fatalf("重新 claim 的活跃租约被误摘：processing = %d err=%v, want 1", proc, err)
	}
	if score, err := client.ZScore(context.Background(), b.processingKey(), member).Result(); err != nil || int64(score) != reclaimed {
		t.Fatalf("重新 claim 的租约 score 被改写：got %v err=%v, want %d", score, err, reclaimed)
	}
	if pending, err := b.PendingCount(context.Background()); err != nil || pending != 0 {
		t.Fatalf("重新 claim 的任务被重复回投：pending = %d err=%v, want 0", pending, err)
	}
}

// TestShutdownLeaseRequeue_ExpiredOwnedLeaseUsesReapSemantics 钉住行为边界：
// 本实例已到期租约不走「主动回投」，维持既有到期回扫语义（推进 retry_count
// 并按 maxRetry 判定死信，承接 #444/#189 计数口径）；只对未到期 in-flight
// 租约做加速回投。
func TestShutdownLeaseRequeue_ExpiredOwnedLeaseUsesReapSemantics(t *testing.T) {
	_, client := newShutdownLeaseClient(t)
	base := time.Unix(1700000000, 0)
	fake := newSyncClock(base)
	b := newShutdownLeaseBackend(t, client, "shut456d", func(context.Context, *timertask.Task) error {
		return nil
	},
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fake))
	for i := 0; i < b.buckets; i++ {
		b.shardManager.myShards = append(b.shardManager.myShards, i)
	}

	task := &timertask.Task{ID: "expired-1", EndTime: base.Unix() - 1, MaxRetry: 3}
	if err := b.Send(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	memberList, err := client.ZRange(context.Background(), b.taskKey(task.ID), 0, -1).Result()
	if err != nil || len(memberList) != 1 {
		t.Fatalf("Send 后分片条目数 = %d err=%v, want 1", len(memberList), err)
	}
	sendMember := memberList[0]

	b.consumeRemoteOnce(context.Background()) // claim（deadline = base+2，2s 短租补偿）
	fake.Advance(3 * time.Second)             // 越过租约到期

	b.requeueLeasesOnShutdown()

	if proc, procErr := client.ZCard(context.Background(), b.processingKey()).Result(); procErr != nil || proc != 0 {
		t.Fatalf("到期租约回扫后 processing = %d err=%v, want 0", proc, procErr)
	}
	pending, err := b.PendingCount(context.Background())
	if err != nil || pending != 1 {
		t.Fatalf("到期租约回扫后 pending = %d err=%v, want 1", pending, err)
	}
	got, err := client.HGet(context.Background(), b.retryCountKey(), b.retryCountField(task)).Int64()
	if err != nil || got != 1 {
		t.Fatalf("到期租约回扫应推进 retry_count=1：got %d err=%v", got, err)
	}
	after, err := client.ZRange(context.Background(), b.taskKey(task.ID), 0, -1).Result()
	if err != nil || len(after) != 1 || after[0] != sendMember {
		t.Fatalf("到期回扫后分片 member 异常：len=%d err=%v", len(after), err)
	}
}
