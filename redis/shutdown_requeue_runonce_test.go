package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/timertask"
)

// #444 回归：at-most-once 停机中断回投必须原样保留 Send 写入的 member 字节——
// 显式 MaxRetry=-1（只执行一次）不得被 NormalizeRetry 归一后的引擎副本烤成
// 后端默认重试次数。
//
// 三阶段（对齐 issue 探针）：
//  1. 停机打断回投：分片 ZSet 仍恰 1 条且字节 == Send member；同任务同拍重发
//     仍只有 1 条（幂等重发合并）；
//  2. 重启后 handler 恒失败：恰调用 1 次（只执行一次预算不被放大），并进死信；
//  3. 死信记录存在且可解析（证明第 2 阶段走的是耗尽终态而非中断）。
func TestRequeueClaim_NegativeMaxRetrySurvivesShutdown(t *testing.T) {
	b, _ := newTestRedisBackend(t)
	ctx, cancel := context.WithCancel(context.Background())
	task := &timertask.Task{
		ID:       "run-once-A",
		EndTime:  time.Now().Unix() - 10,
		Action:   "act",
		Param:    `{"x":1}`,
		MaxRetry: -1,
	}
	if err := b.Send(ctx, task); err != nil {
		t.Fatal(err)
	}
	key := b.taskKey(task.ID)
	members, err := b.client.ZRange(ctx, key, 0, -1).Result()
	if err != nil || len(members) != 1 {
		t.Fatalf("Send 后分片条目数 = %d err=%v, want 1", len(members), err)
	}
	sendMember := members[0]

	// Phase 1：handler 首次调用即取消引擎 ctx 并返回错误（模拟停机打断）。
	b.handler = func(context.Context, *timertask.Task) error {
		cancel()
		return errors.New("interrupted by shutdown")
	}
	if startErr := b.Start(ctx); startErr == nil {
		t.Fatal("Start 应随 ctx 取消返回 ctx.Err()")
	}

	after, err := b.client.ZRange(context.Background(), key, 0, -1).Result()
	if err != nil || len(after) != 1 {
		t.Fatalf("停机回投后分片条目数 = %d err=%v, want 1", len(after), err)
	}
	if after[0] != sendMember {
		t.Fatalf("停机回投 member != Send member（#444）:\n  send    = %s\n  requeue = %s", sendMember, after[0])
	}
	requeued := b.parseTask(after[0])
	if requeued == nil || requeued.MaxRetry != -1 {
		t.Fatalf("回投 member 的 max_retry = %+v, want -1（只执行一次）", requeued)
	}

	// 同拍幂等重发：同一任务、同一触发时间经 Send 重发仍须合并为同一条 member。
	resendBackend := NewRedisBackend("test", b.client, func(context.Context, *timertask.Task) error { return nil })
	if resendErr := resendBackend.Send(context.Background(), task); resendErr != nil {
		t.Fatal(resendErr)
	}
	resend, err := b.client.ZRange(context.Background(), key, 0, -1).Result()
	if err != nil || len(resend) != 1 {
		t.Fatalf("同拍重发后分片条目数 = %d err=%v, want 1（双 member 即双跑）", len(resend), err)
	}
	if resend[0] != sendMember {
		t.Fatalf("同拍重发后 member 被改写:\n  send = %s\n  got  = %s", sendMember, resend[0])
	}

	// 卸载旧实例的心跳条目：同一 buzType 下旧条目会残留至 heartbeatTimeout（5s），
	// 期间重启实例只按一致性哈希分到部分分片，本用例的任务分片可能不在其中。
	if zerr := b.client.ZRem(context.Background(), fmt.Sprintf(heartbeatKey, "test"),
		b.shardManager.GetClientID()).Err(); zerr != nil {
		t.Fatalf("清理旧心跳条目失败: %v", zerr)
	}

	// Phase 2：重启（新实例，复用同一 miniredis 数据），handler 恒失败。
	var attempts atomic.Int32
	attempted := make(chan struct{}, 1)
	b2 := NewRedisBackend("test", b.client,
		func(context.Context, *timertask.Task) error {
			attempts.Add(1)
			select {
			case attempted <- struct{}{}:
			default:
			}
			return errors.New("boom")
		},
		timertask.WithBuckets(4),
		timertask.WithWorkers(1),
		timertask.WithRetry(3, 10*time.Millisecond),
	)
	runCtx, runCancel := context.WithCancel(context.Background())
	startDone := make(chan error, 1)
	go func() { startDone <- b2.Start(runCtx) }()
	select {
	case <-attempted:
	case <-time.After(5 * time.Second):
		runCancel()
		t.Fatal("重启后 handler 未被调用")
	}

	// 等耗尽终态写进死信（只执行一次 ⇒ 不会再有尝试）。
	deadKey := fmt.Sprintf(deadLetterKey, b2.buzType)
	var dead []string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		dead, err = b.client.ZRange(context.Background(), deadKey, 0, -1).Result()
		if err == nil && len(dead) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	runCancel()
	<-startDone

	if got := attempts.Load(); got != 1 {
		t.Fatalf("重启后 handler 调用次数 = %d, want 1（MaxRetry=-1 只执行一次）", got)
	}
	if len(dead) != 1 {
		t.Fatalf("死信条目数 = %d err=%v, want 1", len(dead), err)
	}
	var recorded timertask.Task
	if err := json.Unmarshal([]byte(dead[0]), &recorded); err != nil {
		t.Fatal(err)
	}
	if recorded.ID != task.ID {
		t.Fatalf("死信记录 ID = %q, want %q", recorded.ID, task.ID)
	}
}
