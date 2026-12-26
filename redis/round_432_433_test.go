package redis

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// #432：负 EndTime 构造期拒绝（对齐 ErrEmptyTaskID fail-fast），不接收后静默
// 永久丢失；历史/直写的负 score 条目也由 -inf 扫描下限兜底消费。
func TestSendRejectsNegativeEndTime(t *testing.T) {
	b, _ := newTestRedisBackend(t)
	ctx := context.Background()
	err := b.Send(ctx, &timertask.Task{ID: "neg", EndTime: time.Time{}.Unix()})
	if !errors.Is(err, ErrNegativeEndTime) {
		t.Fatalf("Send(negative EndTime) err = %v, want ErrNegativeEndTime", err)
	}
	pending, err := b.PendingCount(ctx)
	if err != nil {
		t.Fatalf("PendingCount: %v", err)
	}
	if pending != 0 {
		t.Fatalf("rejected negative-EndTime task still pending: %d", pending)
	}
}

func TestLegacyNegativeEndTimeEntryConsumed(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	done := make(chan struct{}, 1)
	b := NewRedisBackend("neg_legacy", c, func(context.Context, *timertask.Task) error {
		done <- struct{}{}
		return nil
	}, timertask.WithRetry(0, time.Second))

	negative := time.Time{}.Unix()
	member, err := b.canonicalMember(&timertask.Task{ID: "neg-legacy", EndTime: negative, Action: "t"})
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	if err := c.ZAdd(context.Background(), b.taskKey("neg-legacy"), goredis.Z{
		Score:  float64(negative),
		Member: member,
	}).Err(); err != nil {
		t.Fatalf("ZAdd legacy negative entry: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Start(ctx) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("legacy negative-EndTime entry was never consumed (scan lower bound)")
	}
}

type traceKeyFix struct{}

// #433：WithTraceExtractor 启用后同一 Task 换 trace 重发必须仍是同 member
// （ZSet 单条）；trace 存独立 hash，不参与 member 去重身份。
func TestTraceExtractorResendUsesSingleMember(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	b := NewRedisBackend("trace_dedupe", c, func(context.Context, *timertask.Task) error {
		return nil
	}, timertask.WithTraceExtractor(func(ctx context.Context) string {
		v, _ := ctx.Value(traceKeyFix{}).(string)
		return v
	}))

	fireTS := time.Now().Add(time.Hour).Unix()
	task := &timertask.Task{ID: "order-1", Action: "charge", EndTime: fireTS}
	ctx := context.Background()
	if err := b.Send(context.WithValue(ctx, traceKeyFix{}, "req-aaa"), task); err != nil {
		t.Fatalf("Send#1: %v", err)
	}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send#2: %v", err)
	}
	if err := b.Send(context.WithValue(ctx, traceKeyFix{}, "req-bbb"), task); err != nil {
		t.Fatalf("Send#3: %v", err)
	}

	members, err := c.ZRange(ctx, b.taskKey(task.ID), 0, -1).Result()
	if err != nil {
		t.Fatalf("ZRange: %v", err)
	}
	if len(members) != 1 {
		t.Fatalf("same Task re-sent with different traces created %d members (want 1): %v", len(members), members)
	}
	var decoded timertask.Task
	if uerr := json.Unmarshal([]byte(members[0]), &decoded); uerr != nil {
		t.Fatalf("decode member: %v", uerr)
	}
	if decoded.TraceID != "" {
		t.Fatalf("member must not carry trace_id (dedup identity): %s", members[0])
	}
	stored, err := c.HGet(ctx, b.traceKey(), members[0]).Result()
	if err != nil {
		t.Fatalf("trace hash HGet: %v", err)
	}
	if stored != "req-bbb" {
		t.Fatalf("stored trace = %q, want req-bbb", stored)
	}
}
