package cron

import (
	"context"
	"testing"
	"time"
)

type nilCtxOutcome struct {
	err error
	pan any
}

// TestSchedulerReconcileUpsertCloseNilCtx 回归：Reconcile/Upsert/Close 对 nil
// ctx 兜底归一 Background。旧实现 Close(nil) 在在跑 runner 时执行到
// inner.Stop 的 select ctx.Done() panic。
func TestSchedulerReconcileUpsertCloseNilCtx(t *testing.T) {
	s := New(func(ctx context.Context, planID, trigger string) error { return nil })
	if err := s.Reconcile(nil, []Plan{{ID: "p1", Spec: "@every 1h", Enabled: true}}); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Reconcile(nil) err = %v", err)
	}
	if err := s.Upsert(nil, Plan{ID: "p2", Spec: "@every 1h", Enabled: true}); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Upsert(nil) err = %v", err)
	}
	if err := s.Close(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Close(nil) err = %v", err)
	}
}

// TestSchedulerStartReconcileNilCtx 回归：StartReconcile(nil) 归一 Background
// 阻塞运行；旧实现执行到 select 里 ctx.Done() 即 nil 解引用 panic。
// Close 触发正常停机后返回 nil。
func TestSchedulerStartReconcileNilCtx(t *testing.T) {
	s := New(func(ctx context.Context, planID, trigger string) error { return nil })
	out := make(chan nilCtxOutcome, 1)
	go func() {
		var o nilCtxOutcome
		defer func() { o.pan = recover(); out <- o }()
		o.err = s.StartReconcile(nil, time.Hour, func() ([]Plan, error) { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
			return []Plan{{ID: "p1", Spec: "@every 1h", Enabled: true}}, nil
		})
	}()
	select {
	case o := <-out:
		if o.pan != nil {
			t.Fatalf("StartReconcile(nil) panicked: %v", o.pan)
		}
		t.Fatal("StartReconcile(nil) returned unexpectedly")
	case <-time.After(150 * time.Millisecond):
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close err = %v", err)
	}
	select {
	case o := <-out:
		if o.pan != nil {
			t.Fatalf("StartReconcile(nil) panicked: %v", o.pan)
		}
		if o.err != nil {
			t.Fatalf("StartReconcile(nil) 经 Close 正常停机返回 %v, want nil", o.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StartReconcile(nil) 未在 Close 后返回")
	}
}
