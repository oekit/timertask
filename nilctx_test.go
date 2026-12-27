package timertask

import (
	"context"
	"errors"
	"testing"
	"time"
)

// nilCtxTraceKey 是 trace 提取器访问 ctx 用的测试键：只要提取器真的对 ctx
// 取值，旧实现把 nil ctx 原样传进去就会在这里 nil 解引用 panic。
type nilCtxTraceKey struct{}

// TestLocalBackendNilCtxEntries 回归：公开 ctx 入口对 nil ctx 兜底归一
// Background（对齐矩阵口径 #231/#114）。旧实现 Send 把 nil ctx 原样交给
// trace 提取器、Start 直接 <-ctx.Done()——nil ctx 解引用 panic。
func TestLocalBackendNilCtxEntries(t *testing.T) {
	b := NewLocalBackend(func(ctx context.Context, task *Task) error { return nil },
		WithWorkers(1),
		WithTraceExtractor(func(ctx context.Context) string {
			if ctx.Value(nilCtxTraceKey{}) == nil {
				return "trace-nil"
			}
			return "trace-value"
		}),
	)

	if err := b.Send(nil, &Task{ID: "nil-ctx-send", EndTime: time.Now().Unix(), Action: "a"}); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Send(nil) err = %v", err)
	}
}

// TestLocalBackendStartNilCtx 回归：Start(nil) 归一 Background 后阻塞运行；
// 旧实现执行到 <-ctx.Done() 即 nil 解引用 panic。
func TestLocalBackendStartNilCtx(t *testing.T) {
	b := NewLocalBackend(func(ctx context.Context, task *Task) error { return nil }, WithWorkers(1))
	out := make(chan any, 1)
	go func() {
		defer func() { out <- recover() }()
		_ = b.Start(nil) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	}()
	select {
	case r := <-out:
		if r != nil {
			t.Fatalf("Start(nil) panicked: %v", r)
		}
		t.Fatal("Start(nil) returned unexpectedly (应归一 Background 并阻塞运行)")
	case <-time.After(150 * time.Millisecond):
	}
}

// TestRunWithRetryNilCtx 回归：RunWithRetry(nil, ...) 归一 Background；
// 旧实现进入重试退避 select 时对 nil ctx 调 Done() panic。
func TestRunWithRetryNilCtx(t *testing.T) {
	attempts := 0
	outcome, err := RunWithRetry(nil, &Task{ID: "nil-ctx-retry", MaxRetry: 1}, func(ctx context.Context, task *Task) error { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		attempts++
		if attempts == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}, time.Millisecond, nil, RetryHooks{})
	if outcome != RetrySuccess || err != nil {
		t.Fatalf("RunWithRetry(nil) = (%v, %v), want (RetrySuccess, nil)", outcome, err)
	}
}
