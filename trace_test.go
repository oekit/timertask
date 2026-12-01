package timertask

import (
	"context"
	"sync"
	"testing"
	"time"
)

// traceKey 桥产物可校验形态：测试自造 ctx 键，模拟 traceid.ContextWith 的
// 偏应用（timertask#341 依赖方向——本包零 trace 实现，桥由消费方注入）。
type traceKey struct{}

// TestTaskTraceSlot_EndToEnd 端到端钉契约（timertask#341）：Send 的 ctx 带
// trace → 提取器落 Task.TraceID → 执行时桥回注 handler ctx——「触发 → 执行」
// 同源贯穿。三个环节任一缺失断言即红。
func TestTaskTraceSlot_EndToEnd(t *testing.T) {
	const want = "0123456789abcdef0123456789abcdef"

	var mu sync.Mutex
	var gotInHandler, gotInTask string
	handlerDone := make(chan struct{})

	b := NewLocalBackend(func(ctx context.Context, task *Task) error {
		mu.Lock()
		gotInHandler = task.TraceID
		if v, ok := ctx.Value(traceKey{}).(string); ok {
			gotInTask = v
		}
		mu.Unlock()
		close(handlerDone)
		return nil
	},
		WithWorkers(1),
		// 提取器：模拟 traceid 包从 ctx 读 trace 的消费方注入面
		WithTraceExtractor(func(ctx context.Context) string {
			if v, ok := ctx.Value(traceKey{}).(string); ok {
				return v
			}
			return ""
		}),
		// 回注桥：模拟 traceid.ContextWith 偏应用
		WithTraceBridge(func(ctx context.Context, traceID string) context.Context {
			return context.WithValue(ctx, traceKey{}, traceID)
		}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Start(ctx) }()

	sendCtx := context.WithValue(context.Background(), traceKey{}, want)
	if err := b.Send(sendCtx, &Task{ID: "trace-e2e", EndTime: time.Now().Unix(), Action: "t"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout: handler 未执行")
	}

	mu.Lock()
	defer mu.Unlock()
	if gotInHandler != want {
		t.Errorf("Task.TraceID = %q，want %q（提取器未落任务）", gotInHandler, want)
	}
	if gotInTask != want {
		t.Errorf("handler ctx trace = %q，want %q（桥未回注）", gotInTask, want)
	}
}

// TestTaskTraceSlot_ExplicitWins 任务级显式 TraceID 优先于提取器（不覆盖）。
func TestTaskTraceSlot_ExplicitWins(t *testing.T) {
	var mu sync.Mutex
	var got string
	handlerDone := make(chan struct{})

	b := NewLocalBackend(func(ctx context.Context, task *Task) error {
		mu.Lock()
		got = task.TraceID
		mu.Unlock()
		close(handlerDone)
		return nil
	},
		WithWorkers(1),
		WithTraceExtractor(func(ctx context.Context) string { return "from-ctx" }),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Start(ctx) }()

	if err := b.Send(context.Background(), &Task{ID: "trace-explicit", EndTime: time.Now().Unix(), Action: "t", TraceID: "explicit"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
	mu.Lock()
	defer mu.Unlock()
	if got != "explicit" {
		t.Errorf("显式 TraceID 被提取器覆盖 = %q", got)
	}
}

// TestTaskTraceSlot_DefaultZeroBehavior 缺省（无注入）零行为：Send ctx 带
// trace 也不落任务（无提取器）、handler ctx 不含桥产物（无桥）——零破坏。
func TestTaskTraceSlot_DefaultZeroBehavior(t *testing.T) {
	var mu sync.Mutex
	var got string
	handlerDone := make(chan struct{})

	b := NewLocalBackend(func(ctx context.Context, task *Task) error {
		mu.Lock()
		got = task.TraceID
		mu.Unlock()
		close(handlerDone)
		return nil
	}, WithWorkers(1))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = b.Start(ctx) }()

	sendCtx := context.WithValue(context.Background(), traceKey{}, "should-not-leak")
	if err := b.Send(sendCtx, &Task{ID: "trace-default", EndTime: time.Now().Unix(), Action: "t"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout")
	}
	mu.Lock()
	defer mu.Unlock()
	if got != "" {
		t.Errorf("缺省提取到 %q——零破坏契约被破坏", got)
	}
}

// TestResolveOptions_TraceFace ResolveOptions 导出面透传（redis 后端经它取桥）。
func TestResolveOptions_TraceFace(t *testing.T) {
	extractor := func(ctx context.Context) string { return "" }
	bridge := func(ctx context.Context, id string) context.Context { return ctx }
	cfg := ResolveOptions(WithTraceExtractor(extractor), WithTraceBridge(bridge))
	if cfg.TraceExtractor == nil || cfg.TraceBridge == nil {
		t.Fatal("ResolveOptions 未透传 trace 面")
	}
	// 缺省 nil
	if d := ResolveOptions(); d.TraceExtractor != nil || d.TraceBridge != nil {
		t.Fatal("缺省应 nil")
	}
}
