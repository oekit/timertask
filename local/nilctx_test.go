package local

import (
	"context"
	"testing"
	"time"
)

type nilCtxOutcome struct {
	err error
	pan any
}

// TestSchedulerNilCtxStartStop 回归：Start(nil) 归一 Background，不 panic；
// 旧实现执行到 select 里 ctx.Done() 即 nil 解引用 panic。Stop 仍能正常
// 停机，Start 以 nil（正常停机）返回。
func TestSchedulerNilCtxStartStop(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan nilCtxOutcome, 1)
	go func() {
		var o nilCtxOutcome
		defer func() { o.pan = recover(); out <- o }()
		o.err = s.Start(nil) //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	}()
	select {
	case o := <-out:
		if o.pan != nil {
			t.Fatalf("Start(nil) panicked: %v", o.pan)
		}
		t.Fatal("Start(nil) returned unexpectedly (应归一 Background 并阻塞运行)")
	case <-time.After(150 * time.Millisecond):
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop err = %v", err)
	}
	select {
	case o := <-out:
		if o.pan != nil {
			t.Fatalf("Start(nil) panicked: %v", o.pan)
		}
		if o.err != nil {
			t.Fatalf("Start(nil) 经 Stop 正常停机返回 %v, want nil", o.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start(nil) 未在 Stop 后返回")
	}
}

// TestSchedulerStopNilCtx 回归：Stop(nil) 归一 Background；旧实现在调度器
// 已有在跑 runner（doneCh 非 nil）时执行到 select 里 ctx.Done() panic。
func TestSchedulerStopNilCtx(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Schedule("@every 1h", func(ctx context.Context, at time.Time) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan error, 1)
	go func() { started <- s.Start(ctx) }()

	// 等到 runner 已登记（doneCh 建立）再调 Stop(nil)，保证走 select 分支。
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		ready := s.doneCh != nil
		s.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("runner 未在超时内登记")
		}
		time.Sleep(time.Millisecond)
	}

	if err := s.Stop(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		t.Fatalf("Stop(nil) err = %v", err)
	}
	select {
	case err := <-started:
		if err != nil {
			t.Fatalf("Start 在 ctx 取消前返回 %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start 未在 Stop 后返回")
	}
}
