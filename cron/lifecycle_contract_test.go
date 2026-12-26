package cron

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oekit/timertask/local"
)

// #431：Close 是优雅停机（对齐 local.Stop「正在执行的任务不打断」）——
// 在飞 Executor 的任务 ctx 不得被 Close 取消。
func TestCloseWaitsInflightExecutorWithoutCancel(t *testing.T) {
	clock := local.NewFakeClock(testEpoch())
	entered := make(chan struct{})
	release := make(chan struct{})
	exitErrCh := make(chan error, 1)

	s := New(func(ctx context.Context, planID, trigger string) error {
		close(entered)
		<-release
		exitErrCh <- ctx.Err()
		return nil
	}, WithClock(clock))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})

	if err := s.Reconcile(context.Background(), []Plan{{ID: "p1", Spec: "* * * * * *", Enabled: true}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	clock.Advance(time.Second)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("executor never fired")
	}

	closeCh := make(chan error, 1)
	go func() { closeCh <- s.Close(context.Background()) }()
	// 给 Close 时间进入停机收口（旧实现此时已 engineCancel 取消在飞任务 ctx）。
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-closeCh:
		t.Fatalf("Close 在在飞 Executor 结束前返回: %v", err)
	default:
	}

	close(release)
	select {
	case err := <-exitErrCh:
		if err != nil {
			t.Fatalf("Close canceled in-flight executor ctx: %v（godoc: 任务继续跑完）", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("executor did not exit")
	}
	select {
	case err := <-closeCh:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return")
	}
}

// #434：停机后 Upsert 对 Enabled=false 的计划同样返回 ErrSchedulerStopped
// （与启用计划同口径，godoc：停机后返回 ErrSchedulerStopped）。
func TestUpsertDisabledAfterStopReportsStopped(t *testing.T) {
	s := New(func(context.Context, string, string) error { return nil })
	if err := s.Reconcile(context.Background(), []Plan{{ID: "t1", Spec: "@every 1m", Enabled: true}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := s.Upsert(context.Background(), Plan{ID: "t1", Spec: "@every 1m", Enabled: false}); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("停机后 Upsert(Enabled=false) err = %v, want ErrSchedulerStopped", err)
	}
}

// #435：Remove 后已排定的接管重试不得再执行（Remove godoc：未开始的触发丢弃）。
func TestTakeoverRetryDroppedAfterRemove(t *testing.T) {
	probe := newExecProbe()
	s, clock, pc, recSig := newTakeoverScheduler(t, probe.exec, &contendOnceMutex{})

	if err := s.Reconcile(context.Background(), []Plan{{ID: "t1", Spec: "@every 1m", Enabled: true}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	clock.Advance(time.Minute) // 触发 00:01:00：互斥让位，排下接管重试
	if recs := waitRecSig(t, s, recSig, 1); !recs[0].Skipped {
		t.Fatalf("让位记录应 Skipped: %+v", recs[0])
	}
	waitRetryArmed(t, pc)

	if !s.Remove(context.Background(), "t1") {
		t.Fatal("precondition: Remove should uninstall the plan")
	}
	clock.Advance(takeoverRetryTTL + takeoverRetryGuard)
	select {
	case got := <-probe.ch:
		t.Fatalf("removed plan still executed by pending takeover retry: %q", got)
	case <-time.After(200 * time.Millisecond):
	}
	if got := len(s.RunHistory("")); got != 1 {
		t.Fatalf("removed plan 不应新增台账（仅 skip 1 条）, got %d", got)
	}
}

// #435（换装面）：指纹变化重装后，旧计划排定的接管重试同样丢弃。
func TestTakeoverRetryDroppedAfterFingerprintChange(t *testing.T) {
	probe := newExecProbe()
	s, clock, pc, recSig := newTakeoverScheduler(t, probe.exec, &contendOnceMutex{})

	if err := s.Reconcile(context.Background(), []Plan{{ID: "t1", Spec: "@every 1m", Fingerprint: "fp1", Enabled: true}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	clock.Advance(time.Minute)
	if recs := waitRecSig(t, s, recSig, 1); !recs[0].Skipped {
		t.Fatalf("让位记录应 Skipped: %+v", recs[0])
	}
	waitRetryArmed(t, pc)

	if err := s.Upsert(context.Background(), Plan{ID: "t1", Spec: "@every 1m", Fingerprint: "fp2", Enabled: true}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	clock.Advance(takeoverRetryTTL + takeoverRetryGuard)
	select {
	case got := <-probe.ch:
		t.Fatalf("old plan fingerprint 的接管重试不得在新计划上执行: %q", got)
	case <-time.After(200 * time.Millisecond):
	}
	if got := len(s.RunHistory("")); got != 1 {
		t.Fatalf("换装后旧重试不应新增台账, got %d", got)
	}
}
