package cron

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oekit/timertask/local"
)

// TestNew_TypedNilClockFallsBackToSystemClock 钉住 #460：WithClock 的「nil 取
// local.SystemClock{}」回退按接口恒等判定，(*local.FakeClock)(nil) 装箱后恒
// 非 nil，回退不生效——构造成功、首次 Upsert 在调用方 goroutine 上裸
// nil-deref panic。typed-nil 必须等价于缺省时钟：Upsert 不 panic 且按时触发。
func TestNew_TypedNilClockFallsBackToSystemClock(t *testing.T) {
	var typedNil *local.FakeClock
	probe := newExecProbe()
	s := New(probe.exec, WithClock(typedNil), WithInstance("test"))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})
	if err := s.Upsert(context.Background(), Plan{ID: "p", Spec: "* * * * * *", Enabled: true}); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	got := waitCalls(t, probe.ch, 1)
	if !strings.HasPrefix(got[0], "p@") {
		t.Fatalf("首次触发 = %q, 期望 p@<trigger>", got[0])
	}
}

// TestNewLocalMutex_TypedNilClockFallsBackToSystemClock 钉住 #460：NewLocalMutex
// 的「nil 取 local.SystemClock{}」同款漏 typed-nil——首次 TryLock 在
// m.clock.Now() 懒 panic。typed-nil 必须等价于 nil：TryLock 成功、同键二次
// TryLock 返回 ErrLockNotAcquired。
func TestNewLocalMutex_TypedNilClockFallsBackToSystemClock(t *testing.T) {
	var typedNil *local.FakeClock
	m := NewLocalMutex(typedNil)
	owner, err := m.TryLock(context.Background(), "k", time.Minute)
	if err != nil || owner == "" {
		t.Fatalf("首次 TryLock: owner=%q err=%v", owner, err)
	}
	if _, err := m.TryLock(context.Background(), "k", time.Minute); !errors.Is(err, ErrLockNotAcquired) {
		t.Fatalf("同键未过期应被占用(ErrLockNotAcquired), got %v", err)
	}
}
