package local

import (
	"testing"
)

// TestNew_TypedNilClockFallsBackToSystemClock 钉住 #460：Config.Clock 的
// 「nil 取 SystemClock{}」回退按接口恒等判定，(*FakeClock)(nil) 装箱后恒
// 非 nil，回退不生效——首次取时（checkSatisfiable 的 clock.Now()）裸
// nil-deref panic。typed-nil 必须等价于 nil（回退 SystemClock{}）。
func TestNew_TypedNilClockFallsBackToSystemClock(t *testing.T) {
	var typedNil *FakeClock
	s, err := New(Config{Clock: typedNil})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, ok := s.clock.(SystemClock); !ok {
		t.Fatalf("typed-nil Clock 应回退 SystemClock{}, got %T", s.clock)
	}
	if got := s.clock.Now(); got.IsZero() {
		t.Fatal("回退后的时钟应能取时（非零时刻）")
	}
}
