package local

import (
	"reflect"
	"time"

	"github.com/oekit/pkg/timex"
	"github.com/oekit/pkg/timex/clocktest"
	"github.com/oekit/timertask"
)

// Clock 是时钟抽象——v0.6.0 起归一为 timex.Clock 的**类型别名**（测试债
// foundation 收编第三拍，pkg#635 迁移计划「local.Clock 归一」BREAKING 兑现）。
//
// 迁移对照（v0.5.x → v0.6.0）：
//
//	After(d) <-chan time.Time      → timex.Clock.After(d)（同签名）
//	NewTimer(d) Timer              → timex.Clock.NewTimer(d) *timex.Timer
//	Timer.C <-chan               → timex.Timer.C <-chan（方法→字段）
//	SystemClock{}                   → timex.SystemClock{}（别名）
//	FakeClock                      → clocktest.FakeClock（v0.5.15 已组合，今改别名）
//
// 消费方迁移：C() 调用改 C 字段读、Timer 接口改 *timex.Timer、其余零变化。
type Clock = timex.Clock

// Timer 是可停 timer——v0.6.0 起归一为 timex.Timer 的**类型别名**。
// C 从方法改字段（与 stdlib time.Timer 同形）；Stop 幂等可重入语义不变。
type Timer = timex.Timer

// SystemClock 是真实时钟——v0.6.0 起归一为 timex.SystemClock 的**类型别名**。
type SystemClock = timex.SystemClock

// FakeClock 是可手动推进的假时钟——v0.6.0 起归一为 clocktest.FakeClock 的
// **类型别名**（v0.5.15 起内部已组合 clocktest，今改直接别名——能力全集
// 暴露：NewTicker/AdvanceAll/BlockUntil/Since/Reset）。
type FakeClock = clocktest.FakeClock

// NewFakeClock 创建以 t 为当前时间的假时钟。
func NewFakeClock(t time.Time) *FakeClock {
	return clocktest.NewFakeClock(t)
}

// isNilClock 判定时钟是否为 nil（含 typed-nil）：接口恒等判定（c == nil）只挡
// 无类型 nil，(*FakeClock)(nil) 装箱进 Clock 后恒为非 nil，回退被绕过并在
// 首次取时点（如 checkSatisfiable 的 clock.Now()）裸 nil-deref panic（#460）。
// 可 nil 的底层种类按 reflect.IsNil 同判（口径对齐同族先例 httpx isNilInterface）。
func isNilClock(c Clock) bool {
	if c == nil {
		return true
	}
	rv := reflect.ValueOf(c)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}

// ---- cron 调度器消费的接口窄化 ----
// Cron 调度器只需要 Clock 的 After/NewTimer 子集（Now 由调度循环经 Now() 取）。
// 归一后 Clock=timex.Clock 已包含全部方法 ⇒ 无需窄化接口，直接用 Clock。

// 确保别名在编译期可验证（防 import 漏删后 clock.go 空转）
var (
	_ Clock           = SystemClock{}
	_ Clock           = &FakeClock{}
	_ *Timer          = SystemClock{}.NewTimer(time.Second)
	_ *FakeClock      = NewFakeClock(time.Time{})
	_ timertask.Clock = SystemClock{}
)
