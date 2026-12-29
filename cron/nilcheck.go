package cron

import (
	"reflect"

	"github.com/oekit/timertask/local"
)

// isNilClock 判定时钟是否为 nil（含 typed-nil）：接口恒等判定（c == nil）只挡
// 无类型 nil，(*local.FakeClock)(nil) 装箱进 local.Clock 后恒为非 nil，回退被
// 绕过并在首次取时点（Upsert 的 install、LocalMutex.TryLock 的 clock.Now()）
// 裸 nil-deref panic（#460）。可 nil 的底层种类按 reflect.IsNil 同判（口径
// 对齐 local.isNilClock 与同族先例 httpx isNilInterface）。
func isNilClock(c local.Clock) bool {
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
