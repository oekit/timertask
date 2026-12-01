package local

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// testStart 是测试用的固定起点（UTC，整秒对齐）。
var testStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// waitCond 确定性等待条件成立：条件满足时向 ch 发信号（cap-1，重复满足不阻塞），
// 等待方 select 超时——超时只出现在失败路径，不轮询不真睡。用于等待内部状态
// 变化；触发点本身由假时钟驱动，完全确定性。
func waitCond(t *testing.T, timeout time.Duration, ch <-chan struct{}, cond func() bool) {
	t.Helper()
	if cond() {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-ch:
			if cond() {
				return
			}
		case <-timer.C:
			t.Fatal("timeout waiting for condition")
		}
	}
}

// condSignal 返回（ch, notify）：notify 在条件可能满足时调用（幂等）。
func condSignal() (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	return ch, func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// waitCondTrue 轮询等待纯内部状态（无可观测信道的白盒面，如 isStarted）：
// 带 deadline 的快速检查循环，间隔用 runtime.Gosched 而非 sleep——检查本身
// 极轻（一次 mutex 读），超时即失败，用于状态登记类亚毫秒级窗口。
func waitCondTrue(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		runtime.Gosched()
	}
	return cond()
}

// newTestScheduler 创建带假时钟的调度器（Location 固定 UTC，避免本机时区影响）。
func newTestScheduler(t *testing.T, cfg Config) (*Scheduler, *FakeClock) {
	t.Helper()
	if cfg.Clock == nil {
		cfg.Clock = NewFakeClock(testStart)
	}
	if cfg.Location == nil {
		cfg.Location = time.UTC
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, cfg.Clock.(*FakeClock)
}

// start 启动调度器并注册清理（测试结束自动停止）。
func start(t *testing.T, s *Scheduler) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = s.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		_ = s.Stop(stopCtx)
	})
	return cancel
}

// TestScheduler_TriggerSequence_FakeClock 钉住触发点序列：假时钟推进，
// 触发点按 cron 表达式依次到达，不依赖 sleep。
func TestScheduler_TriggerSequence_FakeClock(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	fired := make(chan time.Time, 16)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	for i := 1; i <= 3; i++ {
		clock.Advance(5 * time.Second)
		select {
		case at := <-fired:
			want := testStart.Add(time.Duration(i*5) * time.Second)
			if !at.Equal(want) {
				t.Errorf("step %d: 触发时间 = %v，期望 %v", i, at, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("step %d: 2s 内未触发", i)
		}
	}
}

// TestScheduler_CatchUpSkip 钉住默认策略：错过的触发点只执行最近的一个。
// 时钟一次跳过两个触发点（5s、10s），只应执行 10s 那次。
func TestScheduler_CatchUpSkip(t *testing.T) {
	s, clock := newTestScheduler(t, Config{CatchUp: CatchUpSkip})

	fired := make(chan time.Time, 16)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	clock.Advance(10 * time.Second)
	select {
	case at := <-fired:
		want := testStart.Add(10 * time.Second)
		if !at.Equal(want) {
			t.Errorf("触发时间 = %v，期望 %v（最近的触发点）", at, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("2s 内未触发")
	}

	// 再推进一个周期：下一次触发应为 15s（证明 5s 已被跳过，而非补跑）
	clock.Advance(5 * time.Second)
	select {
	case at := <-fired:
		want := testStart.Add(15 * time.Second)
		if !at.Equal(want) {
			t.Errorf("触发时间 = %v，期望 %v", at, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("2s 内未触发")
	}
}

// TestScheduler_CatchUpAll 钉住补跑策略：错过的触发点按时间顺序逐一补跑。
func TestScheduler_CatchUpAll(t *testing.T) {
	s, clock := newTestScheduler(t, Config{CatchUp: CatchUpAll})

	fired := make(chan time.Time, 16)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	clock.Advance(10 * time.Second)
	for i, want := range []time.Time{
		testStart.Add(5 * time.Second),
		testStart.Add(10 * time.Second),
	} {
		select {
		case at := <-fired:
			if !at.Equal(want) {
				t.Errorf("补跑 %d: 触发时间 = %v，期望 %v", i, at, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("补跑 %d: 2s 内未触发", i)
		}
	}
}

// TestScheduler_SameSpecSerial 钉住「同一 spec 串行」：上一轮没跑完时，
// 新触发进入该 spec 的待执行队列，不并发执行。
func TestScheduler_SameSpecSerial(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	release := make(chan struct{})
	started := make(chan time.Time, 4)
	var runs atomic.Int32
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		runs.Add(1)
		started <- at
		<-release // 第一次执行阻塞
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	clock.Advance(5 * time.Second)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("首次触发未到达")
	}

	// 第二个触发点到达：此时上一轮仍在执行
	clock.Advance(5 * time.Second)
	sigClosed := make(chan struct{})
	sigPending, notifyPending := condSignal()
	go func() {
		for {
			if s.pendingCount() == 1 {
				notifyPending()
				return
			}
			select {
			case <-sigClosed:
				return
			default:
				runtime.Gosched()
			}
		}
	}()
	defer func() {
		close(sigClosed) // 放行监督 goroutine（release 后 pending 清空，条件不再成立）
		notifyPending()
	}()
	waitCond(t, 2*time.Second, sigPending, func() bool { return s.pendingCount() == 1 })
	if got := runs.Load(); got != 1 {
		t.Errorf("并发执行了：runs = %d，期望 1（同一 spec 串行）", got)
	}

	// 放行后，第二轮才开始
	close(release)
	select {
	case at := <-started:
		want := testStart.Add(10 * time.Second)
		if !at.Equal(want) {
			t.Errorf("第二轮触发时间 = %v，期望 %v", at, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("第二轮未执行")
	}
}

// TestScheduler_ConcurrencyAcrossSpecs 钉住并发度：不同 spec 之间按
// Config.Concurrency 并发，同一 spec 仍串行。
func TestScheduler_ConcurrencyAcrossSpecs(t *testing.T) {
	s, clock := newTestScheduler(t, Config{Concurrency: 2})

	release := make(chan struct{})
	started := make(chan string, 8)
	block := func(name string) Task {
		return func(_ context.Context, _ time.Time) error {
			started <- name
			<-release
			return nil
		}
	}
	if err := s.Schedule("*/5 * * * * *", block("a")); err != nil {
		t.Fatal(err)
	}
	if err := s.Schedule("*/10 * * * * *", block("b")); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	clock.Advance(10 * time.Second)
	// 两个 spec 都应启动（并发度 2）
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case name := <-started:
			seen[name] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("只启动了 %d 个任务（并发度 2 应启动 2 个）", i)
		}
	}
	if !seen["a"] || !seen["b"] {
		t.Errorf("启动的任务 = %v，期望 a 与 b", seen)
	}
	close(release)
}

// TestScheduler_StopWaitsForRunningTask 钉住退出语义：Stop 不打断正在执行的
// 任务；等待超时返回 ctx.Err()，任务跑完后 Stop 返回 nil。
func TestScheduler_StopWaitsForRunningTask(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	release := make(chan struct{})
	started := make(chan struct{}, 1)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, _ time.Time) error {
		started <- struct{}{}
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	clock.Advance(5 * time.Second)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("任务未启动")
	}

	// Stop 等待超时：任务仍在跑 → 返回 ctx.Err()
	shortCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := s.Stop(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Stop = %v，期望 DeadlineExceeded（任务仍在执行）", err)
	}

	// 任务跑完后再次 Stop：应正常返回
	close(release)
	okCtx, okCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer okCancel()
	if err := s.Stop(okCtx); err != nil {
		t.Errorf("Stop = %v，期望 nil", err)
	}
}

// TestScheduler_TaskErrorDoesNotKillScheduler 钉住：任务返回错误只记日志，
// 调度器继续工作（下一个触发点仍然到达）。
func TestScheduler_TaskErrorDoesNotKillScheduler(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	fired := make(chan time.Time, 4)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		return errors.New("boom")
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	for i := 1; i <= 2; i++ {
		clock.Advance(5 * time.Second)
		select {
		case <-fired:
		case <-time.After(2 * time.Second):
			t.Fatalf("第 %d 次触发未到达（任务错误不应中断调度）", i)
		}
	}
}

// TestScheduler_TaskPanicDoesNotKillScheduler 钉住：任务 panic 被收编，
// 不打死 runner goroutine（后续触发点仍然到达）。
func TestScheduler_TaskPanicDoesNotKillScheduler(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	fired := make(chan time.Time, 4)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		panic("task boom")
	}); err != nil {
		t.Fatal(err)
	}
	start(t, s)

	for i := 1; i <= 2; i++ {
		clock.Advance(5 * time.Second)
		select {
		case <-fired:
		case <-time.After(2 * time.Second):
			t.Fatalf("第 %d 次触发未到达（panic 不应中断调度）", i)
		}
	}
}

// TestScheduler_DuplicateSpec 钉住：同一 spec 重复注册报错（不静默覆盖）。
func TestScheduler_DuplicateSpec(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	task := func(context.Context, time.Time) error { return nil }

	if err := s.Schedule("*/5 * * * * *", task); err != nil {
		t.Fatal(err)
	}
	err := s.Schedule("*/5 * * * * *", task)
	if !errors.Is(err, ErrDuplicateSpec) {
		t.Errorf("重复注册 = %v，期望 ErrDuplicateSpec", err)
	}
}

// TestScheduler_InvalidSpec 钉住：非法 cron 表达式在注册时报错。
func TestScheduler_InvalidSpec(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	if err := s.Schedule("not-a-cron", func(context.Context, time.Time) error { return nil }); err == nil {
		t.Error("非法 cron 表达式应返回错误")
	}
	if err := s.Schedule("*/5 * * * * *", nil); err == nil {
		t.Error("nil 任务应返回错误")
	}
}

// TestScheduler_Unschedule 钉住：注销后不再触发。
func TestScheduler_Unschedule(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})

	fired := make(chan time.Time, 4)
	if err := s.Schedule("*/5 * * * * *", func(_ context.Context, at time.Time) error {
		fired <- at
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !s.Unschedule("*/5 * * * * *") {
		t.Error("Unschedule 应返回 true")
	}
	if s.Unschedule("*/5 * * * * *") {
		t.Error("重复 Unschedule 应返回 false")
	}
	start(t, s)

	clock.Advance(10 * time.Second)
	select {
	case at := <-fired:
		t.Errorf("注销后仍触发了：%v", at)
	case <-time.After(200 * time.Millisecond):
	}
}

// TestScheduler_StartTwice 钉住：重复 Start 返回错误。
func TestScheduler_StartTwice(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Start(ctx) }()

	if !waitCondTrue(t, 2*time.Second, func() bool { return s.isStarted() }) {
		t.Fatal("Start 未生效")
	}
	if err := s.Start(ctx); err == nil {
		t.Error("重复 Start 应返回错误")
	}
}

// TestScheduler_InvalidConfig 钉住：非法 catch-up 策略在 New 时报错。
func TestScheduler_InvalidConfig(t *testing.T) {
	if _, err := New(Config{CatchUp: CatchUpPolicy(42)}); err == nil {
		t.Error("非法 catch-up 策略应返回错误")
	}
}

// TestFakeClock 钉住假时钟自身行为：After 到期才唤醒，Advance 推进时间。
func TestFakeClock(t *testing.T) {
	c := NewFakeClock(testStart)
	if got := c.Now(); !got.Equal(testStart) {
		t.Errorf("Now = %v，期望 %v", got, testStart)
	}

	ch := c.After(5 * time.Second)
	select {
	case <-ch:
		t.Error("未到期不应唤醒")
	default:
	}

	c.Advance(5 * time.Second)
	select {
	case at := <-ch:
		if !at.Equal(testStart.Add(5 * time.Second)) {
			t.Errorf("唤醒时间 = %v，期望 %v", at, testStart.Add(5*time.Second))
		}
	case <-time.After(time.Second):
		t.Error("到期后应唤醒")
	}

	// d <= 0 立即就绪
	ready := c.After(0)
	select {
	case <-ready:
	default:
		t.Error("d <= 0 应立即就绪")
	}
}

// TestScheduler_Start_ReturnsNilOnStop 钉住 #99：Stop 触发的正常停机，
// Start 必须返回 nil——此前任何路径都返回非 nil（Stop 路径硬编码
// context.Canceled），按惯用 `if err := sched.Start(ctx); err != nil` 写的
// 调用方会把正常停机当失败处理。
func TestScheduler_Start_ReturnsNilOnStop(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- s.Start(ctx) }()
	if !waitCondTrue(t, 2*time.Second, func() bool { return s.isStarted() }) {
		t.Fatal("Start 未生效")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("Stop 触发的正常停机应返回 nil，实得 %v（#99）", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop 后 Start 未返回")
	}
}

// TestScheduler_Start_ReturnsCtxErrOnCancel 钉住 #99 的另一半：ctx 取消时
// Start 返回 ctx.Err()（该语义保持不变，防回归）。
func TestScheduler_Start_ReturnsCtxErrOnCancel(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() { errCh <- s.Start(ctx) }()
	if !waitCondTrue(t, 2*time.Second, func() bool { return s.isStarted() }) {
		t.Fatal("Start 未生效")
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("ctx 取消应返回 context.Canceled，实得 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel 后 Start 未返回")
	}
	// 清理：调度器已因 ctx 取消停止，Stop 幂等收尾
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestScheduler_UnsatisfiableSpec 钉住 #123：语法合法但永无触发点的表达式
// （如 `0 0 31 2 *`——2 月永无 31 日）必须在注册时报错，而不是静默接受后
// 永不触发。SpecSchedule.Next 对这类输入静默返回零值、解析不报错，旧实现
// 注册成功后日志永远安静、任务永不执行，排障时唯一线索是「什么都没发生」。
// 与 ErrDuplicateSpec 的「不静默覆盖」同一防呆哲学：调度器是 cron 库注释里
// 「消费 Next 前应判 IsZero」责任的兜底方，必须把不可满足上升为用户可见信号。
func TestScheduler_UnsatisfiableSpec(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	task := func(context.Context, time.Time) error { return nil }

	err := s.Schedule("0 0 31 2 *", task)
	if !errors.Is(err, ErrUnsatisfiableSpec) {
		t.Fatalf("不可满足 spec = %v, want ErrUnsatisfiableSpec", err)
	}

	// 试算失败不产生死条目
	s.mu.Lock()
	n := len(s.entries)
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("不可满足 spec 被注册了：entries = %d, want 0", n)
	}

	// 可满足 spec 不受影响（含秒粒度与 @every 宏两条形态）
	if err := s.Schedule("0 0 1 2 *", task); err != nil {
		t.Fatalf("可满足 spec 被误拒: %v", err)
	}
	if err := s.Schedule("@every 1h", task); err != nil {
		t.Fatalf("@every 被误拒: %v", err)
	}
}

// TestScheduler_Sentinels 钉住 #177：停机 / nil task 返回可 errors.Is 判定的
// 哨兵错误——此前四处 errors.New 现造同串错误，调用方无法判定「实例已停机」，
// cron.Scheduler 经 ScheduleFor 透传的也是不可判定的裸错误。
func TestScheduler_Sentinels(t *testing.T) {
	s, _ := newTestScheduler(t, Config{})
	nop := func(context.Context, time.Time) error { return nil }

	if err := s.Schedule("@every 1h", nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil task = %v, want ErrNilTask（#177）", err)
	}
	// Reconcile 的 nil task 逐条汇总同样携带哨兵（%w 包装）
	err := s.Reconcile([]Entry{{Key: "k1", Spec: "@every 1h"}})
	if !errors.Is(err, ErrNilTask) {
		t.Fatalf("reconcile nil task = %v, want errors.Is ErrNilTask（#177）", err)
	}

	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := s.Schedule("@every 1h", nop); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("stopped Schedule = %v, want ErrSchedulerStopped（#177）", err)
	}
	if err := s.ScheduleFor("k2", "@every 1h", nop); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("stopped ScheduleFor = %v, want ErrSchedulerStopped（#177）", err)
	}
	if err := s.Reconcile([]Entry{{Key: "k2", Spec: "@every 1h", Task: nop}}); !errors.Is(err, ErrSchedulerStopped) {
		t.Fatalf("stopped Reconcile = %v, want ErrSchedulerStopped（#177）", err)
	}
}
