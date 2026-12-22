package local

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/pkg/timex/cron"
)

// TestAlignedBase_EveryEpochGrid 钉住 #412 的相位基准：@every（ConstantDelaySchedule）
// 对齐到以 Unix epoch 为原点的固定 UTC 网格（向下取整到 delay 的整数倍），
// 与装配时刻无关；固定字段 cron（SpecSchedule）原样返回 now（本就 wall-clock 对齐）。
func TestAlignedBase_EveryEpochGrid(t *testing.T) {
	t0 := testStart // 2026-01-01T00:00:00Z（10s/30s 等网格点）
	every := cron.Every(30 * time.Second)
	cases := []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{"网格点本身", t0, t0},
		{"网格内偏移 7.5s", t0.Add(7500 * time.Millisecond), t0},
		{"网格点后 1s", t0.Add(time.Second), t0},
		{"跨拍前 0.1s", t0.Add(29900 * time.Millisecond), t0},
		{"整拍", t0.Add(30 * time.Second), t0.Add(30 * time.Second)},
		{"下一拍内偏移", t0.Add(61 * time.Second), t0.Add(60 * time.Second)},
	}
	for _, tc := range cases {
		if got := alignedBase(every, tc.now); !got.Equal(tc.want) {
			t.Errorf("%s: alignedBase(%v) = %v, want %v", tc.name, tc.now, got, tc.want)
		}
		if next := every.Next(alignedBase(every, tc.now)); !next.Equal(tc.want.Add(30 * time.Second)) {
			t.Errorf("%s: 首个触发点 = %v, want %v", tc.name, next, tc.want.Add(30*time.Second))
		}
	}

	// 固定字段 cron 不受影响：返回 now 原值（含纳秒）。
	spec, err := cron.Parse("*/5 * * * * *")
	if err != nil {
		t.Fatal(err)
	}
	now := t0.Add(1234 * time.Millisecond)
	if got := alignedBase(spec, now); !got.Equal(now) {
		t.Errorf("SpecSchedule 基准应原样返回 now: got %v, want %v", got, now)
	}
}

// TestEvery_FirstFireIsNextEpochGridPoint 钉住 #412 的「首个触发点 = 网格上
// 严格晚于装配时刻的下一拍」：T+7 装配 @every 4s（T 是 4s 网格点）⇒ 首拍 T+8，
// 不是相对装配时刻的 T+11。
func TestEvery_FirstFireIsNextEpochGridPoint(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})
	mark := make(chan string, 4)
	if err := s.Schedule("@every 4s", collectFires(mark, "c")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(7 * time.Second)
	start(t, s)

	clock.Advance(1 * time.Second) // T+8：网格下一拍
	if got := waitMark(t, mark, 2*time.Second); got != "c@8" {
		t.Fatalf("首触发 = %q, want c@8（对齐 epoch 网格而非装配时刻+4s）", got)
	}
	clock.Advance(4 * time.Second) // T+12
	if got := waitMark(t, mark, 2*time.Second); got != "c@12" {
		t.Fatalf("第二拍 = %q, want c@12", got)
	}
}

// TestEvery_MultiReplicaStaggeredPhaseAligned 回归 #412：两个副本错开装配
// （副本 A 在 T 装配、副本 B 在 T+7s 装配）同 @every 30s，触发点集合必须
// 完全一致（同一组 epoch 网格拍点）——此前各自 lastFire=装配时刻，两副本
// 相位永久错开，跨实例锁键（RFC3339 秒级触发点）无法合并，触发频率≈副本数×。
func TestEvery_MultiReplicaStaggeredPhaseAligned(t *testing.T) {
	collect := func(t *testing.T, offset time.Duration) []string {
		t.Helper()
		s, clock := newTestScheduler(t, Config{})
		mark := make(chan string, 8)
		if err := s.Schedule("@every 30s", collectFires(mark, "r")); err != nil {
			t.Fatal(err)
		}
		if offset > 0 {
			clock.Advance(offset)
		}
		start(t, s)

		got := make([]string, 0, 2)
		// 两个副本都推进到同一绝对时刻 T+60s，逐拍采集。
		// A: T → T+30 → T+60（2 次 Advance(30s)）
		// B: T+7 → T+30（+23s）→ T+60（+30s）
		first := 30*time.Second - offset
		clock.Advance(first)
		got = append(got, waitMark(t, mark, 2*time.Second))
		clock.Advance(30 * time.Second)
		got = append(got, waitMark(t, mark, 2*time.Second))
		return got
	}

	a := collect(t, 0)
	b := collect(t, 7*time.Second)
	want := []string{"r@30", "r@60"}
	for i := range want {
		if a[i] != want[i] || b[i] != want[i] {
			t.Fatalf("两副本触发点应一致为 %v，实际 A=%v B=%v", want, a, b)
		}
	}
}

// TestEvery_ReconcileNoPhaseShift 钉住 #412 起周期对账/重装不再让 @every
// 相位随装配时刻漂移：T+7 装配 @every 10s 首拍 T+10，T+19 重装仍走网格 T+20。
func TestEvery_ReconcileNoPhaseShift(t *testing.T) {
	s, clock := newTestScheduler(t, Config{})
	mark := make(chan string, 8)
	nop := func(_ context.Context, at time.Time) error {
		mark <- at.UTC().Format(time.RFC3339)
		return nil
	}
	clock.Advance(7 * time.Second)
	start(t, s)
	if err := s.ScheduleFor("k", "@every 10s", nop); err != nil {
		t.Fatal(err)
	}
	clock.Advance(3 * time.Second) // T+10
	if got := waitMark(t, mark, 2*time.Second); got != "2026-01-01T00:00:10Z" {
		t.Fatalf("首拍 = %q, want 00:00:10Z", got)
	}
	if err := s.InstallFor("k", "@every 10s", "fp2", nop); err != nil {
		t.Fatalf("重装: %v", err)
	}
	clock.Advance(10 * time.Second) // T+20（网格拍点，未因重装漂移）
	if got := waitMark(t, mark, 2*time.Second); got != "2026-01-01T00:00:20Z" {
		t.Fatalf("重装后拍点 = %q, want 00:00:20Z", got)
	}
}
