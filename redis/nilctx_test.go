package redis

import (
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/oekit/timertask"
)

// TestRedisNilCtxEntries 回归：RedisBackend 导出 ctx 入口对 nil ctx 兜底
// 归一 Background。旧实现把 nil ctx 直接传 go-redis（ZAdd/ZRangeByScore/
// ZCard 等）或 <-ctx.Done() ⇒ nil 解引用 panic。
func TestRedisNilCtxEntries(t *testing.T) {
	b, _ := newTestRedisBackend(t)

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Send(nil) panicked: %v", r)
			}
		}()
		if err := b.Send(nil, &timertask.Task{ID: "nil-ctx-send", EndTime: time.Now().Add(time.Hour).Unix(), Action: "a"}); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
			t.Fatalf("Send(nil) err = %v", err)
		}
	}()

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Remove(nil) panicked: %v", r)
			}
		}()
		if _, err := b.Remove(nil, "nil-ctx-send", time.Now().Add(time.Hour).Unix()); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
			t.Fatalf("Remove(nil) err = %v", err)
		}
	}()

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("PendingCount(nil) panicked: %v", r)
			}
		}()
		if _, err := b.PendingCount(nil); err != nil { //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
			t.Fatalf("PendingCount(nil) err = %v", err)
		}
	}()
}

// TestRedisNilCtxStart 回归：Start(nil) 归一 Background 后阻塞运行；旧实现
// 执行到 <-ctx.Done() 即 nil 解引用 panic。
func TestRedisNilCtxStart(t *testing.T) {
	b, _ := newTestRedisBackend(t)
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
		t.Fatal("Start(nil) returned unexpectedly")
	case <-time.After(150 * time.Millisecond):
	}
}

// TestShardManagerNilCtxEntries 回归：StartHeartbeat/StartAssign 对 nil ctx
// 兜底归一 Background；旧实现执行到 select 里 ctx.Done() panic。
func TestShardManagerNilCtxEntries(t *testing.T) {
	_, mr := newTestRedisBackend(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	for _, tc := range []struct {
		name string
		run  func(sm *ShardManager)
	}{
		{name: "StartHeartbeat", run: func(sm *ShardManager) { sm.StartHeartbeat(nil) }}, //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
		{name: "StartAssign", run: func(sm *ShardManager) { sm.StartAssign(nil) }},       //nolint:staticcheck // 回归测试显式验证 nil ctx 兜底归一
	} {
		t.Run(tc.name, func(t *testing.T) {
			sm := NewShardManager("nilctx-"+tc.name, c, 2)
			out := make(chan any, 1)
			go func() {
				defer func() { out <- recover() }()
				tc.run(sm)
			}()
			select {
			case r := <-out:
				if r != nil {
					t.Fatalf("%s(nil) panicked: %v", tc.name, r)
				}
				t.Fatalf("%s(nil) returned unexpectedly", tc.name)
			case <-time.After(150 * time.Millisecond):
			}
		})
	}
}
