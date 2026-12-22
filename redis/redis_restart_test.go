package redis

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oekit/timertask"
)

// TestRedisBackend_SecondStart_ErrBackendStopped 钉住 #124：Start 返回后
// stopChan 永久关闭且不重建，旧实现的二次 Start 是静默哑火——新拉起的消费
// goroutine 立刻命中已关闭的 stopChan 全部退出，Start 却阻塞在新的 ctx 上
// 看起来健康，本实例消费吞吐静默归零（多实例下任务由别的实例兜住、单实例
// 下等于停摆，且无任何信号）。修复后实例一次性：二次 Start 与停机后的 Send
// 都显式返回 timertask.ErrBackendStopped。
func TestRedisBackend_SecondStart_ErrBackendStopped(t *testing.T) {
	b, _ := newTestRedisBackend(t)
	ran := make(chan struct{}, 1)
	b.handler = func(ctx context.Context, task *timertask.Task) error {
		signalChan(ran)
		return nil
	}

	// 正对照：第一段 ctx 里任务正常执行
	ctx1, cancel1 := context.WithCancel(context.Background())
	startErr1 := make(chan error, 1)
	go func() { startErr1 <- b.Start(ctx1) }()
	if err := b.Send(context.Background(), &timertask.Task{ID: "c1", EndTime: time.Now().Unix()}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("handler 未执行（正对照失败）")
	}
	cancel1()
	select {
	case <-startErr1:
	case <-time.After(2 * time.Second):
		t.Fatal("Start(ctx1) 未返回")
	}

	// 停机后 Send 必须报错：实例的消费循环已退出，继续投递只会制造
	// 「写入成功、本实例零消费」的错觉
	if err := b.Send(context.Background(), &timertask.Task{ID: "after-stop", EndTime: time.Now().Unix()}); !errors.Is(err, timertask.ErrBackendStopped) {
		t.Fatalf("停机后 Send = %v, want ErrBackendStopped", err)
	}

	// 二次 Start 必须立刻明确失败，而不是拉起一组永不消费的僵尸 goroutine
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	startErr2 := make(chan error, 1)
	go func() { startErr2 <- b.Start(ctx2) }()
	select {
	case err := <-startErr2:
		if !errors.Is(err, timertask.ErrBackendStopped) {
			t.Fatalf("二次 Start = %v, want ErrBackendStopped", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("二次 Start 未返回：僵尸形态（本实例消费吞吐静默归零，#124）")
	}
}

// TestRedisBackend_SendRejectedDuringShutdownWindow 钉住 #深挖：Start 收到
// 停机信号后消费循环已退出，但排水/回灌窗口内 Send 仍只检查 st.stopped
// （Start 返回后才置位）会返回 nil 并把任务写进无人消费的 Redis 队列。
// 修复：stopping 与 close(stopChan) 同一临界段登记，窗口内 Send 立即
// ErrBackendStopped。
func TestRedisBackend_SendRejectedDuringShutdownWindow(t *testing.T) {
	b, _ := newTestRedisBackend(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	b.handler = func(ctx context.Context, task *timertask.Task) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release // 卡住 in-flight worker，把 Start 停在排水窗口内
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	startErr := make(chan error, 1)
	go func() { startErr <- b.Start(ctx) }()
	defer func() {
		close(release)
		select {
		case <-startErr:
		case <-time.After(5 * time.Second):
			t.Error("Start did not return after shutdown")
		}
	}()

	if err := b.Send(context.Background(), &timertask.Task{ID: "redis-inflight", EndTime: time.Now().Unix() - 1}); err != nil {
		t.Fatalf("Send(inflight): %v", err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not entered (positive control failed)")
	}

	cancel()
	select {
	case <-b.stopChan:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown window not entered (stopChan not closed)")
	}

	if err := b.Send(context.Background(), &timertask.Task{ID: "redis-late", EndTime: time.Now().Unix()}); !errors.Is(err, timertask.ErrBackendStopped) {
		t.Fatalf("Send during shutdown window = %v, want ErrBackendStopped (#292 假成功会永久丢任务)", err)
	}
}
