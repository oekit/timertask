//go:build integration

package redis

// 真实 Redis 集成测试（build tag integration）。
//
// 本模块的 16 个测试文件全部跑 miniredis（gopher-lua 模拟 EVAL），但生产
// 路径上的 4 个 Lua 脚本——
//
//	redis.go:79           deleteScript          at-most-once 原子 claim/删除
//	redis_reliable.go:50  claimLeaseScript      at-least-once 租约领取（跨两个 ZSet）
//	redis_reliable.go:80  requeueLeaseScript    租约到期/停机回投（先回投再摘租约）
//	redis_reliable.go:109 deadLetterAckScript   死信写入 + 裁剪 + 摘租约
//
// 的服务端语义只有真实 redis-server 能给最终裁决：Lua 5.1 的 tonumber/比较、
// EVAL 的原子执行（并发 EVAL 同一 member 只有一个赢家）、脚本内 redis.call
// 出错即中止后续命令（半失败腿不丢任务）、ZADD XX 不复活已 Ack 租约、以及
// 秒级 score 边界上的可见性超时。miniredis 在上游把 Lua `<=` 当 `<` 解析
// （见 TestDeleteScript_ReproAndFix 注释），无法钉住这些契约。
//
// 运行：
//
//	docker run -d --name tt-redis -p 16380:6379 redis:7-alpine
//	cd redis && REDIS_ADDR=127.0.0.1:16380 GOWORK=off go test -tags=integration ./... -count=1 -v
//
// REDIS_ADDR 缺省 127.0.0.1:6379（CI service 形态）；连接失败整组 Skip，
// 无 Redis 环境下本文件不改变包 PASS 结论。本模块只有一个包，集成测试固定
// 使用 DB 0，并在每个测试开头 FlushDB（根模块无真实 Redis 集成测试，不存在
// 跨包并行共享实例的问题）。

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// realRedisDB 是本模块集成测试使用的 DB 序号：模块只有一个包，DB 0 即可；
// 每个测试开头 FlushDB 隔离。
const realRedisDB = 0

// dialRealRedis 连接真实 Redis；不可达时整组 Skip。
func dialRealRedis(t *testing.T) *goredis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	client := goredis.NewClient(&goredis.Options{
		Addr:         addr,
		DB:           realRedisDB,
		DialTimeout:  time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRetries:   -1, // 集成测试要看到真实错误，不自动重试
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Skipf("integration: redis 不可用（REDIS_ADDR=%s）: %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// newRealRedisClient 返回已 FlushDB 的真实 Redis 客户端（每个测试开头调用）。
func newRealRedisClient(t *testing.T) *goredis.Client {
	t.Helper()
	client := dialRealRedis(t)
	if err := client.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("integration: FlushDB(db=%d): %v", realRedisDB, err)
	}
	return client
}

// newRealRedisBackend 构造后端并把全部分片钉给本实例——集成测试不跑心跳/
// 分配循环，消费路径必须确定性覆盖每个分片（与仓内 miniredis 测试同法）。
func newRealRedisBackend(t *testing.T, client goredis.UniversalClient, buzType string, handler timertask.Handler, opts ...timertask.TimerTaskOption) *RedisBackend {
	t.Helper()
	if handler == nil {
		handler = func(context.Context, *timertask.Task) error { return nil }
	}
	b := NewRedisBackend(buzType, client, handler, opts...)
	assignAllShards(b)
	return b
}

// assignAllShards 把全部分片划给 b（测试内部面，等价单实例独占场景）。
func assignAllShards(b *RedisBackend) {
	b.shardManager.mu.Lock()
	defer b.shardManager.mu.Unlock()
	b.shardManager.myShards = make([]int, b.buckets)
	for i := range b.buckets {
		b.shardManager.myShards[i] = i
	}
}

// drainClaims 取走本地队列里全部已 claim 任务（consumeRemoteOnce 已同步返回，
// 不存在并发生产者）。
func drainClaims(b *RedisBackend) []*claim {
	var out []*claim
	for {
		select {
		case c := <-b.localQueue:
			out = append(out, c)
		default:
			return out
		}
	}
}

func zcardOf(t *testing.T, client goredis.UniversalClient, key string) int64 {
	t.Helper()
	n, err := client.ZCard(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("ZCARD %s: %v", key, err)
	}
	return n
}

func zscoreOf(t *testing.T, client goredis.UniversalClient, key, member string) float64 {
	t.Helper()
	s, err := client.ZScore(context.Background(), key, member).Result()
	if err != nil {
		t.Fatalf("ZSCORE %s %q: %v", key, member, err)
	}
	return s
}

func zmembersOf(t *testing.T, client goredis.UniversalClient, key string) []string {
	t.Helper()
	members, err := client.ZRange(context.Background(), key, 0, -1).Result()
	if err != nil {
		t.Fatalf("ZRANGE %s: %v", key, err)
	}
	return members
}

func hgetIntOf(t *testing.T, client goredis.UniversalClient, key, field string) int64 {
	t.Helper()
	n, err := client.HGet(context.Background(), key, field).Int64()
	if err != nil {
		t.Fatalf("HGET %s %q: %v", key, field, err)
	}
	return n
}

// waitFor 轮询 cond 直到成立或超时。真实 Redis 的秒级租约只能等墙钟，
// 20ms 轮询远小于一个秒边界。
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待超时（%s）：%s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fixedClock 是固定时刻的只读时钟（集成测试用它把「现在」拨到任意时刻，
// 验证 score 边界而不真睡）。与 miniredis 测试的 syncClock 区分：本类型
// 不推进，只用于一次性判定。
type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

// addScanBarrier 在 client 的**首个**目标分片 ZRangeByScore 返回后与对端
// 会合：两个消费者必须都拿到同一批候选 member 才继续 EVAL。没有这道栅栏时，
// 一方可能先跑完整个批次，测试就在「零竞争」下平凡通过；有了它，下面的
// 「每个任务只被领取一次」才是对服务端 EVAL 原子性的真实裁决。
func addScanBarrier(client *goredis.Client, key string, self, peer chan struct{}) {
	var once sync.Once
	client.AddHook(&redisCmdHook{
		after: func(cmd goredis.Cmder, err error) {
			if err != nil || cmd.Name() != "zrangebyscore" {
				return
			}
			args := cmd.Args()
			if len(args) < 2 || args[1] != key {
				return
			}
			once.Do(func() {
				close(self)
				<-peer
			})
		},
	})
}

// concurrentlyConsume 让多个消费者在同一栅栏后并发执行 rounds 轮
// consumeRemoteOnce——尽可能制造「同一 member 同时被两个消费者扫描到」的
// 真实并发窗口，验证 EVAL 的服务端原子性。
func concurrentlyConsume(consumers []*RedisBackend, rounds int) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, b := range consumers {
		wg.Add(1)
		go func(b *RedisBackend) {
			defer wg.Done()
			<-start
			for range rounds {
				b.consumeRemoteOnce(context.Background())
			}
		}(b)
	}
	close(start)
	wg.Wait()
}

// TestRealRedis_SendConsume_AtomicPayloadAndShardKey 走真实 EVAL 的基础
// 入队/出队：Send（ZADD）→ consumeRemoteOnce（ZRangeByScore + deleteScript
// EVAL）→ 本地 claim。
//
// 真实 Redis 才验得了的点：
//   - deleteScript 的 ARGV[1] 必须与 ZSet member **逐字节一致**才会删除成功：
//     载荷含中文/引号/换行/制表符时，EVAL 参数编码链（RESP bulk string →
//     Lua string）保持二进制安全；
//   - 同拍重发 = 同 member = ZADD 更新 score 而非新增条目（单条不双跑）；
//   - 原子删除保证二次扫描不双发（at-most-once 不写租约集）。
func TestRealRedis_SendConsume_AtomicPayloadAndShardKey(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()
	b := newRealRedisBackend(t, client, "it-basic", nil,
		timertask.WithBuckets(4),
		timertask.WithWorkers(1),
	)

	task := &timertask.Task{
		ID:      "it-basic-1",
		EndTime: time.Now().Unix() - 1,
		Action:  "mail.send",
		Param:   "{\"msg\":\"任务 ✓ \\\"quoted\\\"\",\"n\":42}",
		Extra:   "line1\nline2\ttab",
	}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}

	key := b.taskKey(task.ID)
	if !strings.HasPrefix(key, "{timertask.it-basic}.shard.") {
		t.Fatalf("任务 key 不符合分片键空间: %q", key)
	}
	if got := zcardOf(t, client, key); got != 1 {
		t.Fatalf("Send 后分片 ZSet = %d 条, want 1", got)
	}

	// 同拍重发：canonical member 字节一致 ⇒ 真实 ZADD 更新 score，不新增条目。
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("重复 Send: %v", err)
	}
	if got := zcardOf(t, client, key); got != 1 {
		t.Fatalf("同拍重发后分片 ZSet = %d 条, want 1（#75 同 member 去重）", got)
	}

	members := zmembersOf(t, client, key)
	if len(members) != 1 {
		t.Fatalf("分片 ZSet members = %d, want 1", len(members))
	}
	member := members[0]
	stored := b.parseTask(member)
	if stored == nil {
		t.Fatalf("member 无法解析: %q", member)
	}
	if stored.ID != task.ID || stored.EndTime != task.EndTime {
		t.Fatalf("member 任务身份漂移: ID=%q EndTime=%d", stored.ID, stored.EndTime)
	}
	if stored.CreateTime != stored.EndTime {
		t.Fatalf("canonical member CreateTime=%d, want EndTime=%d（#75）", stored.CreateTime, stored.EndTime)
	}
	if stored.RetryCount != 0 {
		t.Fatalf("canonical member RetryCount=%d, want 0（#188）", stored.RetryCount)
	}
	if stored.MaxRetry != 3 {
		t.Fatalf("member MaxRetry=%d, want 3（后端默认重试次数补齐落在入队副本）", stored.MaxRetry)
	}
	if stored.Param != task.Param || stored.Extra != task.Extra {
		t.Fatalf("载荷经真实 RESP/EVAL 往返后损坏: Param=%q Extra=%q", stored.Param, stored.Extra)
	}

	// 真实 EVAL 消费：deleteScript 的 ARGV 与 member 逐字节不符时 ZREM 不命中，
	// claim 会静默失败——这里成功即证明二进制安全 + tonumber 比较都成立。
	b.consumeRemoteOnce(ctx)
	claims := drainClaims(b)
	if len(claims) != 1 {
		t.Fatalf("consumeRemoteOnce 领取 %d 条, want 1", len(claims))
	}
	c := claims[0]
	if c.member != member {
		t.Fatalf("claim member 与 ZSet 原始字节不一致（EVAL 参数编码链损坏）:\n got=%q\nwant=%q", c.member, member)
	}
	if c.task.Param != task.Param || c.task.Extra != task.Extra {
		t.Fatalf("claim 载荷损坏: Param=%q Extra=%q", c.task.Param, c.task.Extra)
	}
	if pending, err := b.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("claim 后 PendingCount=%d err=%v, want 0", pending, err)
	}

	// 二次扫描不得双发。
	b.consumeRemoteOnce(ctx)
	if got := drainClaims(b); len(got) != 0 {
		t.Fatalf("二次消费又领到 %d 条（原子删除失效）", len(got))
	}
	// at-most-once 不写租约集。
	if got := zcardOf(t, client, b.processingKey()); got != 0 {
		t.Fatalf("at-most-once 不应写 processing 租约集, zcard=%d", got)
	}
}

// TestRealRedis_DeleteScript_TonumberSemantics 直接对真实 Redis 跑
// deleteScript（redis.go:79），钉住 Lua 5.1 的两个坑：
//
//   - `zscore` 返回 bulk string，ARGV 也是 string；不显式 tonumber 时 Lua 5.1
//     比较的是**字典序**——9 位 score（999999998）与 10 位 now（999999999）
//     数值上已到期，字典序却判定「未到期」，任务永不 claim（饿死 shard）。
//     miniredis 把 `<=` 当 `<` 解析（上游 bug），这个契约只有真实 Redis 能钉住。
//   - 边界语义是 `score <= now`：score == now 必须删除。
func TestRealRedis_DeleteScript_TonumberSemantics(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()
	const key = "{timertask.it-tonumber}.shard.0"

	cases := []struct {
		name  string
		score float64
		now   int64
		want  int64
	}{
		{"score == now（边界含等号）", 999999999, 999999999, 1},
		{"9 位 score / 10 位 now（字典序会误判为未到期）", 999999998, 999999999, 1},
		{"score > now（未到期不删）", 1000000000, 999999999, 0},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			member := fmt.Sprintf(`{"task_id":"wide-%d","end_time":%d,"create_time":%d,"retry_count":0,"max_retry":0}`,
				i, int64(tc.score), int64(tc.score))
			if err := client.Del(ctx, key).Err(); err != nil {
				t.Fatalf("DEL %s: %v", key, err)
			}
			if err := client.ZAdd(ctx, key, goredis.Z{Score: tc.score, Member: member}).Err(); err != nil {
				t.Fatalf("ZADD: %v", err)
			}

			got, err := deleteScript.Run(ctx, client, []string{key}, member, tc.now).Int64()
			if err != nil {
				t.Fatalf("deleteScript: %v", err)
			}
			if got != tc.want {
				t.Fatalf("deleteScript = %d, want %d", got, tc.want)
			}
			wantLeft := int64(0)
			if tc.want == 0 {
				wantLeft = 1
			}
			if left := zcardOf(t, client, key); left != wantLeft {
				t.Fatalf("脚本执行后残留 %d 条, want %d", left, wantLeft)
			}
		})
	}
}

// TestRealRedis_ConcurrentConsume_AtMostOnce_NoDoubleClaim 钉住 deleteScript
// 的并发原子性：两个消费者（两个独立连接/两个后端实例）同时扫描到同一批
// 到期任务并发 EVAL，每个任务只能有一个消费者领取成功——真实 Redis 单线程
// 执行脚本 + `zscore <= now` 条件共同保证，miniredis 的单线程模拟无法等价
// 复现连接级并发窗口。
func TestRealRedis_ConcurrentConsume_AtMostOnce_NoDoubleClaim(t *testing.T) {
	const buzType = "it-conc-amo"
	clientA := newRealRedisClient(t)
	clientB := dialRealRedis(t)
	ctx := context.Background()
	bA := newRealRedisBackend(t, clientA, buzType, nil, timertask.WithBuckets(8), timertask.WithWorkers(1))
	bB := newRealRedisBackend(t, clientB, buzType, nil, timertask.WithBuckets(8), timertask.WithWorkers(1))

	const total = 100
	now := time.Now().Unix()
	for i := range total {
		task := &timertask.Task{
			ID:      fmt.Sprintf("it-conc-amo-%03d", i),
			EndTime: now - 1,
			Action:  "noop",
		}
		if err := bA.Send(ctx, task); err != nil {
			t.Fatalf("Send %s: %v", task.ID, err)
		}
	}

	// 两个消费者在 shard 0 的首次扫描后对齐，保证随后对同一批 member 并发 EVAL。
	scannedA, scannedB := make(chan struct{}), make(chan struct{})
	addScanBarrier(clientA, bA.shardKey(0), scannedA, scannedB)
	addScanBarrier(clientB, bB.shardKey(0), scannedB, scannedA)

	concurrentlyConsume([]*RedisBackend{bA, bB}, 8)

	seen := make(map[string]int, total)
	for _, b := range []*RedisBackend{bA, bB} {
		for _, c := range drainClaims(b) {
			if c == nil || c.task == nil {
				t.Fatal("本地队列出现空 claim")
			}
			seen[c.task.ID]++
		}
	}
	for i := range total {
		id := fmt.Sprintf("it-conc-amo-%03d", i)
		if seen[id] != 1 {
			t.Fatalf("task %q 被领取 %d 次, want 1（并发 EVAL 双发）", id, seen[id])
		}
	}
	if len(seen) != total {
		t.Fatalf("领取到 %d 个不同任务, want %d", len(seen), total)
	}
	if pending, err := bA.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("并发领取后 PendingCount=%d err=%v, want 0", pending, err)
	}
	if got := zcardOf(t, clientA, bA.processingKey()); got != 0 {
		t.Fatalf("at-most-once 并发领取不应写租约集, zcard=%d", got)
	}
}

// TestRealRedis_ConcurrentConsume_AtLeastOnce_NoDoubleClaim 钉住
// claimLeaseScript（redis_reliable.go:50）的并发原子性：两个消费者并发
// 「分片 ZSet → processing 租约集」搬移，每个 member 只能被一方搬走一次。
// 该脚本跨两个 key，必须同 slot（同名 hash tag `{timertask.<buzType>}`）；
// 真实 Redis 上 EVAL 原子执行保证「读 score + ZREM + ZADD」不可分割——
// 这正是 miniredis 无法等价证明的跨连接并发契约。
func TestRealRedis_ConcurrentConsume_AtLeastOnce_NoDoubleClaim(t *testing.T) {
	const buzType = "it-conc-alo"
	clientA := newRealRedisClient(t)
	clientB := dialRealRedis(t)
	ctx := context.Background()
	bA := newRealRedisBackend(t, clientA, buzType, nil,
		timertask.WithAtLeastOnce(30*time.Second), timertask.WithBuckets(8), timertask.WithWorkers(1))
	bB := newRealRedisBackend(t, clientB, buzType, nil,
		timertask.WithAtLeastOnce(30*time.Second), timertask.WithBuckets(8), timertask.WithWorkers(1))

	const total = 100
	claimStarted := time.Now().Unix()
	for i := range total {
		task := &timertask.Task{
			ID:      fmt.Sprintf("it-conc-alo-%03d", i),
			EndTime: claimStarted - 1,
			Action:  "noop",
		}
		if err := bA.Send(ctx, task); err != nil {
			t.Fatalf("Send %s: %v", task.ID, err)
		}
	}

	// 两个消费者在 shard 0 的首次扫描后对齐，保证随后对同一批 member 并发 EVAL。
	scannedA, scannedB := make(chan struct{}), make(chan struct{})
	addScanBarrier(clientA, bA.shardKey(0), scannedA, scannedB)
	addScanBarrier(clientB, bB.shardKey(0), scannedB, scannedA)

	concurrentlyConsume([]*RedisBackend{bA, bB}, 8)

	seen := make(map[string]int, total)
	var allClaims []*claim
	for _, b := range []*RedisBackend{bA, bB} {
		claims := drainClaims(b)
		for _, c := range claims {
			seen[c.task.ID]++
		}
		allClaims = append(allClaims, claims...)
	}
	for i := range total {
		id := fmt.Sprintf("it-conc-alo-%03d", i)
		if seen[id] != 1 {
			t.Fatalf("task %q 被领取 %d 次, want 1（claimLeaseScript 双发）", id, seen[id])
		}
	}

	// 每个任务恰好一条租约，且 deadline 在真实时钟未来（30s 可见性超时）。
	leased, err := clientA.ZRangeWithScores(ctx, bA.processingKey(), 0, -1).Result()
	if err != nil {
		t.Fatalf("ZRANGE processing: %v", err)
	}
	if len(leased) != total {
		t.Fatalf("processing 租约数 = %d, want %d", len(leased), total)
	}
	seenMembers := make(map[string]struct{}, total)
	for _, zm := range leased {
		member, ok := zm.Member.(string)
		if !ok {
			t.Fatalf("processing member 类型异常: %T", zm.Member)
		}
		if _, dup := seenMembers[member]; dup {
			t.Fatalf("processing 出现重复租约 member: %q", member)
		}
		seenMembers[member] = struct{}{}
		if zm.Score <= float64(claimStarted) {
			t.Fatalf("租约 deadline=%v 不在未来（claimStarted=%d）", zm.Score, claimStarted)
		}
	}
	if len(allClaims) != total {
		t.Fatalf("本地队列 claim 总数 = %d, want %d", len(allClaims), total)
	}

	// Ack 全部租约（成功终态）：processing 清空、retry-count hash 无残留。
	for _, c := range allClaims {
		bA.ackTask(ctx, c.member)
	}
	if got := zcardOf(t, clientA, bA.processingKey()); got != 0 {
		t.Fatalf("Ack 后 processing 残留 %d 条租约", got)
	}
	if n, err := clientA.HLen(ctx, bA.retryCountKey()).Result(); err != nil || n != 0 {
		t.Fatalf("Ack 后 retry-count hash 残留 %d 个字段, err=%v", n, err)
	}
}

// TestRealRedis_LeaseVisibilityTimeout_RedeliveryThenAckStops 在真实 Redis 上
// 走完可靠投递主闭环：
//
//	消费者 A 领取（claimLeaseScript 生成租约）
//	→ 未 Ack，另一消费者的回扫在租约到期前沿不应动它
//	→ 租约到期后回扫（requeueLeaseScript）把任务回投分片
//	→ 消费者 B 领取到同一任务（未 Ack ⇒ 可见性超时后可被另一消费者领到）
//	→ B Ack 后 processing 清空，时间越过一切租约期限也不再重投。
//
// 真实 Redis 才验得了的点：租约 deadline 是**整秒 score**，回扫条件是
// `score <= now`（含边界）；短租补偿把 <2s 的可见性超时抬到 2s 正是为了
// 跨秒边界后仍严格大于 now。这里用真实墙钟等待租约到期，验证秒级边界。
func TestRealRedis_LeaseVisibilityTimeout_RedeliveryThenAckStops(t *testing.T) {
	const buzType = "it-lease"
	clientA := newRealRedisClient(t)
	clientB := dialRealRedis(t)
	ctx := context.Background()
	bA := newRealRedisBackend(t, clientA, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second), timertask.WithBuckets(2), timertask.WithWorkers(1))
	bB := newRealRedisBackend(t, clientB, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second), timertask.WithBuckets(2), timertask.WithWorkers(1))

	start := time.Now().Unix()
	task := &timertask.Task{
		ID:       "it-lease-1",
		EndTime:  start - 1,
		Action:   "charge",
		Param:    `{"order":"A-1"}`,
		MaxRetry: 3,
	}
	if err := bA.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}

	// --- 消费者 A 领取：任务从分片 ZSet 搬进 processing 租约集 ---
	bA.consumeRemoteOnce(ctx)
	claimsA := drainClaims(bA)
	if len(claimsA) != 1 {
		t.Fatalf("A 领取 %d 条, want 1", len(claimsA))
	}
	member := claimsA[0].member
	if got := zcardOf(t, clientA, bA.processingKey()); got != 1 {
		t.Fatalf("领取后 processing = %d 条, want 1", got)
	}
	if pending, err := bA.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("领取后 PendingCount=%d err=%v, want 0", pending, err)
	}
	deadline := zscoreOf(t, clientA, bA.processingKey(), member)
	// 可见性超时 2s（短租补偿后的最小租约）——不是默认 60s，也不短于 2s。
	if int64(deadline) < start+2 || int64(deadline) > start+3 {
		t.Fatalf("租约 deadline=%v 超出 [start+2, start+3]（start=%d，visibilityTimeout=2s）", deadline, start)
	}

	// --- 到期前景确定性断言：clock 拨到 deadline-1 的回扫不得回投 ---
	earlyProbe := newRealRedisBackend(t, clientA, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fixedClock{time.Unix(int64(deadline)-1, 0)}),
		timertask.WithBuckets(2))
	earlyProbe.reapExpiredLeases(ctx)
	if got := zcardOf(t, clientA, earlyProbe.processingKey()); got != 1 {
		t.Fatalf("租约未到期时被回扫摘除，processing=%d, want 1", got)
	}
	if pending, err := earlyProbe.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("租约未到期时被回投，PendingCount=%d err=%v", pending, err)
	}

	// --- 另一消费者在租约到期后回扫：回投回分片 ZSet ---
	waitFor(t, 5*time.Second, "租约到期", func() bool {
		return time.Now().Unix() >= int64(deadline)
	})
	bB.reapExpiredLeases(ctx)
	if pending, err := bB.PendingCount(ctx); err != nil || pending != 1 {
		t.Fatalf("到期回扫后 PendingCount=%d err=%v, want 1（requeueLeaseScript 未回投）", pending, err)
	}
	if got := zcardOf(t, clientB, bB.processingKey()); got != 0 {
		t.Fatalf("到期回扫后 processing=%d 条, want 0（先回投再摘租约）", got)
	}
	if got := hgetIntOf(t, clientB, bB.retryCountKey(), bB.retryCountField(claimsA[0].task)); got != 1 {
		t.Fatalf("租约到期回投计数=%d, want 1", got)
	}

	// --- 消费者 B 领到同一任务（未 Ack ⇒ 可见性超时后另一消费者可领取）---
	bB.consumeRemoteOnce(ctx)
	claimsB := drainClaims(bB)
	if len(claimsB) != 1 {
		t.Fatalf("B 领取 %d 条, want 1", len(claimsB))
	}
	if claimsB[0].member != member {
		t.Fatalf("B 领到的 member 与 A 不一致（member 生命周期内必须字节稳定，#188）:\n got=%q\nwant=%q", claimsB[0].member, member)
	}
	if claimsB[0].task.Param != task.Param {
		t.Fatalf("回投后载荷损坏: %q", claimsB[0].task.Param)
	}
	if got := zcardOf(t, clientB, bB.processingKey()); got != 1 {
		t.Fatalf("B 领取后 processing=%d 条, want 1", got)
	}

	// --- B Ack 后不再重投 ---
	bB.ackTask(ctx, claimsB[0].member)
	if got := zcardOf(t, clientB, bB.processingKey()); got != 0 {
		t.Fatalf("Ack 后 processing 残留 %d 条", got)
	}
	if ok, err := clientB.HExists(ctx, bB.retryCountKey(), bB.retryCountField(claimsB[0].task)).Result(); err != nil || ok {
		t.Fatalf("Ack 后 retry-count 字段应删除: exists=%v err=%v", ok, err)
	}

	// ZADD XX 不得复活已 Ack 的租约（真实 Redis 的 XX 语义；续租迟到的
	// 写不会把任务拉回 processing）。
	if err := clientA.ZAddArgs(ctx, bB.processingKey(), goredis.ZAddArgs{
		XX: true,
		Members: []goredis.Z{{
			Score:  float64(time.Now().Unix() + 60),
			Member: claimsB[0].member,
		}},
	}).Err(); err != nil {
		t.Fatalf("ZADD XX: %v", err)
	}
	if got := zcardOf(t, clientA, bB.processingKey()); got != 0 {
		t.Fatalf("ZADD XX 复活了已 Ack 租约：processing=%d", got)
	}

	// 把「现在」拨到 24h 后：时间越过任何可能的租约期限，回扫/消费都必须
	// 保持空转（任务三处皆无，不会假重投）。
	futureProbe := newRealRedisBackend(t, clientA, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fixedClock{time.Now().Add(24 * time.Hour)}),
		timertask.WithBuckets(2))
	futureProbe.reapExpiredLeases(ctx)
	futureProbe.consumeRemoteOnce(ctx)
	if pending, err := futureProbe.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("Ack 后未来时钟回扫出现待处理任务: pending=%d err=%v", pending, err)
	}
	if got := zcardOf(t, clientA, futureProbe.processingKey()); got != 0 {
		t.Fatalf("Ack 后未来时钟回扫出现租约: processing=%d", got)
	}
	if got := zcardOf(t, clientA, fmt.Sprintf(deadLetterKey, buzType)); got != 0 {
		t.Fatalf("正常 Ack 的任务不应进死信: dead=%d", got)
	}
	if got := drainClaims(futureProbe); len(got) != 0 {
		t.Fatalf("Ack 后未来时钟消费又领到 %d 条", len(got))
	}
}

// TestRealRedis_LeaseExhaustion_DeadLetter 钉住 deadLetterAckScript
// （redis_reliable.go:109）在真实 Redis 上的原子「死信 + 裁剪 + 摘租约」：
// 租约连续到期回投直到累计次数超过 MaxRetry，任务必须进持久死信 ZSet，
// processing 清空、retry-count hash 字段清理，且不再被回扫重复处理。
//
// 用注入假时钟推进租约（API 有 WithClock），不真睡；每次领取/回投都走真实
// 的 claimLeaseScript / requeueLeaseScript / deadLetterAckScript。
func TestRealRedis_LeaseExhaustion_DeadLetter(t *testing.T) {
	const buzType = "it-dead"
	client := newRealRedisClient(t)
	ctx := context.Background()
	base := time.Unix(1700000000, 0)
	fake := newSyncClock(base)
	var failures atomic.Int32
	b := newRealRedisBackend(t, client, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fake),
		timertask.WithOnFailure(func(*timertask.Task, error) { failures.Add(1) }),
		timertask.WithBuckets(2),
	)

	task := &timertask.Task{ID: "it-dead-1", EndTime: base.Unix() - 1, MaxRetry: 1}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}
	retryField := b.retryCountField(task)

	// --- 第 1 次投递 ---
	b.consumeRemoteOnce(ctx)
	first := drainClaims(b)
	if len(first) != 1 {
		t.Fatalf("第 1 次领取 %d 条, want 1", len(first))
	}
	member := first[0].member

	// 租约到期：累计回投次数 1 <= MaxRetry 1 ⇒ 回投，不进死信。
	fake.Advance(3 * time.Second)
	b.reapExpiredLeases(ctx)
	if pending, err := b.PendingCount(ctx); err != nil || pending != 1 {
		t.Fatalf("第 1 次租约到期后 PendingCount=%d err=%v, want 1", pending, err)
	}
	if got := zcardOf(t, client, b.processingKey()); got != 0 {
		t.Fatalf("回投后 processing=%d 条, want 0", got)
	}
	if got := hgetIntOf(t, client, b.retryCountKey(), retryField); got != 1 {
		t.Fatalf("第 1 次回投后计数=%d, want 1", got)
	}
	if got := zcardOf(t, client, fmt.Sprintf(deadLetterKey, buzType)); got != 0 {
		t.Fatalf("未耗尽就进了死信: dead=%d", got)
	}

	// --- 第 2 次投递（member 必须与第 1 次字节一致）---
	b.consumeRemoteOnce(ctx)
	second := drainClaims(b)
	if len(second) != 1 {
		t.Fatalf("第 2 次领取 %d 条, want 1", len(second))
	}
	if second[0].member != member {
		t.Fatalf("回投 member 与 Send/首次 claim 不一致（#188 字节稳定被破坏）:\n got=%q\nwant=%q", second[0].member, member)
	}

	// 再次到期：累计次数 2 > MaxRetry 1 ⇒ 死信 + 摘租约（同一 EVAL 原子面）。
	fake.Advance(3 * time.Second)
	b.reapExpiredLeases(ctx)
	if pending, err := b.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("耗尽后仍有待处理任务: pending=%d err=%v", pending, err)
	}
	if got := zcardOf(t, client, b.processingKey()); got != 0 {
		t.Fatalf("耗尽后 processing 残留 %d 条租约", got)
	}
	deadMembers := zmembersOf(t, client, fmt.Sprintf(deadLetterKey, buzType))
	if len(deadMembers) != 1 {
		t.Fatalf("死信 ZSet = %d 条, want 1", len(deadMembers))
	}
	deadTask := b.parseTask(deadMembers[0])
	if deadTask == nil {
		t.Fatalf("死信条目无法解析: %q", deadMembers[0])
	}
	if deadTask.ID != task.ID || deadTask.RetryCount != 2 {
		t.Fatalf("死信条目 ID=%q RetryCount=%d, want %q / 2（#189 死信不得少报）", deadTask.ID, deadTask.RetryCount, task.ID)
	}
	if ok, err := client.HExists(ctx, b.retryCountKey(), retryField).Result(); err != nil || ok {
		t.Fatalf("死信收口后 retry-count 字段应删除: exists=%v err=%v", ok, err)
	}
	if got := failures.Load(); got != 1 {
		t.Fatalf("onFailure 触发 %d 次, want 1（确认进死信后恰好一次）", got)
	}

	// 再推进一个周期：终态幂等，不重复死信/回投。
	fake.Advance(time.Hour)
	b.reapExpiredLeases(ctx)
	if got := zcardOf(t, client, fmt.Sprintf(deadLetterKey, buzType)); got != 1 {
		t.Fatalf("终态重复死信: dead=%d, want 1", got)
	}
	if got := failures.Load(); got != 1 {
		t.Fatalf("终态重复触发 onFailure: %d", got)
	}
}

// TestRealRedis_LeaseRenewal_KeepsLeaseAlive 钉住 renewLoop 在真实 Redis 上
// 的续租语义：handler 执行期间 ZADD XX 把 processing 的 deadline 持续推高，
// 回扫不得把活跃租约误判为过期重投；停止续租后租约按 deadline 正常过期回投。
//
// 用注入假时钟推进「租约时间」，续租循环的 ticker 仍是真实节奏（最多等一个
// interval，约 666ms），无需真睡整个可见性超时窗口。
func TestRealRedis_LeaseRenewal_KeepsLeaseAlive(t *testing.T) {
	const buzType = "it-renew"
	client := newRealRedisClient(t)
	ctx := context.Background()
	base := time.Unix(1700000000, 0)
	fake := newSyncClock(base)
	b := newRealRedisBackend(t, client, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fake),
		timertask.WithBuckets(2),
	)

	task := &timertask.Task{ID: "it-renew-1", EndTime: base.Unix() - 1, MaxRetry: 5}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}
	b.consumeRemoteOnce(ctx)
	claims := drainClaims(b)
	if len(claims) != 1 {
		t.Fatalf("领取 %d 条, want 1", len(claims))
	}
	member := claims[0].member
	initial := zscoreOf(t, client, b.processingKey(), member)
	if int64(initial) != base.Unix()+2 {
		t.Fatalf("初始租约 deadline=%v, want %d（now+2s 短租补偿）", initial, base.Unix()+2)
	}

	// 启动续租（模拟 handler 执行期间的后台续租）。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		b.renewLoop(ctx, member, stop)
	}()

	// 假时钟前进 1s，等续租把 deadline 推到 T+3（initial 之上）。
	fake.Advance(time.Second)
	waitFor(t, 5*time.Second, "续租推高租约 deadline", func() bool {
		s, err := client.ZScore(ctx, b.processingKey(), member).Result()
		return err == nil && s > initial
	})

	// 假时钟拨到初始 deadline（此时若无续租必然过期）：回扫不得回投。
	fake.Advance(time.Second)
	b.reapExpiredLeases(ctx)
	if pending, err := b.PendingCount(ctx); err != nil || pending != 0 {
		t.Fatalf("活跃租约被回扫重投: pending=%d err=%v", pending, err)
	}
	if got := zcardOf(t, client, b.processingKey()); got != 1 {
		t.Fatalf("续租期间租约应保留，processing=%d, want 1", got)
	}

	// 停止续租：租约按最后一次续租的 deadline 正常过期 → 回投分片。
	close(stop)
	wg.Wait()
	last := zscoreOf(t, client, b.processingKey(), member)
	fake.Advance(time.Duration(int64(last)-fake.Now().Unix()+1) * time.Second)
	b.reapExpiredLeases(ctx)
	if pending, err := b.PendingCount(ctx); err != nil || pending != 1 {
		t.Fatalf("停止续租后未按 deadline 回投: pending=%d err=%v", pending, err)
	}
	if got := zcardOf(t, client, b.processingKey()); got != 0 {
		t.Fatalf("停止续租后 processing 残留 %d 条", got)
	}
}

// TestRealRedis_RequeueLeaseScript_WrongTypeKeepsLease 钉住 requeueLeaseScript
// （redis_reliable.go:80）的半失败腿：脚本内 ZADD 回投失败（这里把分片 key
// 污染成 string ⇒ WRONGTYPE）时，后续 ZREM 摘租约**不执行**，租约保留、
// 任务不丢；恢复后下轮回扫收敛回投。这是 #157 的核心契约，依赖真实 Redis
// 「redis.call 出错即中止脚本」的语义——miniredis 对脚本错误的处理路径
// 不保证与真实平台一致。
func TestRealRedis_RequeueLeaseScript_WrongTypeKeepsLease(t *testing.T) {
	const buzType = "it-half-requeue"
	client := newRealRedisClient(t)
	ctx := context.Background()
	base := time.Unix(1700000500, 0)
	fake := newSyncClock(base)
	b := newRealRedisBackend(t, client, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithClock(fake),
		timertask.WithBuckets(2),
	)

	task := &timertask.Task{ID: "it-half-1", EndTime: base.Unix() - 1, MaxRetry: 5}
	if err := b.Send(ctx, task); err != nil {
		t.Fatalf("Send: %v", err)
	}
	shardKey := b.taskKey(task.ID)
	member := zmembersOf(t, client, shardKey)[0]
	// 直接 claim（等价 worker 领取后进程崩溃、未 Ack）。
	ok, err := b.claimTaskWithLease(ctx, shardKey, member, base.Unix())
	if err != nil || !ok {
		t.Fatalf("claimTaskWithLease: ok=%v err=%v", ok, err)
	}

	// 污染分片 key：回投 ZADD 撞 WRONGTYPE，脚本中止（ZREM 不执行）。
	if setErr := client.Set(ctx, shardKey, "poison", 0).Err(); setErr != nil {
		t.Fatalf("pollute shard key: %v", setErr)
	}
	fake.Advance(3 * time.Second)
	b.reapExpiredLeases(ctx)

	// 租约必须保留（否则任务从分片与 processing 双双消失 = 永久丢失）。
	if _, zerr := client.ZScore(ctx, b.processingKey(), member).Result(); zerr != nil {
		t.Fatalf("★ 回投失败必须保留租约（#157）: %v", zerr)
	}
	if got := zcardOf(t, client, fmt.Sprintf(deadLetterKey, buzType)); got != 0 {
		t.Fatalf("回投失败不应产生死信: dead=%d", got)
	}

	// 恢复分片 key → 下轮回扫收敛：回投成功 + 摘租约。
	if delErr := client.Del(ctx, shardKey).Err(); delErr != nil {
		t.Fatalf("clear pollution: %v", delErr)
	}
	b.reapExpiredLeases(ctx)
	if pending, perr := b.PendingCount(ctx); perr != nil || pending != 1 {
		t.Fatalf("恢复后回投未收敛: pending=%d err=%v", pending, perr)
	}
	if _, zerr := client.ZScore(ctx, b.processingKey(), member).Result(); zerr == nil {
		t.Fatal("恢复后租约应已摘除")
	}
}

// TestRealRedis_DeadLetterAckScript_WrongTypeKeepsLease 钉住
// deadLetterAckScript（redis_reliable.go:109）的半失败腿：死信 ZADD 失败
// （污染 dead key 为 string）时脚本中止，ZREM 摘租约不执行——租约保留、
// 下轮回扫重试死信写入；恢复后死信 + 摘租约 + retry-count 清理一次收敛。
// 对应 #197「死信写失败不得静默摘租约」在真实服务端的最终裁决。
func TestRealRedis_DeadLetterAckScript_WrongTypeKeepsLease(t *testing.T) {
	const buzType = "it-half-dead"
	client := newRealRedisClient(t)
	ctx := context.Background()
	base := time.Unix(1700001000, 0)
	fake := newSyncClock(base)
	// retryCount=0：member 的 MaxRetry 缺省补 0 ⇒ 首次回扫（计数 1 > 0）即耗尽。
	b := newRealRedisBackend(t, client, buzType, nil,
		timertask.WithAtLeastOnce(2*time.Second),
		timertask.WithRetry(0, 0),
		timertask.WithClock(fake),
		timertask.WithBuckets(2),
	)

	task := &timertask.Task{ID: "it-half-dead-1", EndTime: base.Unix() - 1}
	member, err := b.canonicalMember(task)
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	retryField := b.retryCountField(task)
	// 种一条已过期租约（等价领取后崩溃、超过可见性超时）。
	if zerr := client.ZAdd(ctx, b.processingKey(), goredis.Z{
		Score:  float64(base.Unix() - 10),
		Member: member,
	}).Err(); zerr != nil {
		t.Fatalf("seed lease: %v", zerr)
	}
	// 污染 dead key：死信 ZADD 撞 WRONGTYPE，脚本中止（摘租约不执行）。
	deadKey := fmt.Sprintf(deadLetterKey, buzType)
	if serr := client.Set(ctx, deadKey, "poison", 0).Err(); serr != nil {
		t.Fatalf("pollute dead key: %v", serr)
	}

	b.reapExpiredLeases(ctx)

	// 租约保留、无半写死信（key 仍是污染值）。
	if _, zerr := client.ZScore(ctx, b.processingKey(), member).Result(); zerr != nil {
		t.Fatalf("★ 死信写失败必须保留租约（#197）: %v", zerr)
	}
	if got, gerr := client.Get(ctx, deadKey).Result(); gerr != nil || got != "poison" {
		t.Fatalf("死信写失败不应发生半写: get=%q err=%v", got, gerr)
	}

	// 恢复后回扫收敛：死信 1 条、租约摘除、retry-count 字段清理。
	if delErr := client.Del(ctx, deadKey).Err(); delErr != nil {
		t.Fatalf("clear pollution: %v", delErr)
	}
	b.reapExpiredLeases(ctx)

	deadMembers := zmembersOf(t, client, deadKey)
	if len(deadMembers) != 1 {
		t.Fatalf("恢复后死信 = %d 条, want 1", len(deadMembers))
	}
	deadTask := b.parseTask(deadMembers[0])
	// 第一次死信写失败时计数字段已推进到 1（HIncrBy 先于脚本），恢复后
	// 重新回扫再推进到 2 并成功写死信——计数反映的是回扫尝试次数。
	if deadTask == nil || deadTask.ID != task.ID || deadTask.RetryCount != 2 {
		t.Fatalf("死信条目异常: %+v", deadTask)
	}
	if _, zerr := client.ZScore(ctx, b.processingKey(), member).Result(); zerr == nil {
		t.Fatal("恢复后租约应已摘除")
	}
	if ok, herr := client.HExists(ctx, b.retryCountKey(), retryField).Result(); herr != nil || ok {
		t.Fatalf("死信收口后 retry-count 字段应删除: exists=%v err=%v", ok, herr)
	}
}
