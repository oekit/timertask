package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

const (
	// ⚠️ 键空间（#292）：所有键共用同一个 hash tag `{timertask.<buzType>}`，
	// WithBuckets 只是**单 slot 内的逻辑分片**（锁/扫描/本地队列粒度），
	// 不提供 Redis Cluster 跨节点扩展——同 buzType 的 shard ZSet、processing
	// 租约、retry_count hash、dead 死信、heartbeat 全落同一 slot。
	//
	// 把 hash tag 下沉到分片粒度 `{timertask.<buzType>.shard.N}` 需要
	// processing/retry_count/dead 一并按分片拆分（Lua 原子脚本要求同 slot），
	// 是键空间 breaking 变更：旧键对新版本不可见，升级前必须 flush 旧键。
	// 该变更登记在后续 breaking 窗口，本版本不做静默切换（见包文档）。
	taskKeyPattern = "{timertask.%s}.shard.%d"
	heartbeatKey   = "{timertask.%s}.heartbeat"
	deadLetterKey  = "{timertask.%s}.dead"
	// traceKeyPattern 是 trace 透传槽位的独立 hash（#433）：field = ZSet member
	// 字节（去重身份，TraceID 不参与 member 序列化），value = TraceID。trace 是
	// 引擎/调用方注入的非业务字段，不进去重身份——同拍重发换 trace 仍是同 member。
	traceKeyPattern = "{timertask.%s}.trace"
	// defaultBatch 单次扫描拉取的任务条数上限。
	defaultBatch = 300
	// deadLetterMaxLen 死信 ZSet 保留上限（按失败时间只保留最近 N 条），防止无限增长。
	deadLetterMaxLen = 10000
)

// bestEffortTimeout 是「尽力而为」写（死信写入、租约 Ack）的超时上限。
//
// 这些调用都发生在**失败/收尾路径**上：业务已经结束，若 Redis 是黑洞
// （网络分区而非拒连），无 deadline 的调用会挂到 OS 级 TCP 超时
// （分钟级）⇒ worker goroutine 永不返回 ⇒ worker 池被拖垮、优雅停机卡住。
// 超窗后按 best-effort 语义放弃（只记日志）。
//
// 用 var 而非 const：测试需要把它调小以在毫秒级内复现「黑洞」场景。
var bestEffortTimeout = 5 * time.Second

// requeueShutdownWindow 是三条停机回灌路径（requeuePendingOnShutdown /
// requeueClaimOnShutdown / requeueLeasesOnShutdown）共享的回灌窗口。
//
// 超窗后按 doc 声明的 at-most-once 语义放弃：未回灌的任务/租约交给 Redis
// 侧的回扫（reapExpiredLeases / 下个周期）兜底。
//
// ⚠️ 窗口必须是**真实墙钟约束**（#121）：go-redis 默认丢弃调用方的 ctx
// deadline（Options.ContextTimeoutEnabled 默认 false），裸
// context.WithTimeout 对它是虚构的——所以三条路径的回灌调用都套
// bestEffortRedisTimeout（select + 弃子 goroutine）实现真实限时。
//
// 用 var 而非 const：测试需要把它调小以在毫秒级内复现「黑洞」场景。
var requeueShutdownWindow = 5 * time.Second

// deleteScript Lua 原子删除脚本（原子 claim 消费到的 task）。
//
// 条件: task 实际 score (EndTime) <= ARGV[2] (current scan time) 时删除。
// 之前用 `zscore == ARGV[2]` 是 bug：ARGV[2] 是消费循环的当前秒级时间戳，
// 而 task 的 EndTime 几乎不可能精确相等，导致 deleteScript 永远不返 1，
// task 永远卡在 ZSet 无人消费。
//
// 改为 `<=` 后语义正确：
//   - 当前 scan 拉出的 task，其 EndTime 必然 <= now
//   - 原子删除保证多 worker 并发下只有一方 claim 成功
//
// ⚠️ 必须显式 tonumber（2026-09-06 复审修复）：Lua 5.1 对两个 string 的
// `<=` 是字典序比较，zscore 返回 bulk string、ARGV[2] 也是 string —
// 等长（10 位 epoch）时恰好等价数值比较，但 score 位长不同（如 9 位的
// EndTime=999999999，数值上已到期）时条件恒假:任务永远无法 claim 且
// ZRangeByScore 按 score 升序会让卡死任务占满批次饿死整个 shard。
var deleteScript = goredis.NewScript(`
	local score = redis.call('zscore', KEYS[1], ARGV[1])
	if score and tonumber(score) <= tonumber(ARGV[2]) then
		return redis.call('zrem', KEYS[1], ARGV[1])
	else
		return 0
	end
`)

var log = logx.Delegating("timertask/redis")

// ErrNegativeEndTime 表示提交的任务 EndTime 为负（典型来源 time.Time{} 零值
// 直接取 Unix()）。负 EndTime 的 score 落在消费/回扫扫描区间之外，任务会
// 被接受并计入 PendingCount 却永不执行（静默永久丢失，#432）——Send 构造期
// fail-fast 拒绝（对齐 timertask.ErrEmptyTaskID 的纪律）。
var ErrNegativeEndTime = errors.New("timertask/redis: task EndTime must not be negative")

// RedisBackend 是基于 Redis ZSet 的分布式延迟任务实现。
type RedisBackend struct {
	client     goredis.UniversalClient
	buzType    string
	handler    timertask.Handler
	onFailure  func(*timertask.Task, error)
	buckets    int
	workers    int
	retryCount int
	retryDelay time.Duration

	// trace 透传（timertask#341 / #433）：Send 时提取落独立 trace hash
	// （跨进程持久化，键为 member 字节）、claim 后恢复进 task、processTask 时
	// 回注 handler ctx；trace 不参与 member 去重身份（#433）。
	traceExtractor func(ctx context.Context) string
	traceBridge    func(ctx context.Context, traceID string) context.Context

	// 分片管理
	shardManager *ShardManager

	// 投递语义：timertask.DeliveryAtMostOnce（默认）或 timertask.DeliveryAtLeastOnce（租约+Ack）
	delivery          timertask.DeliveryMode
	visibilityTimeout time.Duration

	// clock 时钟抽象（#152）：到点扫描、租约 deadline、回扫、死信 score 等
	// 任务时间判断单源；nil 取真实时钟。停机限时（bestEffortRedisTimeout /
	// requeueShutdownWindow）是真实墙钟约束，**不**走注入时钟。
	clock timertask.Clock

	// 本地队列：携带原始 ZSet member，可靠模式 Ack 时使用
	localQueue chan *claim
	stopChan   chan struct{}
	stopOnce   sync.Once
	workerWG   sync.WaitGroup // in-flight worker 排空等待(#242)
	// consumeWG 等 consumeRemoteLoop 退出（#292）：停机序必须是
	// close(stopChan) → join 消费者 → 排水 worker → 回灌 localQueue。
	// 此前 Start 只等 workerWG，消费者可能在本轮 claim 已从 ZSet 原子删除后
	// 才走到入队 select（localQueue 与已关闭 stopChan 同时就绪时 Go select
	// 随机选）——回灌排水结束后迟到入队的 claim 留在 localQueue 里无人消费，
	// at-most-once 永久丢任务、at-least-once 白等一个 visibilityTimeout。
	consumeWG sync.WaitGroup
	// reapWG 等租约回扫循环退出（#深挖）：停机回扫只保留 Start 一个入口——
	// drainWorkers 后 join reapWG 再调 requeueLeasesOnShutdown，避免 Start
	// 与 reapLoop 的退出分支并发各跑一遍回扫（旧实现双入口无 join）。
	reapWG sync.WaitGroup
	// ownedMu/ownedLeases 记录本实例 claim 成功、尚未终态（Ack/死信）或回投的
	// at-least-once 在途租约（#456）：member → 最近一次写入 processing 的租约
	// deadline（Unix 秒）。停机 requeueLeasesOnShutdown 据此主动回投「本实例
	// 持有的 in-flight 租约」——旧实现复用按 now 上限的 reapExpiredLeases，
	// 未来 deadline 的租约永远选不中，停机加速回投对 in-flight 是 no-op。
	ownedMu     sync.Mutex
	ownedLeases map[string]int64
	// st 是 Start 的状态机（#124），语义与 LocalBackend 一致，检查面单源
	// timertask.StartState（#262），由 mu 保护：stopChan 关闭后不重建，不做
	// 状态机的话二次 Start 会拉起一组立刻哑火的消费者（本实例消费吞吐静默
	// 归零），Start 却阻塞在新 ctx 上看起来健康。状态机让「第二次 Start」
	// 要么报错、要么（首次）真的开始消费。
	mu sync.Mutex
	st timertask.StartState
}

// claim 是本地队列中的已 claim 任务，member 为 ZSet 原始成员串。
type claim struct {
	task   *timertask.Task
	member string
}

// NewRedisBackend 创建基于 Redis 的延迟任务后端。
//
//   - buzType: 业务类型标识（区分不同业务的任务）
//   - client: Redis 客户端（支持单机和集群）
//   - handler: 任务处理函数
func NewRedisBackend(buzType string, client goredis.UniversalClient, handler timertask.Handler, opts ...timertask.TimerTaskOption) *RedisBackend {
	cfg := timertask.ResolveOptions(opts...)
	b := &RedisBackend{
		client:            client,
		buzType:           buzType,
		handler:           handler,
		onFailure:         cfg.OnFailure,
		buckets:           cfg.Buckets,
		workers:           cfg.Workers,
		retryCount:        cfg.RetryCount,
		retryDelay:        cfg.RetryDelay,
		delivery:          cfg.Delivery,
		visibilityTimeout: cfg.VisibilityTimeout,
		clock:             cfg.Clock,
		traceExtractor:    cfg.TraceExtractor,
		traceBridge:       cfg.TraceBridge,
		localQueue:        make(chan *claim, 100000),
		stopChan:          make(chan struct{}),
	}

	// 创建分片管理器（#260：WithClock 经同一配置面下发到分片面——心跳
	// 时间戳与过期清理阈值与任务时间判断同源走注入时钟）
	b.shardManager = NewShardManager(buzType, client, b.buckets, WithShardClock(cfg.Clock))

	return b
}

// Send 提交一个延迟任务。
// task.EndTime（Unix 秒）决定任务何时被执行。
//
// ZSet member 是任务的**规范化 JSON**：CreateTime 钉为 EndTime（#75）——此前
// member 是 task 的原样序列化，而 Send 缺省给 CreateTime 填 now，同一任务同
// fire_ts 拍两次 Send ⇒ CreateTime 不同 ⇒ member 不同 ⇒ ZSet 两条 ⇒ **双跑**。
// 规范化后「同拍重发 = 同 member」（ZAdd 同 member 更新 score 而非新增条目），
// 去重从调用方纪律（下游被迫钉死 CreateTime=EndTime 换字节一致）下沉为库内
// 不变量。语义副作用：消费侧拿到的 task.CreateTime == task.EndTime——「创建
// 时刻」在 ZSet member 语义里不再存在，需要真创建时刻的调用方自存（业务字段）。
//
// #97：不改写调用方的 Task——CreateTime/MaxRetry 的缺省补齐与 member 规范化
// 都落在内部副本上（Task 全为值字段，浅拷贝即全量拷贝），调用方提交后继续
// 读/复用自己的 Task 结构不会看到字段被引擎改写。
//
// #188：member 里不再携带真实 retry_count（归零写入）——member 必须在任务
// **整个生命周期**内字节稳定，租约到期回投（reapExpiredLeases）才可能与
// Send 产出同一 member，「同拍重发 = 同 member」才能在「任务经历过租约到期」
// 之后继续成立；真实重试计数在 retry-count hash（见 retryCountKey），handler
// 与死信记录看到的是累计值（#189 口径）。
//
// 后端停机后（Start 已返回）返回 timertask.ErrBackendStopped（#124）：实例
// 的消费循环已经退出，继续投递只会制造「写入成功、本实例零消费」的错觉；
// 要继续投递请重建实例或换用存活实例。
//
// EndTime 为负（如 time.Time{} 零值取 Unix()）⇒ 返回 ErrNegativeEndTime
// （#432）：负 score 不在到期扫描区间内，接受它等于静默永久丢失。
//
// trace 透传（#433）：启用 WithTraceExtractor/WithTraceBridge 时 TraceID 不
// 参与 member 去重身份（member 不含 trace_id，trace 存独立 trace hash）——
// 同一 Task 换 trace 重发仍是同 member（ZSet 单条，不双跑）。
func (b *RedisBackend) Send(ctx context.Context, task *timertask.Task) error {
	ctx = contextx.OrBackground(ctx)
	if task.ID == "" {
		return timertask.ErrEmptyTaskID
	}
	// #432：负 EndTime 的 score 不在消费/回扫的扫描区间内（旧实现静默永久
	// 丢失并计入 PendingCount）——构造期直接拒绝，不接收无法消费的任务。
	if task.EndTime < 0 {
		return ErrNegativeEndTime
	}
	b.mu.Lock()
	stopped := b.st.StoppedLocked()
	b.mu.Unlock()
	if stopped {
		return timertask.ErrBackendStopped
	}
	// trace 透传（timertask#341）：调用方 ctx 有 trace 且任务未显式赋值时
	// 提取落任务。
	if task.TraceID == "" && b.traceExtractor != nil {
		c := *task
		c.TraceID = b.traceExtractor(ctx)
		task = &c
	}
	// 规范化 member 单源 canonicalMember（#188）：补 MaxRetry 缺省、钉
	// CreateTime=EndTime（#75）、RetryCount 归零（#188）、trace 不进去重身份
	// （#433，trace 走独立 hash）——Send 与两条回投路径（reapExpiredLeases /
	// requeueClaim）共用同一产出，「同拍重发 = 同 member」自此跨租约周期成立。
	data, err := b.canonicalMember(task)
	if err != nil {
		return err
	}

	key := b.taskKey(task.ID)
	_, err = b.client.ZAdd(ctx, key, goredis.Z{
		Score:  float64(task.EndTime),
		Member: data,
	}).Result()
	if err != nil {
		return pkgerrors.Wrapf(err, "timertask: ZADD %s", key)
	}
	// #433：trace 持久化与去重身份解耦——member 不含 trace_id，trace 落独立
	// hash（field=member 字节），claim 时按 member 恢复。
	if b.traceExternalized() && task.TraceID != "" {
		if err := b.client.HSet(ctx, b.traceKey(), data, task.TraceID).Err(); err != nil {
			return pkgerrors.Wrapf(err, "timertask: HSET %s", b.traceKey())
		}
	}
	log.Info("task scheduled", "taskID", task.ID, "endTime", task.EndTime)
	return nil
}

// Remove 撤销一个已提交、**尚未触发**的延迟任务（#75）。
// 返回实际撤销的条数（0 = 无匹配的待触发条目，幂等可重入）。
//
// 实现按 (taskID → 分片 key，fireTS → score 精确窗口) 扫描：member 是任务全量
// JSON（含业务字段），调用方只有 (ID, fireTS) 无法逐字节重建 member，故用
// 「score 精确窗口（ZRangeByScore min=max）+ 解析比对 task_id」定位后 ZRem——
// 窗口内条目数 = 该分片同一秒到期的任务数，量级可忽略。
//
// 语义边界：
//   - 只覆盖「尚未被消费扫描 claim」的条目；已 claim / 本地队列 / 重试中 / 已进
//     死信的任务不受影响（撤销要赶在 fireTS 之前——窗口期语义即本 API 的存在理由）；
//   - 与消费扫描竞态（fireTS ± 扫描周期）：先到者得——Remove 赢 = 任务不触发；
//     claim 赢 = 正常触发（返回 0）；
//   - 历史格式 member（旧版全量 JSON、CreateTime≠EndTime）解析不受影响，
//     一样按 ID 匹配可撤销。
func (b *RedisBackend) Remove(ctx context.Context, taskID string, endTS int64) (int64, error) {
	ctx = contextx.OrBackground(ctx)
	if taskID == "" {
		return 0, timertask.ErrEmptyTaskID
	}
	key := b.taskKey(taskID)
	members, err := b.client.ZRangeByScore(ctx, key, &goredis.ZRangeBy{
		Min: strconv.FormatInt(endTS, 10),
		Max: strconv.FormatInt(endTS, 10),
	}).Result()
	if err != nil {
		return 0, pkgerrors.Wrapf(err, "timertask: ZRANGEBYSCORE %s", key)
	}
	var removed int64
	for _, m := range members {
		t := b.parseTask(m)
		if t == nil || t.ID != taskID {
			continue
		}
		n, err := b.client.ZRem(ctx, key, m).Result()
		if err != nil {
			return removed, pkgerrors.Wrapf(err, "timertask: ZREM %s", key)
		}
		if n > 0 {
			b.hdelTrace(ctx, m)
		}
		removed += n
	}
	if removed > 0 {
		log.Info("task removed", "taskID", taskID, "endTime", endTS, "removed", removed)
	}
	return removed, nil
}

// Start 启动任务消费（阻塞）。
// ctx 取消时所有 goroutine 退出。
//
// 实例一次性（#124）：Start 返回后实例进入停机态——再次调用返回
// timertask.ErrBackendStopped（首个 Start 尚未返回时的并发重复调用返回
// already started 错误），不会像旧实现那样拉起一组因 stopChan 已关闭而
// 立刻退出的哑火 goroutine。需要重启任务消费请重建实例。
func (b *RedisBackend) Start(ctx context.Context) error {
	ctx = contextx.OrBackground(ctx)
	// #124 状态机：入口先做状态检查并登记 started（三态检查单源
	// timertask.StartState.BeginStartLocked，#262）。检查必须在拉起 goroutine
	// 之前，否则二次调用同样会拉起一组必然哑火的消费者。
	b.mu.Lock()
	if err := b.st.BeginStartLocked(); err != nil {
		// already-started 哨兵单源（#169）：根包导出的 timertask.ErrBackendAlreadyStarted。
		b.mu.Unlock()
		return err
	}
	b.mu.Unlock()

	// 启动心跳
	async.GoSafe(func() { b.shardManager.StartHeartbeat(ctx) })

	// 启动分片分配
	async.GoSafe(func() { b.shardManager.StartAssign(ctx) })

	// 启动远程队列消费
	b.consumeWG.Add(1)
	async.GoSafe(func() {
		defer b.consumeWG.Done()
		b.consumeRemoteLoop(ctx)
	})

	// at-least-once：启动租约回扫——崩溃实例未 Ack 的租约到期后由本循环捡回重投
	if b.delivery == timertask.DeliveryAtLeastOnce {
		b.reapWG.Add(1)
		async.GoSafe(func() {
			defer b.reapWG.Done()
			b.reapLoop(ctx)
		})
	}

	// 启动本地 Worker 池
	b.workerWG.Add(b.workers)
	for range b.workers {
		wg := &b.workerWG
		async.GoSafe(func() {
			defer wg.Done()
			b.workerLoop(ctx)
		})
	}

	<-ctx.Done()
	// 优雅停机：先 close(stopChan) 让 worker 在任务边界退出，再回灌本地队列。
	// 顺序颠倒时 worker 可在回灌的同时用已取消的 ctx 抢跑任务——handler 立刻
	// 失败、重试全败，从未真正处理的任务被写进死信 ZSet（假死信）。
	// #292/#深挖：停机中状态与 close(stopChan) 同一临界段登记（与
	// LocalBackend 对称）——stopChan 关闭后消费循环已退出，窗口内 Send 若
	// 只看 st.stopped（Start 返回后才置位）会返回 nil 并把任务写进无人消费的
	// Redis 队列制造「提交成功」假象；stopping 让 Send 立即 ErrBackendStopped。
	// stopOnce 防二次 Start 重复 close panic。
	b.stopOnce.Do(func() {
		b.mu.Lock()
		b.st.MarkStoppingLocked()
		close(b.stopChan)
		b.mu.Unlock()
	})
	// #292：先 join 消费循环再排水/回灌。consumeRemoteOnce 可能在 claim
	// （deleteScript 已原子删除分片 / claimLeaseScript 已移入租约集）之后才
	// 走到入队 select——localQueue 有空间时它与已关闭的 stopChan 同时就绪，
	// Go select 随机选 localQueue ⇒ 迟到入队。旧序（只等 workerWG 就
	// 回灌）下这份 claim 会落在「回灌已排水完」的 localQueue 里无人再处理：
	// at-most-once 永久丢失、at-least-once 白等一个 visibilityTimeout。
	// join 保证所有入队/回灌动作都发生在排水之前。
	//
	// join 有界（与 worker 排水共用 DefaultShutdownDrainGrace）：Redis 黑洞
	// （网络分区而非拒连）下消费者可能卡在客户端 ReadTimeout，无界 join 会
	// 把 Start 退出路径挂死；超窗记警告并按原 at-most-once 语义收尾。
	if !timertask.DrainWorkers(&b.consumeWG, timertask.DefaultShutdownDrainGrace) {
		log.Warn("consumer join grace exceeded on shutdown, late claims may be dropped (at-most-once)",
			"grace", timertask.DefaultShutdownDrainGrace)
	}
	// #242：等 in-flight worker 到达任务边界（有界宽限）——此前直接回灌，
	// 正在执行的任务的租约同时被回灌面处理，执行与回灌赛跑：完成前回灌
	// ⇒ 重启后双跑；完成后的 ack 与回灌竞态。宽限期内 worker 在任务边界
	// 退出（stopChan 已关），宽限超时仍不退出的按原路径处理（进程退出，
	// 租约由 TTL 兜底）。排水骨架单源 timertask.DrainWorkers（#262），
	// 宽限预算单源 timertask.DefaultShutdownDrainGrace。
	if !timertask.DrainWorkers(&b.workerWG, timertask.DefaultShutdownDrainGrace) {
		log.Warn("worker drain grace exceeded on shutdown, proceeding with requeue", "grace", timertask.DefaultShutdownDrainGrace)
	}
	b.requeuePendingOnShutdown()
	// at-least-once：停机租约处置唯一入口（#深挖/#456）——先 join reapLoop
	// （有界宽限，避免回扫循环仍在跑 tick 时与本次处理并发/泄漏），再由
	// Start 同步做一轮「本实例在途租约主动回投 + 到期租约回扫」；reapLoop
	// 的退出分支不再重复调用。
	if b.delivery == timertask.DeliveryAtLeastOnce {
		if !timertask.DrainWorkers(&b.reapWG, timertask.DefaultShutdownDrainGrace) {
			log.Warn("reap loop join grace exceeded on shutdown, proceeding with lease rescan",
				"grace", timertask.DefaultShutdownDrainGrace)
		}
		b.requeueLeasesOnShutdown()
	}
	// #124：停机收尾完成后登记 stopped——此后的二次 Start / Send 都显式报错
	// （timertask.ErrBackendStopped）。
	b.mu.Lock()
	b.st.MarkStoppedLocked()
	b.mu.Unlock()
	return ctx.Err()
}

// requeuePendingOnShutdown 将本地队列中尚未处理的任务回灌 Redis（ZADD 回原分片，
// 保留原 EndTime），重启后由任意实例继续消费。仅覆盖优雅停机路径；
// 进程崩溃时队列内任务仍会丢失（见包文档的 at-most-once 语义）。
//
// 回灌窗口限时 requeueShutdownWindow：Redis 黑洞（网络分区而非拒连）时无界
// 的 ZAdd 会挂到 OS 级 TCP 超时（分钟级），worker 无法退出、Start 调用方
// 卡死。窗口是真实墙钟约束（#121）：每笔回灌套 bestEffortRedisTimeout
// （go-redis 默认丢弃调用方 ctx deadline，裸 WithTimeout 对黑洞客户端是
// 虚构的），预算取剩余窗口并逐次收紧——总耗时必然 ≤ 窗口。超窗后剩余任务
// 按 doc 声明的 at-most-once 语义丢弃。
func (b *RedisBackend) requeuePendingOnShutdown() {
	requeued := 0
	deadline := time.Now().Add(requeueShutdownWindow)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if requeued > 0 {
				log.Warn("requeue window expired, remaining tasks dropped (at-most-once)",
					"requeued", requeued)
			}
			return
		}
		select {
		case c := <-b.localQueue:
			if c == nil || c.task == nil {
				continue
			}
			okCh := make(chan bool, 1)
			err := bestEffortRedisTimeout("requeue_pending_shutdown", remaining, func(callCtx context.Context) error {
				okCh <- b.requeueClaim(callCtx, c)
				return nil
			})
			// err == nil ⇔ 回灌调用在窗口内真实完成（闭包恒返回 nil）；
			// 超窗弃子时闭包可能仍在途，不能读 okCh（否则与迟到的写入竞态）。
			if err == nil && <-okCh {
				requeued++
			}
		default:
			if requeued > 0 {
				log.Info("requeued pending tasks on shutdown", "count", requeued)
			}
			return
		}
	}
}

// requeueClaim 把一个已 claim、尚未处理的任务回灌 Redis（ZADD 回原分片，
// 保留原 EndTime；at-least-once 时同时摘掉 processing 租约），返回是否成功。
// 优雅停机的两条路径复用：localQueue 回灌（requeuePendingOnShutdown）与
// claim 后未及入队的在途任务（consumeRemoteOnce 的停机窗口，#96）。
//
// at-least-once 的「回投 + 摘租约」与 reapExpiredLeases 共用同一原子脚本
// （requeueLeaseScript，#157：先回投成功再摘租约，半失败不丢任务）；
// at-most-once 只有回投单命令，无半失败窗口。
func (b *RedisBackend) requeueClaim(ctx context.Context, c *claim) bool {
	task := c.task
	// 回投 member 直接复用 claim 携带的原始字节（#444）：c.member 就是 Send
	// （或上一轮回投）写进 ZSet 的 canonical member——「回投 member = Send
	// member」由构造保证，而非对已被改写的 c.task 再做逆变换。
	//
	// #279 曾用 canonicalMember(c.task) 单源化回投（防 RetryCount/CreateTime
	// 改写），但漏了同一窗口里 RunWithRetry 入口 NormalizeRetry 对负 MaxRetry
	// 的改写（-1 只执行一次 ⇒ 0）：归一出来的 0 与「未设置」的 0 无法区分，
	// canonicalMember 把它补成后端默认（3）——重启后只执行一次失效，且回投
	// member 与 Send member 分叉 ⇒ 同拍幂等重发双 member 双跑（#425 指出的
	// 三态塌两态在回投写入面复发）。
	//
	// c.member 为空（调用方只填了 task 的旧构造形态）时回退 canonicalMember，
	// 保持历史行为。
	data := c.member
	if data == "" {
		var err error
		data, err = b.canonicalMember(task)
		if err != nil {
			log.Error("requeue marshal failed", "taskID", task.ID, logx.ErrKey, err)
			return false
		}
	}
	leaseMember := c.member
	if leaseMember == "" {
		leaseMember = data
	}
	key := b.taskKey(task.ID)
	if b.delivery != timertask.DeliveryAtLeastOnce {
		if err := b.client.ZAdd(ctx, key, goredis.Z{
			Score:  float64(task.EndTime),
			Member: data,
		}).Err(); err != nil {
			log.Error("requeue ZAdd failed", "taskID", task.ID, logx.ErrKey, err)
			return false
		}
		return true
	}
	if err := requeueLeaseScript.Run(ctx, b.client, []string{key, b.processingKey()},
		task.EndTime, data, leaseMember).Err(); err != nil {
		log.Error("requeue failed", "taskID", task.ID, logx.ErrKey, err)
		return false
	}
	// #456：租约已摘回分片，本地持有记录同步移除（停机主动回投不再重复处理）。
	b.untrackLease(leaseMember)
	return true
}

// requeueClaimOnShutdown 在停机窗口内回灌单个在途 claim（限时
// requeueShutdownWindow，与 requeuePendingOnShutdown 的回灌窗口一致：Redis
// 黑洞时不把退出路径挂死，超窗按 at-most-once 语义放弃）。
//
// #121：限时是真实墙钟约束——go-redis 默认丢弃调用方 ctx deadline
// （ContextTimeoutEnabled=false），裸 WithTimeout 对黑洞客户端是虚构的
// （实测 deadline ctx 下仍阻塞整段 ReadTimeout），所以套 bestEffortRedisTimeout
// （select + 弃子 goroutine）实现。
func (b *RedisBackend) requeueClaimOnShutdown(c *claim) {
	_ = bestEffortRedisTimeout("requeue_claim_shutdown", requeueShutdownWindow, func(ctx context.Context) error {
		if b.requeueClaim(ctx, c) {
			log.Info("requeued in-flight claim on shutdown", "taskID", c.task.ID)
		}
		return nil
	})
}

// consumeRemoteLoop 定期扫描到期任务并推入本地队列。
func (b *RedisBackend) consumeRemoteLoop(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stopChan:
			return
		case <-ticker.C:
			b.consumeRemoteOnce(ctx)
		}
	}
}

func (b *RedisBackend) consumeRemoteOnce(ctx context.Context) {
	now := b.now().Unix() // #152：到点判断走注入时钟

	// 只扫描当前负责的分片
	shards := b.shardManager.GetMyShards()
	for _, shard := range shards {
		key := b.shardKey(shard)

		// 使用 Lua 脚本原子获取并删除到期任务（#432：下限 -inf——历史/直写
		// 的负 EndTime 条目也属「已到期」，不能落在扫描区间外永不消费）
		tasks, err := b.client.ZRangeByScore(ctx, key, &goredis.ZRangeBy{
			Min:    "-inf",
			Max:    strconv.FormatInt(now, 10),
			Offset: 0,
			Count:  defaultBatch,
		}).Result()
		if err != nil {
			if !errors.Is(err, goredis.Nil) {
				log.Error("ZRangeByScore error", logx.ErrKey, err)
			}
			continue
		}

		for _, data := range tasks {
			var ok bool
			var err error
			if b.delivery == timertask.DeliveryAtLeastOnce {
				ok, err = b.claimTaskWithLease(ctx, key, data, now)
			} else {
				var result int
				result, err = deleteScript.Run(ctx, b.client, []string{key}, data, now).Int()
				ok = result > 0
			}
			if err != nil {
				log.Error("claim script error", logx.ErrKey, err)
				continue
			}
			if ok {
				task := b.parseTask(data)
				if task == nil {
					// #175：毒丸 member 不能静默丢弃——claim 已原子删除
					// （at-most-once）或移入租约集（at-least-once），直接丢
					// 弃 = 任务三处皆无、无取证痕迹，绕过专为止损取证设计的
					// 死信 ZSet。
					// #197：at-least-once 分支的「死信 + 摘租约」走同一 Lua
					// 原子面——失败保留租约下轮重试（此前 bestEffort 吞错 +
					// 独立 Ack 会让毒丸三处皆无）；at-most-once 无租约可保留，
					// 死信维持 best-effort（该语义本就允许丢）。
					if b.delivery == timertask.DeliveryAtLeastOnce {
						if err := b.deadLetterAck(ctx, "dead_letter_poison", data, data); err != nil {
							log.Error("dead letter ack failed, lease kept for retry",
								"member", data, logx.ErrKey, err)
						}
					} else {
						b.sendToDeadLetterRaw(data)
					}
					log.Error("failed to parse task from ZSet, raw member sent to dead letter", "key", key)
					continue
				}
				// #433：trace 走独立 hash——claim 解码后按 member 恢复进 task。
				b.restoreTrace(ctx, task, data)
				// #456：记录本实例持有的在途租约（member → deadline），停机
				// requeueLeasesOnShutdown 据此主动回投、不再等 visibilityTimeout
				// 到期。毒丸分支已在上面分流（不进持有记录，由死信/到期兜底）。
				if b.delivery == timertask.DeliveryAtLeastOnce {
					b.trackLease(data, b.leaseDeadline(now))
				}
				// 推入本地队列
				select {
				case b.localQueue <- &claim{task: task, member: data}:
				case <-ctx.Done():
					// #96：claim（deleteScript 已原子删除/移入租约集）与入队之间
					// 遇停机，直接 return 会把任务丢在「既不在 ZSet 也不在
					// localQueue」的地方——requeuePendingOnShutdown 只回灌
					// localQueue 里的任务，捡不到在途的这一份。先回灌 Redis
					// 再退出。
					b.requeueClaimOnShutdown(&claim{task: task, member: data})
					return
				case <-b.stopChan:
					b.requeueClaimOnShutdown(&claim{task: task, member: data})
					return
				}
			}
		}
	}
}

// workerLoop 从本地队列消费任务。
func (b *RedisBackend) workerLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stopChan:
			return
		case c := <-b.localQueue:
			if c == nil || c.task == nil {
				continue
			}
			// #151 停机交接点：select 对 ctx.Done / stopChan / localQueue 多路
			// 同时就绪时随机取分支——「先 close(stopChan) 再回灌」挡不住回灌
			// 窗口内 worker 抢走 localQueue 里的任务。取到任务后二次确认停机：
			// 已停机则把 claim 原样回灌 Redis（与 #96 在途 claim 同款处置），
			// 不拿已取消的 ctx 跑 handler——被抢任务要么执行成功、要么回灌，
			// 不静默丢弃、不进假死信。
			if b.interrupted(ctx) {
				b.requeueClaimOnShutdown(c)
				return
			}
			b.processTask(ctx, c)
		}
	}
}

// interrupted 报告消费是否已被停机打断（ctx 已取消或 stopChan 已关闭）。
func (b *RedisBackend) interrupted(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	select {
	case <-b.stopChan:
		return true
	default:
		return false
	}
}

// handleInterruptedClaim 处理「执行中被停机打断、尚未到终态」的 claim（#151）：
// 保证「要么执行成功、要么回到可追踪的位置」，不静默丢弃、不进假死信。
//
//   - at-most-once：claim 时已从 ZSet 原子删除，本地是它唯一去处——回灌 Redis；
//   - at-least-once：租约留在 processing（不 Ack），由回扫按到期时间重投；
//     优雅停机时 requeueLeasesOnShutdown 会把本实例持有的在途租约主动回投
//     回分片（#456 加速接管，不必等满 visibilityTimeout）。
func (b *RedisBackend) handleInterruptedClaim(c *claim) {
	if b.delivery == timertask.DeliveryAtLeastOnce {
		return
	}
	b.requeueClaimOnShutdown(c)
}

// processTask 处理单个任务，支持重试（重试主循环单源 timertask.RunWithRetry，
// #169：与 local 后端平级复制的骨架收敛到根包；redis 的差异——失败后判打断
// 态、中断时 handleInterruptedClaim——全部留在 RetryHooks 钩子里）。可靠模式
// 下成功或终态失败会 Ack 租约。
func (b *RedisBackend) processTask(ctx context.Context, c *claim) {
	task := c.task
	// trace 回注（timertask#341）：member JSON 带来的 TraceID 经桥回注
	// handler ctx——跨进程触发链路与执行日志同源。
	if task.TraceID != "" && b.traceBridge != nil {
		ctx = b.traceBridge(ctx, task.TraceID)
	}
	// terminal 标记「本次处理已到终态」（成功 / 已进死信）——只有终态才 Ack 租约。
	//
	// 此前 defer 里的 Ack 在**每条**返回路径上都执行，包括「重试窗口内被
	// 中断」（ctx 取消 / 停机）那条——与同处注释「仅 handler 仍在重试窗口内
	// 不 Ack」直接矛盾。后果是任务**永久丢失**：任务已被 claim 出分片 ZSet
	// 移进 processing 租约集，租约是它唯一的去处，释放了它，任务就落到
	// 「哪都不是」的地方（不在分片 ZSet、不在 processing、不在死信 ZSet），
	// 租约回扫（reapExpiredLeases）也捞不回来 ⇒ at-least-once 承诺失效
	// （doc.go 声明的「租约超时由回扫重投」形同虚设）。
	//
	// 中断时**不** Ack：租约留在 processing 里，由 reapExpiredLeases（租约到期）
	// 或 requeueLeasesOnShutdown（停机）捡回重投。
	terminal := false
	defer func() {
		if !terminal {
			return
		}
		if b.delivery == timertask.DeliveryAtLeastOnce {
			// 成功或已进死信的终态：释放租约。
			// Ack 带限时：它在**收尾路径**上，Redis 黑洞时无界的调用会把
			// worker 挂住 ⇒ worker 池被拖垮、优雅停机卡住。
			// 超窗按 best-effort 语义放弃。
			bestEffortRedis("ack", func(ctx context.Context) error {
				b.ackTask(ctx, c.member)
				return nil
			})
			return
		}
		// #433：at-most-once 终态（成功/死信已写）后清理 trace hash 字段；
		// at-least-once 在 ackTask / deadLetterAck 收口里清理。
		if b.traceExternalized() {
			bestEffortRedis("hdel_trace", func(ctx context.Context) error {
				b.hdelTrace(ctx, c.member)
				return nil
			})
		}
	}()
	// at-least-once：handler 执行期间周期续租（#93/#95）。defers LIFO——
	// 本 defer 先于上面的 Ack defer 执行：续租先停干净，Ack 不会与续租竞争
	// （ZAddArgs XX 也兜住了跨进程的迟到续租不复活已 Ack 的租约）。
	// join 有界（#122）：renewLoop 内的续租调用自带弃子限时
	// （min(2s, interval)，见 renewLoop），收尾 join 至多等一个限时窗口，
	// 不会被黑洞里的续租写卡到客户端 ReadTimeout。
	if b.delivery == timertask.DeliveryAtLeastOnce {
		stopRenew := make(chan struct{})
		renewExited := make(chan struct{})
		async.GoSafe(func() {
			defer close(renewExited)
			b.renewLoop(ctx, c.member, stopRenew)
		})
		defer func() {
			close(stopRenew)
			<-renewExited
		}()
	}
	// #188/#189：重试基线取累计值——member 不再携带真实 retry_count（#188
	// 归零写入保证字节稳定），租约回投次数在 retry-count hash 里；与 member
	// 解析出的历史值取大者（升级窗口内旧格式 member 的兼容口径：旧 member
	// 里可能还带着回投累加过的真实计数，而 hash 尚未建过字段）。
	//
	// HGet 套弃子限时（#121 纪律）：Redis 黑洞时不能把 worker 挂住——读不到
	// 累计值只影响 handler 可见性与死信记录的口径（预算仍按本 claim 周期的
	// MaxRetry 走）。迟到值经缓冲 channel 丢弃、绝不从弃子 goroutine 里改写
	// task（避免与 RunWithRetry 并发写同一段竞争）。
	if b.delivery == timertask.DeliveryAtLeastOnce {
		baseSeen := make(chan int64, 1)
		_ = bestEffortRedisTimeout("get_retry_count", bestEffortTimeout, func(callCtx context.Context) error {
			n, err := b.client.HGet(callCtx, b.retryCountKey(), b.retryCountField(task)).Int64()
			if err != nil && !errors.Is(err, goredis.Nil) {
				log.Error("get retry count failed", "taskID", task.ID, logx.ErrKey, err)
				return nil // 读不到累计值不拦处理，返回 nil 免弃子日志误报
			}
			if err == nil {
				baseSeen <- n
			}
			return nil
		})
		select {
		case n := <-baseSeen:
			if n > int64(task.RetryCount) {
				task.RetryCount = int(n)
			}
		default:
		}
	}
	outcome, err := timertask.RunWithRetry(ctx, task, b.handler, b.retryDelay, b.stopChan, timertask.RetryHooks{
		// #151：停机打断导致的失败不算真失败——已取消的 ctx 下 handler 必然
		// 立刻失败，继续重试只会耗尽次数把「从未真正处理」的任务写进死信
		// （假死信）。打断态直接收尾，任务回到可追踪的位置。
		Interrupted: func() bool { return b.interrupted(ctx) },
		OnInterrupted: func() {
			// 中断不裸 return——任务必须回到可追踪的位置，否则 at-most-once
			// 的已 claim 任务三处皆无、永久丢失。
			b.handleInterruptedClaim(c)
		},
		OnRetry: func(attempt, maxRetry int) {
			log.Warn("retrying task", "taskID", task.ID, "attempt", attempt, "maxRetry", maxRetry)
		},
		OnError: func(err error) {
			log.Error("handler error", "taskID", task.ID, logx.ErrKey, err)
		},
	})
	switch outcome {
	case timertask.RetrySuccess:
		terminal = true
	case timertask.RetryInterrupted:
		// 中断处置已由 OnInterrupted 钩子完成；不 Ack，租约由回扫兜底。
		return
	case timertask.RetryExhausted:
		// 重试次数用完。按投递语义分口径（#214：本路径漏分 at-most-once
		// 曾把 onFailure 永久吞掉——它是唯一通知面）：
		//
		// at-most-once：claim 走 deleteScript 直删分片（无租约可保留）、
		// reapLoop 仅 at-least-once 启动（无下轮回扫）——死信失败时任务
		// 三处皆无，onFailure 必须无条件触发（回退 #197 前行为；同 PR 的
		// claim 毒丸路径已按此分支，口径对齐）。
		//
		// at-least-once：死信 + 摘租约走 Lua 原子面（#197）。死信失败 ⇒
		// **不置 terminal**（defer 不摘租约，租约保留、下轮回扫重试）；
		// onFailure 只在确认进死信后触发——回扫重试成功才回调，不重复
		// 不丢失。
		log.Error("task failed after retries", "taskID", task.ID, "maxRetry", task.MaxRetry, logx.ErrKey, err)
		if b.delivery != timertask.DeliveryAtLeastOnce {
			b.sendToDeadLetter(task) // best-effort：无租约无重试，失败只能记日志
			if b.onFailure != nil {
				b.onFailure(task, err)
			}
			terminal = true // 语义终态；defer Ack 的条件本就含 at-least-once
			break
		}
		if dlErr := b.deadLetterTaskAck(ctx, "dead_letter", task, c.member); dlErr != nil {
			log.Error("dead letter ack failed, lease kept for retry",
				"taskID", task.ID, logx.ErrKey, dlErr)
			break
		}
		if b.onFailure != nil {
			b.onFailure(task, err)
		}
		// 终态（已进死信）：租约可以释放（defer Ack 幂等——脚本已摘）。
		terminal = true
	}
}

// sendToDeadLetter 将重试耗尽的任务写入持久死信 ZSet（score 为失败时间戳），
// 供人工排查或补偿任务消费。写入为 best-effort：失败仅记录日志，不阻断 onFailure。
// 失败原因已在调用方日志中携带，死信只存任务本体。
func (b *RedisBackend) sendToDeadLetter(task *timertask.Task) {
	data, err := json.Marshal(task)
	if err != nil {
		log.Error("dead letter marshal failed", "taskID", task.ID, logx.ErrKey, err)
		return
	}
	b.deadLetterWrite("dead_letter", string(data))
}

// sendToDeadLetterRaw 把无法解析的毒丸 member 原样写入死信 ZSet（#175）：
// score 取当前时刻（注入时钟），member 保持原始字节——毒丸的本义就是
// 「按任务 JSON 解析不了」，取证需要原始数据，不做二次包装。best-effort，
// 与 sendToDeadLetter 同纪律。
func (b *RedisBackend) sendToDeadLetterRaw(member string) {
	b.deadLetterWrite("dead_letter_poison", member)
}

// deadLetterWrite 是死信 ZSet 的唯一写入面（重试耗尽与毒丸两条路径共用）：
// 带限时 best-effort——死信写在**失败收尾路径**上，若 Redis 是黑洞
// （网络分区而非拒连），无界的写会把 worker goroutine 挂住 ⇒ worker 池被
// 拖垮、优雅停机卡住。超窗后按 best-effort 语义放弃；按 score 只保留最近
// deadLetterMaxLen 条。
func (b *RedisBackend) deadLetterWrite(op, member string) {
	bestEffortRedis(op, func(ctx context.Context) error {
		key := fmt.Sprintf(deadLetterKey, b.buzType)
		pipe := b.client.Pipeline()
		pipe.ZAdd(ctx, key, goredis.Z{
			Score:  float64(b.now().Unix()), // #152：死信 score 走注入时钟
			Member: member,
		})
		// 按失败时间只保留最近 deadLetterMaxLen 条
		pipe.ZRemRangeByRank(ctx, key, 0, -deadLetterMaxLen-1)
		_, err := pipe.Exec(ctx)
		return err
	})
}

// bestEffortRedis 跑一个「尽力而为」的 Redis 写，最多等 bestEffortTimeout。
func bestEffortRedis(op string, fn func(ctx context.Context) error) {
	_ = bestEffortRedisTimeout(op, bestEffortTimeout, fn)
}

// bestEffortRedisTimeout 跑一个「尽力而为」的 Redis 调用，最多等 timeout
// （#121 起收尾路径统一走这里：三条停机回灌路径与续租调用都需要自定义窗口，
// 不再只有全局 bestEffortTimeout 一档）。
//
// **为什么不能只靠 ctx deadline**：go-redis 默认**丢弃**调用方的 ctx deadline
// （Options.ContextTimeoutEnabled 默认为 false ⇒ baseClient.context 返回
// context.Background()），阻塞读只受客户端自身的 ReadTimeout 约束。调用方把
// ReadTimeout 调大（长连接场景常见）时，收尾路径上的写会把 worker 挂到
// ReadTimeout（可到分钟级）⇒ worker 池被拖垮、优雅停机卡住。
//
// 这里显式限时：超时即放弃（best-effort 语义：失败只记日志），worker 立刻
// 回到池里；被放弃的 goroutine 会在客户端自身的 ReadTimeout 到点后自行结束
// （连接随之归还连接池，不会泄漏）。
//
// 返回 fn 的错误；超时放弃时返回 context.DeadlineExceeded。放弃后调用方
// 不得再读取 fn 闭包捕获的结果（fn 可能仍在途、与迟到的写入竞态）。
func bestEffortRedisTimeout(op string, timeout time.Duration, fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	done := make(chan struct{})
	var fnErr error
	async.GoSafe(func() {
		defer close(done)
		fnErr = fn(ctx)
		if fnErr != nil {
			log.Error("best-effort redis write failed", "op", op, logx.ErrKey, fnErr)
		}
	})

	select {
	case <-done:
		return fnErr
	case <-ctx.Done():
		log.Warn("best-effort redis write timed out, abandoned", "op", op, "timeout", timeout)
		return ctx.Err()
	}
}

// now 返回注入时钟的当前时间（#152）：WithClock 对 RedisBackend 生效，
// 任务时间判断（到点扫描、租约 deadline、回扫、死信 score）单源走这里。
// nil 取真实时钟（结构体字面量构造的测试路径兜底）。
func (b *RedisBackend) now() time.Time {
	if b.clock == nil {
		return time.Now()
	}
	return b.clock.Now()
}

// parseTask 解析任务数据。
func (b *RedisBackend) parseTask(data string) *timertask.Task {
	var task timertask.Task
	if err := json.Unmarshal([]byte(data), &task); err != nil {
		log.Error("unmarshal error", logx.ErrKey, err)
		return nil
	}
	return &task
}

// canonicalMember 把任务规范化为 ZSet member 字节串（#188 单源）：
//   - MaxRetry：0（未指定）⇒ 后端默认（#75/#97）；**负数原样保留**——
//     此前先 NormalizeRetry（-1 ⇒ 0）再补缺省，三态塌成两态：显式「不重试」
//     在 wire 上被烤成后端默认（如 3），worker 与租约回扫按 member 字节
//     判预算 ⇒ 实际重试 3 次，违反接口契约「负数 = 只执行一次」（local
//     后端无此问题——两后端语义分叉）。消费侧的归一（RunWithRetry 与
//     reapExpiredLeases 各自 NormalizeRetry）不受影响；member 字节稳定性
//     不受损（同一任务 → 同一字节串，负数也成立）。
//   - CreateTime 钉为 EndTime（#75，member 里「创建时刻」不存在）；
//   - RetryCount 归零（#188）——真实重试计数在 retry-count hash
//     （redis_reliable.go），member 必须在任务整个生命周期内字节稳定：
//     Send、租约到期回投（reapExpiredLeases）与停机回投（requeueClaim，
//     #279）三条写入面共用本函数，「同拍重发 = 同 member」与「回投 member =
//     Send member」自此同一字节串，生产者 at-least-once 重发命中 ZAdd 的
//     score 更新而非新增条目。
//
// 历史格式 member（含非零 retry_count 或被烤成默认值的负 MaxRetry 的旧版本
// 写入）解析不受影响；升级窗口内「旧 member 未消费 + 新 member 重发」对
// 负 MaxRetry 任务会短暂并存两条（重发与旧条目字节不同），随旧条目消费/
// 撤销自然排空——升级说明见 issue #188。
func (b *RedisBackend) canonicalMember(t *timertask.Task) (string, error) {
	c := *t
	if c.MaxRetry == 0 {
		c.MaxRetry = b.retryCount
	}
	c.CreateTime = c.EndTime
	c.RetryCount = 0
	// #433：trace 是注入的非业务字段，不参与 member 去重身份——否则同一
	// Task 从带/不带 trace 的 ctx 重发产出不同 member ⇒ ZSet 多条 ⇒ 双跑。
	// trace 改存独立 hash（traceKey，见 restoreTrace/Send）。
	if b.traceExternalized() {
		c.TraceID = ""
	}
	data, err := json.Marshal(&c)
	if err != nil {
		return "", pkgerrors.Wrapf(err, "timertask: marshal task")
	}
	return string(data), nil
}

// traceExternalized 报告后端是否启用 trace 透传面：启用时 trace 不参与
// member 去重身份，改由独立 trace hash 持久化（#433）；未启用时维持历史
// 行为（member 原样序列化 Task，缺省零行为/零额外 Redis 调用）。
func (b *RedisBackend) traceExternalized() bool {
	return b.traceExtractor != nil || b.traceBridge != nil
}

// traceKey 返回 trace 透传 hash 的 key。
func (b *RedisBackend) traceKey() string {
	return fmt.Sprintf(traceKeyPattern, b.buzType)
}

// restoreTrace 从独立 trace hash 恢复任务的 TraceID（#433）：field = member。
// 只在启用 trace 透传面时执行；hash 无记录（Nil）静默跳过，读失败记日志
// 不阻断消费（trace 是观测面，丢了不该阻断任务执行）。
func (b *RedisBackend) restoreTrace(ctx context.Context, task *timertask.Task, member string) {
	if !b.traceExternalized() || task.TraceID != "" {
		return
	}
	trace, err := b.client.HGet(ctx, b.traceKey(), member).Result()
	if err != nil {
		if !errors.Is(err, goredis.Nil) {
			log.Error("get task trace failed", "taskID", task.ID, logx.ErrKey, err)
		}
		return
	}
	task.TraceID = trace
}

// hdelTrace 清理 trace hash 字段（任务终态/撤销收口，避免孤儿字段堆积）：
// 收口点 = ackTask / deadLetterAck / reaper 耗尽与毒丸分支（#468）/ Remove /
// at-most-once 终态。
func (b *RedisBackend) hdelTrace(ctx context.Context, member string) {
	if !b.traceExternalized() {
		return
	}
	if err := b.client.HDel(ctx, b.traceKey(), member).Err(); err != nil {
		log.Error("hdel trace failed", logx.ErrKey, err)
	}
}

// PendingCount 返回队列中待处理任务数（所有分片的 ZSet 大小之和）。
func (b *RedisBackend) PendingCount(ctx context.Context) (int64, error) {
	ctx = contextx.OrBackground(ctx)
	var total int64
	for i := range b.buckets {
		count, err := b.client.ZCard(ctx, b.shardKey(i)).Result()
		if err != nil {
			return total, pkgerrors.Wrapf(err, "pending count shard %d", i)
		}
		total += count
	}
	return total, nil
}

// LocalPendingCount 返回本地队列中待处理任务数。
func (b *RedisBackend) LocalPendingCount() int {
	return len(b.localQueue)
}

func (b *RedisBackend) taskKey(taskID string) string {
	shard := 0
	if len(taskID) > 0 {
		// 分片下标必须走 shardIndex（**先在 uint32 空间取模再转 int**）：
		// 直接写 `int(crc32.ChecksumIEEE(...)) % b.buckets` 在 32 位平台上
		// 会按位截断成负数 ⇒ 任务被写进 `{timertask.x}.shard.-3` 这样的 key，
		// 而消费/回扫只扫 shard.0 … shard.N-1 ⇒ 任务永远不会被执行，也不进死信。
		//
		// 放置哈希与 redis/shard.go 的客户端分配哈希刻意不同函数（#285）：
		// 此处 crc32 按任务 ID 决定任务落进哪个分片键（数据面路由），那边
		// FNV-1a 按分片标识把分片派给在线实例（归属面分配）——用途不同、
		// 不要求同哈希。改动任一前先读另一处，勿使任务放置与实例分配视图漂移。
		shard = shardIndex(crc32.ChecksumIEEE([]byte(taskID)), b.buckets)
	}
	return fmt.Sprintf(taskKeyPattern, b.buzType, shard)
}

func (b *RedisBackend) shardKey(shard int) string {
	return fmt.Sprintf(taskKeyPattern, b.buzType, shard)
}
