package timertask

import (
	"context"
	"errors"
	"fmt"
	"time"

	pkgerrors "github.com/oekit/pkg/errors"
)

// 通用默认值。
//
// 这些常量原先定义在 redis.go / redis_reliable.go（Redis 后端专属文件）里，
// 拆分出嵌套模块后必须上移到根包——选项函数（WithWorkers/WithRetry/…）留在
// 根包，其默认值也必须留在根包。
const (
	// defaultWorkers 默认 worker 数量。
	defaultWorkers = 10
	// defaultRetryCount 默认重试次数。
	defaultRetryCount = 3
	// defaultRetryDelay 默认重试间隔。
	defaultRetryDelay = 5 * time.Second
	// defaultBuckets 默认分片桶数（仅 Redis 后端有效）。
	defaultBuckets = 128
	// defaultVisibilityTimeout 默认租约时长（仅 at-least-once 模式有效）。
	defaultVisibilityTimeout = 60 * time.Second
)

// Task 是一个延迟任务。
type Task struct {
	ID         string `json:"task_id"`     // 任务唯一 ID
	CreateTime int64  `json:"create_time"` // 创建时间（Unix 秒）
	EndTime    int64  `json:"end_time"`    // 执行时间（Unix 秒）
	Action     string `json:"action"`      // 任务类型/动作名
	Param      string `json:"param"`       // 业务参数（JSON 字符串）
	Extra      string `json:"extra"`       // 扩展字段
	// TraceID 是触发链路的 trace 透传槽位（timertask#341）：Send 时经
	// WithTraceExtractor 从调用方 ctx 抽取落任务（或直接手工赋值），执行时
	// 经 WithTraceBridge 回注 handler ctx——「触发链路 → 执行日志」同源
	// 贯穿，一键定位。redis 后端经 Task JSON 序列化天然跨进程持久化。
	// 空串 = 未透传（缺省零行为）。本包不引任何 trace 实现——提取/回注
	// 桥由消费方注入（依赖方向：timertask 是被调度层，trace 面住
	// tracing/traceid，注入形态 traceid.SpanTraceFromContext/ContextWith）。
	TraceID string `json:"trace_id,omitempty"`
	// RetryCount 已重试次数——**跨 claim 周期累计、单调不回退**（#189）：
	// handler 与死信记录看到的值 = 入参/租约回投累计 + 本轮已试次数。
	// 注意它与重试预算是两回事：预算（RunWithRetry 的循环边界）按每个
	// claim 周期一份 MaxRetry 计，不含本字段的历史累计。
	RetryCount int `json:"retry_count"`
	// MaxRetry 最大重试次数。三态语义（此前只写「最大重试次数」，调用方
	// 按字面理解会踩坑）：
	//
	//   - == 0：**未指定** ⇒ 后端用自己的默认重试次数（NewBackend 的
	//     WithRetry 参数，默认 3）。注意这不是「不重试」——想表达「不重试」
	//     要用负数。
	//   - > 0：显式重试次数。
	//   - < 0：**不重试**（只执行一次；worker 侧归一为 0，redis 的租约回扫
	//     侧同样归一——两条路径口径一致，不会出现「一条路径判耗尽、另一条
	//     无限重投」的分叉）。
	MaxRetry int `json:"max_retry"`
}

// ErrEmptyTaskID 表示提交的任务没有 ID。
//
// 任务 ID 必须唯一（「ID 任务唯一 ID」），空 ID 无法区分不同任务：local 后端
// 只会入队第一个、其余静默丢弃；redis 后端则全部入队、各自执行一次。
// 构造期直接报错，把「调用方漏填 ID」这类接线错误挡在提交那一刻。
var ErrEmptyTaskID = errors.New("timertask: task ID must not be empty")

// ErrBackendStopped 表示后端已停机（Start 已返回），实例进入终态。
//
// 实例一次性（#124）：Start 返回后实例的 stopChan 已永久关闭且不重建——
// 此前二次 Start 会静默哑火（新拉起的消费 goroutine 立刻命中已关闭的
// stopChan 退出，Start 却阻塞在新的 ctx 上看起来健康，Send 照常入队但
// 零消费），这个「写入成功、无人消费、无任何信号」的形态比崩溃更难排查。
// 现在停机后的二次 Start 与 Send 都返回本错误：要么真的开始消费，要么
// 明确失败。需要重启任务消费请重建实例（NewLocalBackend /
// redis.NewRedisBackend）。
var ErrBackendStopped = errors.New("timertask: backend stopped")

// ErrBackendAlreadyStarted 表示首个 Start 尚未返回时又调用了 Start（#124 的
// 并发形态）：消费 goroutine 已在运行，重复调用直接报错，避免第二组消费者
// 在第一段停机时集体哑火而调用方毫无感知。
//
// 导出面（#169）：redis 嵌套模块（独立 module）此前被迫自持一份同串实现，
// 单源后调用方对两后端都可用 errors.Is 精确判定「并发重复 Start」。
var ErrBackendAlreadyStarted = errors.New("timertask: backend already started")

// Handler 是任务处理函数。
type Handler func(ctx context.Context, task *Task) error

// runHandlerSafe 就地收编 handler panic 为任务失败：async.GoSafe 的 recover 在
// goroutine 出口，panic 会直接打死 worker，N 个 panic 任务耗尽整个 worker 池后
// 队列塞满、消费停滞，整个后端瘫痪。收编后 panic 任务走既有重试/死信路径。
//
// panic 收编单源（#381 全矩阵战役，#173 行为修）：pkg errors.Recovered——
// 此前 fmt.Errorf(%v) 把 panic 值拍平成纯文本，handler 以 panic 携带业务
// error 时（仓内并不少见的传错误惯例）重试判定/死信归因的 error 身份
// （errors.Is/As）当场断链，且没有栈可排障；PanicError 保证身份透传
// （Unwrap）、goroutine 栈与 panic 值类型信息恒在场。
func runHandlerSafe(ctx context.Context, handler Handler, task *Task) (err error) {
	defer func() {
		if perr := pkgerrors.Recovered(recover()); perr != nil {
			err = pkgerrors.Wrapf(perr, "handler panic")
		}
	}()
	return handler(ctx, task)
}

// NormalizeRetry 把非法的负 MaxRetry 归一为 0（至少执行一次、不重试），
// 避免"未执行即进死信"的假死信。
//
// 导出面（#169）：redis 嵌套模块（独立 module）此前被迫在 helpers.go 自持
// 一份同形实现，两份漂移风险随单源消除。
func NormalizeRetry(task *Task) {
	if task.MaxRetry < 0 {
		task.MaxRetry = 0
	}
}

// TimerTask 是延迟任务队列接口。
// 支持多种后端实现：
//   - 本包 LocalBackend：基于内存的本地延迟任务（零第三方依赖，零 Redis）
//   - github.com/oekit/timertask/redis：基于 Redis ZSet 的分布式延迟任务
type TimerTask interface {
	// Send 提交一个延迟任务。
	// task.EndTime（Unix 秒）决定任务何时被执行。
	// 后端停机后（Start 已返回）调用返回 ErrBackendStopped，任务不入队。
	Send(ctx context.Context, task *Task) error

	// Start 启动任务消费（阻塞）。
	// ctx 取消时所有 goroutine 退出。
	//
	// 实例一次性（#124）：Start 返回后实例进入停机态，二次 Start 返回
	// ErrBackendStopped（并发重复调用返回 already started 错误），不会
	// 拉起一组永不消费的哑火 goroutine。需要重启请重建实例。
	Start(ctx context.Context) error

	// PendingCount 返回队列中待处理任务数。
	PendingCount(ctx context.Context) (int64, error)

	// LocalPendingCount 返回本地队列中待处理任务数。
	LocalPendingCount() int
}

// DeliveryMode 是任务投递语义。
type DeliveryMode int

const (
	// DeliveryAtMostOnce 默认：claim 时从 ZSet 原子删除后处理。
	// 删除后、处理前崩溃 = 任务永久丢失（仅优雅停机回灌兜底）。
	DeliveryAtMostOnce DeliveryMode = iota
	// DeliveryAtLeastOnce 可靠模式：claim 时移入 processing 租约集，
	// handler 成功后 Ack 删除；租约超时由回扫重投。可容忍重复，调用方幂等。
	DeliveryAtLeastOnce
)

// config 是延迟任务的通用配置。
// Clock 是时钟抽象（[#78](https://github.com/oekit/timertask/issues/78)、
// [#152](https://github.com/oekit/timertask/issues/152)）：LocalBackend 与 Redis
// 后端的时间判断都走本接口，注入假时钟后「到点触发」场景不必真睡即可断言。
// 与 local.Clock 同形（local 经别名归一到本定义，单一事实源）。
type Clock interface {
	// Now 返回当前时间。
	Now() time.Time
}

// SystemClock 是真实时钟。
type SystemClock struct{}

// Now 实现 Clock。
func (SystemClock) Now() time.Time { return time.Now() }

type config struct {
	workers           int
	retryCount        int
	retryDelay        time.Duration
	buckets           int                // 仅 Redis 模式有效
	onFailure         func(*Task, error) // 任务最终失败回调（通知用途；持久死信由 RedisBackend 自动写入）
	delivery          DeliveryMode
	visibilityTimeout time.Duration // 仅 DeliveryAtLeastOnce：processing 租约时长
	clock             Clock         // 时钟注入（#78）：nil 取 SystemClock{}——对齐 local/scheduler 的 Clock 形态
	// trace 透传（timertask#341）：Send 时提取、执行时回注，桥由消费方注入
	// （本包零 trace 依赖）。nil = 缺省零行为。
	traceExtractor func(ctx context.Context) string
	traceBridge    func(ctx context.Context, traceID string) context.Context
}

// WithClock 注入时钟（[#78](https://github.com/oekit/timertask/issues/78)、
// [#152](https://github.com/oekit/timertask/issues/152)）：LocalBackend 的时间
// 判断（CreateTime 缺省、扫描触发点）与 Redis 后端的时间判断（到点扫描、
// 租约 deadline、回扫、死信 score）都改走注入时钟，测试可注入 FakeClock
// 断言「到点触发」而不必真睡。nil/缺省取 SystemClock{}。与 local/scheduler
// 的 Clock 注入同一形态（此前同模块两形态两套哲学）。
func WithClock(clock Clock) TimerTaskOption {
	return func(c *config) {
		c.clock = clock
	}
}

// TimerTaskOption 配置延迟任务的可选参数（函数选项模式）。
type TimerTaskOption func(*config)

// WithRetry 设置任务重试次数和延迟，默认 3 次，5 秒延迟。
//
// 构造期校验（#176，对齐同簇 NewSlidingWindow/NewLockout 的「配置错误启动
// 即暴露」纪律）：count < 0 或 delay < 0 直接 panic——此前负 count 被下游
// NormalizeRetry 隐式归 0，配置错误静默变义成「不重试」且与 Task.MaxRetry<0
// 的显式「不重试」语义混同；负 delay 会让重试 timer 立即触发、MaxRetry 次
// 忙重试。0 值合法：count=0 经 Send 的 MaxRetry 缺省补齐语义表达显式配置
// （见 Task.MaxRetry 三态注释），delay=0 是显式零退避。
func WithRetry(count int, delay time.Duration) TimerTaskOption {
	if count < 0 {
		panic(fmt.Sprintf("timertask: WithRetry: negative retry count %d", count))
	}
	if delay < 0 {
		panic(fmt.Sprintf("timertask: WithRetry: negative retry delay %s", delay))
	}
	return func(c *config) {
		c.retryCount = count
		c.retryDelay = delay
	}
}

// WithBuckets 设置任务桶数量（仅 Redis 后端 github.com/oekit/timertask/redis 有效），默认 128。
//
// 分片是**单 slot 内的逻辑分片**（#292）：同一 buzType 的所有键共用 hash tag
// `{timertask.<buzType>}`，Redis Cluster 下仍落同一个 slot——WithBuckets 提供
// 扫描/锁/本地队列的并行粒度，不提供跨节点吞吐或故障域扩展。跨节点扩展需
// 键空间 breaking 变更（hash tag 下沉到分片粒度），见 redis 包文档。
func WithBuckets(n int) TimerTaskOption {
	return func(c *config) {
		if n < 2 {
			n = 2
		}
		if n > 1024 {
			n = 1024
		}
		c.buckets = n
	}
}

// WithWorkers 设置 Worker 数量，默认 10。
func WithWorkers(n int) TimerTaskOption {
	return func(c *config) {
		if n < 1 {
			n = 1
		}
		c.workers = n
	}
}

// WithTraceExtractor 设置 Send 时的 trace 提取器（timertask#341）：每次
// Send 从调用方 ctx 抽取 trace 落入任务副本的 TraceID（任务已在 Task.TraceID
// 显式赋值时以显式值为准，不覆盖）。nil/缺省 = 不提取，行为不变。
// OTel 场景注入 tracing/traceid 的提取面（依赖方向：本包零 trace 依赖，
// 桥由消费方组装）。
func WithTraceExtractor(fn func(ctx context.Context) string) TimerTaskOption {
	return func(c *config) {
		if fn != nil {
			c.traceExtractor = fn
		}
	}
}

// WithTraceBridge 设置执行时的 trace 回注桥（timertask#341）：task.TraceID
// 非空时 handler（含重试路径）拿到的 ctx 为桥产物——logx.Ctx* 经注册的
// 提取器自动注 trace_id，触发与执行的日志同源贯穿。nil/缺省 = 不回注，
// 行为不变。OTel 场景注入 traceid.ContextWith 的偏应用形态。
func WithTraceBridge(fn func(ctx context.Context, traceID string) context.Context) TimerTaskOption {
	return func(c *config) {
		if fn != nil {
			c.traceBridge = fn
		}
	}
}

// WithOnFailure 设置任务最终失败回调。
// 当任务重试次数用完后调用，可用于告警、埋点等；注意这是进程内的同步回调，
// 不是持久死信——Redis 后端（github.com/oekit/timertask/redis）会自动把最终
// 失败的任务写入 Redis 死信 ZSet，LocalBackend 没有持久死信。
// 默认仅记录日志。
func WithOnFailure(fn func(task *Task, err error)) TimerTaskOption {
	return func(c *config) {
		c.onFailure = fn
	}
}

// WithDeliveryMode 设置投递语义。默认 DeliveryAtMostOnce（与历史行为一致）。
// DeliveryAtLeastOnce 时可用 WithVisibilityTimeout 调整租约时长。
// 仅 Redis 后端（github.com/oekit/timertask/redis）生效；LocalBackend 为纯内存，
// 无持久投递语义。
func WithDeliveryMode(m DeliveryMode) TimerTaskOption {
	return func(c *config) { c.delivery = m }
}

// WithAtLeastOnce 开启可靠投递（等价 WithDeliveryMode(DeliveryAtLeastOnce)），
// visibilityTimeout 为 processing 租约时长（<=0 取默认 60s）。
// claim 后任务进入租约集，成功 Ack 删除；超时未 Ack 由回扫按 RetryCount 重投。
// handler 执行期间后台按 visibilityTimeout/3 周期续租——慢于 visibilityTimeout
// 的 handler 不会被回扫误判死亡而重复投递，无需把 handler 限制在租约时长内。
func WithAtLeastOnce(visibilityTimeout time.Duration) TimerTaskOption {
	return func(c *config) {
		c.delivery = DeliveryAtLeastOnce
		if visibilityTimeout > 0 {
			c.visibilityTimeout = visibilityTimeout
		}
	}
}

// WithVisibilityTimeout 设置 at-least-once 模式的租约时长（<=0 取默认 60s）。
func WithVisibilityTimeout(d time.Duration) TimerTaskOption {
	return func(c *config) {
		if d > 0 {
			c.visibilityTimeout = d
		}
	}
}

// applyOptions 应用选项并返回配置。
func applyOptions(opts []TimerTaskOption) config {
	cfg := config{
		workers:           defaultWorkers,
		retryCount:        defaultRetryCount,
		retryDelay:        defaultRetryDelay,
		buckets:           defaultBuckets,
		visibilityTimeout: defaultVisibilityTimeout,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// BackendConfig 是选项解析后的后端配置。
//
// 存在原因：TimerTaskOption 的底层类型 config 是未导出的，嵌套后端模块
// （github.com/oekit/timertask/redis，独立 module）无法直接解析选项。
// 通过本结构把解析结果交给嵌套模块，下游调用方只需改 import 路径，
// 选项写法（timertask.WithWorkers(4) 等）保持不变。
type BackendConfig struct {
	// Workers worker 数量。
	Workers int
	// RetryCount 任务重试次数。
	RetryCount int
	// RetryDelay 任务重试间隔。
	RetryDelay time.Duration
	// Buckets 分片桶数（仅 Redis 后端有效，本地后端忽略）。
	Buckets int
	// OnFailure 任务最终失败回调（可为 nil）。
	OnFailure func(*Task, error)
	// Delivery 投递语义。
	Delivery DeliveryMode
	// VisibilityTimeout at-least-once 模式的租约时长。
	VisibilityTimeout time.Duration
	// TraceExtractor Send 时从调用方 ctx 抽取 trace 落 Task.TraceID
	// （timertask#341；可为 nil）。OTel 场景注入 traceid 包的提取面。
	TraceExtractor func(ctx context.Context) string
	// TraceBridge 执行时把 Task.TraceID 回注 handler ctx（timertask#341；
	// 可为 nil）。OTel 场景注入 traceid.ContextWith 的偏应用形态。
	TraceBridge func(ctx context.Context, traceID string) context.Context
	// Clock 时钟抽象（#78/#152）：LocalBackend 与 Redis 后端的时间判断都走
	// 本接口，注入假时钟后「到点触发」场景不必真睡即可断言。nil 表示
	// SystemClock{}（调用方自行兜底）。
	Clock Clock
}

// ResolveOptions 解析选项并返回后端配置。
//
// 供嵌套后端模块使用；普通调用方用 NewLocalBackend 等构造函数即可，
// 无需直接调用本函数。
func ResolveOptions(opts ...TimerTaskOption) BackendConfig {
	cfg := applyOptions(opts)
	return BackendConfig{
		Workers:           cfg.workers,
		RetryCount:        cfg.retryCount,
		RetryDelay:        cfg.retryDelay,
		Buckets:           cfg.buckets,
		OnFailure:         cfg.onFailure,
		Delivery:          cfg.delivery,
		VisibilityTimeout: cfg.visibilityTimeout,
		Clock:             cfg.clock,
		TraceExtractor:    cfg.traceExtractor,
		TraceBridge:       cfg.traceBridge,
	}
}
