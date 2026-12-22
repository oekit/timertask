// Package local 提供纯本地的 cron 调度器：按 cron 表达式触发任务。
//
// 零外部中间件、零 Redis 依赖——依赖面只有标准库与
// github.com/oekit/pkg/timex/cron（cron 表达式解析复用 oekit 矩阵的实现，
// 不重复造轮子）。适合纯 Go 嵌入式服务形态（CGO_ENABLED=0 静态链接、
// SQLite 落盘、零外部中间件）——这类形态用不了 Redis 后端，
// 但仍需要「到点自动干活」的能力。
//
// # 与根包的关系
//
// 本包是 github.com/oekit/timertask 的子包（同模块），import 根包仅限
// Clock 别名归一（#78，clock.go 嵌入根包定义——单一事实源）与模块内
// 单源 internal/gosafe（#168）；根包不 import 本包。需要「延迟队列」
// （投递到未来某时刻）而不是「cron 触发」时，用根包的 LocalBackend。
//
// # 语义（明确约定）
//
// 并发度：
//
//   - Config.Concurrency 是全局并发度（同时执行的任务数上限），默认 1（严格串行）。
//   - 同一 spec 的触发始终串行（自身永不重叠）：上一轮没跑完时，
//     新的触发进入该 spec 的待执行队列。
//
// 错过触发点（进程停机、时钟跳变、上一轮未跑完）：
//
//   - Config.CatchUp = CatchUpSkip（默认）：只执行最近的一个触发点，
//     其余错过点全部跳过；待执行队列里的旧触发会被新触发替换
//     （同一 spec 最多积压 1 个）——不会因为任务慢而无限堆积。
//   - Config.CatchUp = CatchUpAll：所有错过的触发点按时间顺序逐一补跑。
//
// 进程退出：
//
//   - Stop 不打断正在执行的任务：任务的 ctx 不会被取消，Stop 等待它们结束；
//     Stop 的等待上限由调用方给的 ctx 决定，超时返回 ctx.Err()，
//     任务继续跑完（Go 无法安全中断 goroutine）。
//   - Start 的 ctx 被取消时：调度立刻停止，任务的 ctx 同时被取消
//     （任务可自行感知并尽快退出），未开始的触发被丢弃。
//   - 两种情况下「未开始的触发」都会被丢弃——本地调度器不持久化。
//
// # 间隔计划（@every）的相位（#412）
//
// @every 解析为 ConstantDelaySchedule（固定间隔）。调度器把它的触发点对齐到
// 以 Unix epoch（UTC）为原点的固定网格（delay 的整数倍，如 @every 30s 落在
// 每分 :00/:30）：首个触发点 = 网格上严格晚于装配时刻的下一拍。因此：
//
//   - 多副本错开启动/装配同一 spec，仍得到完全相同的触发点序列——配合
//     cron 包的跨实例互斥（锁键 = planID + 触发点）同一拍只执行一次；
//     此前相位按各副本装配时刻起算，副本间相位永久错开，频率≈副本数×；
//   - 装配/重启不补跑装配前错过的网格拍点（从网格基准起算），CatchUp 语义同前；
//   - 固定字段 cron（* * * * * / 0 3 * * *）本就按 wall-clock 表达式对齐，不受影响。
//
// 重复注册：
//
//   - 同一个 spec 重复 Schedule 返回 ErrDuplicateSpec（不静默覆盖：
//     覆盖会悄悄丢掉原处理函数）。要换处理函数请先 Unschedule。
//
// # 业务键形态（动态条目管理，#129）
//
// spec 键形态是**静态注册表**：键即表达式、重复注册报错、改表达式要先
// Unschedule 旧键——调用方得自己记 spec→业务标识的映射。调度平台形态的
// 消费方（按任务 ID upsert、任务启停/改表达式时同步调度计划、多实例按
// DB 期望集对账）请用业务键形态（与 spec 键形态并存不互通）：
//
//		sched.ScheduleFor("task-42", "0 9 * * 1-5", fn)  // 按 key upsert
//		sched.UnscheduleFor("task-42")                   // 按 key 注销
//		sched.Reconcile([]local.Entry{                   // 收敛到 DB 启用集
//			{Key: "task-42", Spec: "0 9 * * 1-5", Task: fn},
//			{Key: "task-43", Spec: "@every 30s", Task: fn2},
//		})
//
//	  - 同 key 同 spec 重复 upsert 是**幂等空操作**（不重装，Task 以首次注册
//	    为准）。@every 自 #412 起触发点对齐 epoch 网格（见上文「间隔计划
//	    （@every）的相位」），重装也不会改变相位；换任务函数请先
//	    UnscheduleFor，或在 Reconcile 里变更指纹触发重装（Task 不可比，
//	    指纹只含 spec）；
//	  - Task 与 Reconcile 同口径（#155）：spec 未变的幂等空操作忽略 Task
//	    （ScheduleFor(key, spec, nil) 的纯表达式 upsert 可用），需要安装/
//	    重装（新 key / 改 spec）才要求 Task 非 nil；
//	  - 同 key 改 spec ⇒ 摘旧装新（旧表达式立即停止触发）；
//	  - Reconcile 单条 spec 失败不阻断其余条目的收敛（错误逐条汇总），
//	    期望集内 key 重复 fail-closed（不做任何变更并报错）。
//
// # 示例
//
//	sched, err := local.New(local.Config{Concurrency: 2})
//	if err != nil {
//		return err
//	}
//	if err := sched.Schedule("0 9 * * 1-5", func(ctx context.Context, at time.Time) error {
//		return report(ctx)
//	}); err != nil {
//		return err
//	}
//	go func() { _ = sched.Start(ctx) }()
//	defer sched.Stop(context.Background())
//
// 生命周期: Experimental
package local
