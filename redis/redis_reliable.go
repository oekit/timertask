package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/oekit/logx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// processingKeyPattern 是 at-least-once 模式下的租约集（全局按 buzType）。
// score = 租约到期时间（Unix 秒）。
const processingKeyPattern = "{timertask.%s}.processing"

// retryCountKeyPattern 是租约回投重试计数的 hash（#188）：field =
// "<task_id>:<end_time>"，value = 该任务累计经历的租约到期回投次数。
//
// retry_count 必须移出 ZSet member：member 的去重键是整个字节串，
// 回投路径把 retry_count+1 写回 member 会与 Send 产出的 member 差一个
// 字段 ⇒ 同一任务同 fire_ts 两条条目 ⇒ 业务 handler 双跑（#76 的
// 「同拍重发 = 同 member」不变量在回投路径失效）。member 归零携带
// retry_count（canonicalMember），计数单源在本 hash。
const retryCountKeyPattern = "{timertask.%s}.retry_count"

// 租约时长的默认值由父模块 timertask.WithAtLeastOnce / WithVisibilityTimeout
// 统一提供（经 timertask.ResolveOptions 下发），本模块不重复定义。

// retryCountKey 返回 retry-count hash 的 key。
func (b *RedisBackend) retryCountKey() string {
	return fmt.Sprintf(retryCountKeyPattern, b.buzType)
}

// retryCountField 返回任务在 retry-count hash 里的 field。带 end_time 维度：
// 同一 task_id 换 fire_ts 重投是「新的一轮预算」，字段天然隔离；终态
// （成功 / 死信）由 ackTask 统一 HDel 清理，不留孤儿字段。
func (b *RedisBackend) retryCountField(task *timertask.Task) string {
	return task.ID + ":" + strconv.FormatInt(task.EndTime, 10)
}

// claimLeaseScript 原子 claim：score 到期则从分片 ZSet 移入 processing 租约集。
//
// KEYS[1]=shard zset, KEYS[2]=processing
// ARGV[1]=member, ARGV[2]=now, ARGV[3]=lease deadline (unix sec)
var claimLeaseScript = goredis.NewScript(`
	local score = redis.call('zscore', KEYS[1], ARGV[1])
	if score and tonumber(score) <= tonumber(ARGV[2]) then
		redis.call('zrem', KEYS[1], ARGV[1])
		redis.call('zadd', KEYS[2], tonumber(ARGV[3]), ARGV[1])
		return 1
	else
		return 0
	end
`)

// requeueLeaseScript 原子回投：先 ZAdd 回分片 ZSet、再 ZRem 摘 processing 租约
// （#157，reapExpiredLeases 与 requeueClaim 两条回投路径共用同一原子面）。
//
// 「先回投成功再摘租约」不能靠同一条 pipeline 的命令顺序：go-redis
// Pipeline() 非 MULTI/EXEC、逐条独立执行，回投的 ZAdd 命令级失败（OOM /
// maxmemory 逐出 / WRONGTYPE）而摘租约的 ZRem 照常执行时，任务从分片 ZSet
// 与 processing 两边都被摘掉、不进死信——永久丢失，与 at-least-once
// 「可容忍重复、不容忍丢失」的承诺相悖（#150 只反转了顺序，堵不住这条腿）。
// 脚本内 redis.call 出错即中止（后续命令不执行、已执行命令不回滚）：
//   - ZAdd 失败 ⇒ ZRem 不执行，租约保留、下轮回扫再投（不丢）；
//   - ZAdd 成功后 ZRem 失败 ⇒ 任务暂留分片与 processing 两处，下轮回扫
//     重复回投（at-least-once 允许重复）。
//
// 两个半失败腿都不丢任务。
//
// KEYS[1]=shard zset, KEYS[2]=processing
// ARGV[1]=score (EndTime), ARGV[2]=回投 member（canonicalMember 规范化产出，
// 不携带真实 retry_count——计数在 retry-count hash，#188）,
// ARGV[3]=processing member（原租约 member）
var requeueLeaseScript = goredis.NewScript(`
	redis.call('zadd', KEYS[1], tonumber(ARGV[1]), ARGV[2])
	redis.call('zrem', KEYS[2], ARGV[3])
	return 1
`)

// reapLeaseScript 是租约到期回扫的单条原子脚本（#深挖）：把「ZSCORE 过期
// 复核（原子认领）+ retry_count HINCRBY + 回投/死信 + 摘租约」合并在同一
// 个 hash-tag（`{timertask.<buzType>}` 同 slot）Lua 脚本内。
//
// 此前流程是「ZRangeByScore 扫出 → HIncrBy → 回投/死信 → 摘租约」多条独立
// 命令：多实例并发回扫或停机窗口双入口（Start 与 reapLoop 各跑一遍）时，
// 两个回扫都会看到同一条过期租约，各自 HIncrBy +1（计数双跳），甚至一侧按
// 旧计数回投、另一侧按新计数进死信——死信与回投并存、任务双跑。脚本内
// redis.call 串行执行且首步先 ZSCORE 复核：首个脚本通过后已推进计数并摘掉
// processing，后续脚本看到 ZSCORE 缺失（或续租后 score > now）直接返回 0，
// 不会重复计数/重复死信/重复回投。
//
// ARGV[4]=expectedOldCount 是 Go 侧按旧计数预构造死信 member（含真实
// retry_count）的前提：脚本 HGET 复核实际计数须等于期望值才推进，否则返回
// {-1, current} 让调用方刷新前缀重试（正常并发下先赢家已摘租约，后来者走
// ZSCORE=0 分支，不会到这里）。HINCRBY 先于目标写入保持既有失败语义
// （目标写失败时租约保留、计数已推进，下轮重试收敛，不丢任务）。
//
// KEYS[1]=processing zset, KEYS[2]=shard zset, KEYS[3]=retry_count hash,
// KEYS[4]=dead letter zset
// ARGV[1]=processing member, ARGV[2]=now (unix sec), ARGV[3]=retry field,
// ARGV[4]=expected old count, ARGV[5]=maxRetry,
// ARGV[6]=requeue score (EndTime), ARGV[7]=requeue member (canonical),
// ARGV[8]=dead letter member (marshal task with real retry_count),
// ARGV[9]=dead score (unix sec), ARGV[10]=dead letter max length
// 返回 {status, count}: 0=未过期/已被认领（不做任何事），-1=计数已变（重试），
// 1=已回投，2=已进死信。
var reapLeaseScript = goredis.NewScript(`
	local score = redis.call('zscore', KEYS[1], ARGV[1])
	if not score or tonumber(score) > tonumber(ARGV[2]) then
		return {0, 0}
	end
	local cur = redis.call('hget', KEYS[3], ARGV[3])
	if not cur then
		cur = 0
	else
		cur = tonumber(cur)
	end
	if cur ~= tonumber(ARGV[4]) then
		return {-1, cur}
	end
	local count = redis.call('hincrby', KEYS[3], ARGV[3], 1)
	if count > tonumber(ARGV[5]) then
		redis.call('zadd', KEYS[4], tonumber(ARGV[9]), ARGV[8])
		redis.call('zremrangebyrank', KEYS[4], 0, -tonumber(ARGV[10]) - 1)
		redis.call('hdel', KEYS[3], ARGV[3])
		redis.call('zrem', KEYS[1], ARGV[1])
		return {2, count}
	else
		redis.call('zadd', KEYS[2], tonumber(ARGV[6]), ARGV[7])
		redis.call('zrem', KEYS[1], ARGV[1])
		return {1, count}
	end
`)

// reapPoisonLeaseScript 是毒丸租约回扫的原子脚本：ZSCORE 过期复核后原样写
// 死信 + 裁剪 + 摘租约，同一 hash-tag Lua 内完成，避免并发回扫重复写死信
// 或续租后误摘活跃租约。
//
// KEYS[1]=processing zset, KEYS[2]=dead letter zset
// ARGV[1]=poison member, ARGV[2]=now (unix sec), ARGV[3]=dead score,
// ARGV[4]=dead letter max length
var reapPoisonLeaseScript = goredis.NewScript(`
	local score = redis.call('zscore', KEYS[1], ARGV[1])
	if not score or tonumber(score) > tonumber(ARGV[2]) then
		return 0
	end
	redis.call('zadd', KEYS[2], tonumber(ARGV[3]), ARGV[1])
	redis.call('zremrangebyrank', KEYS[2], 0, -tonumber(ARGV[4]) - 1)
	redis.call('zrem', KEYS[1], ARGV[1])
	return 1
`)

func (b *RedisBackend) processingKey() string {
	return fmt.Sprintf(processingKeyPattern, b.buzType)
}

// deadLetterAckScript 原子「死信 ZAdd + 摘租约」（#197）：先写死信 ZSet
// （失败即中止，后续命令不执行），成功后裁剪并摘 processing 租约。
//
// 与 requeueLeaseScript 同一服务端原子纪律（#157）：四条「死信 + Ack」
// 此前是两条独立往返——死信写入被 bestEffortRedis 吞错后 Ack 照常执行，
// 毒丸/耗尽任务从 processing 摘除后三处皆无（不在分片、不在 processing、
// 不在死信），at-least-once「不容忍丢失」与「重试耗尽进持久死信」双双
// 击穿。脚本内出错中止的两个半失败腿都不丢：
//   - ZAdd 失败 ⇒ ZRem 不执行，租约保留、下轮回扫重试死信写入；
//   - ZAdd 成功后 ZRem 失败 ⇒ 任务暂留死信与 processing 两处，下轮回扫
//     重复死信（条目重复可接受）再摘，收敛不丢。
//
// KEYS[1]=dead letter zset, KEYS[2]=processing
// ARGV[1]=deadMember（死信条目字节）, ARGV[2]=score (unix sec),
// ARGV[3]=maxLen, ARGV[4]=leaseMember（processing 摘除用的原始字节）
//
// 两 member 刻意分开：耗尽路径的死信条目是 marshal(task)（含真实
// retry_count，#189「死信不得少报」），而 processing 里存的是字节稳定的
// 原始 member（#188 不携带真实计数）——混用会把死信退化成计数 0 的裸串。
var deadLetterAckScript = goredis.NewScript(`
	redis.call('zadd', KEYS[1], tonumber(ARGV[2]), ARGV[1])
	redis.call('zremrangebyrank', KEYS[1], 0, -tonumber(ARGV[3]) - 1)
	redis.call('zrem', KEYS[2], ARGV[4])
	return 1
`)

// deadLetterAck 执行死信+摘租约原子脚本；成功后顺手清 retry-count hash
// 字段（按 leaseMember 解析，毒丸解析不出时跳过——无 ID 可清）。失败返回
// error：调用方**不得再摘租约**（保留租约等下轮回扫重试），这是 #197 的
// 核心契约。
func (b *RedisBackend) deadLetterAck(ctx context.Context, op, deadMember, leaseMember string) error {
	deadKey := fmt.Sprintf(deadLetterKey, b.buzType)
	// 限时 best-effort 防黑洞（同 deadLetterWrite 纪律）：超窗放弃并把
	// error 交回调用方——租约保留、下轮回扫重试，绝不「吞错后照常摘」。
	err := bestEffortRedisTimeout(op, bestEffortTimeout, func(ctx context.Context) error {
		return deadLetterAckScript.Run(ctx, b.client,
			[]string{deadKey, b.processingKey()},
			deadMember, b.now().Unix(), deadLetterMaxLen, leaseMember).Err()
	})
	if err != nil {
		return err
	}
	b.hdelRetryCount(ctx, leaseMember)
	b.hdelTrace(ctx, leaseMember)
	return nil
}

// deadLetterTaskAck 是任务形态（非毒丸）路径的收口：死信条目用
// marshal(task)（含真实 retry_count，#189），摘租约用原始字节（#188）。
// marshal 失败返回 error——调用方不摘租约（task 是纯数据结构，实际不可达；
// 即便发生也宁可回扫循环也不静默丢）。
func (b *RedisBackend) deadLetterTaskAck(ctx context.Context, op string, task *timertask.Task, leaseMember string) error {
	data, err := json.Marshal(task)
	if err != nil {
		log.Error("dead letter marshal failed", "taskID", task.ID, logx.ErrKey, err)
		return err
	}
	return b.deadLetterAck(ctx, op, string(data), leaseMember)
}

// hdelRetryCount 清理 retry-count hash 字段（ackTask 与 deadLetterAck 共用
// 收口）；member 解析不出任务时跳过（毒丸无 ID 可清）。
func (b *RedisBackend) hdelRetryCount(ctx context.Context, member string) {
	var task timertask.Task
	if err := json.Unmarshal([]byte(member), &task); err == nil && task.ID != "" {
		if err := b.client.HDel(ctx, b.retryCountKey(), b.retryCountField(&task)).Err(); err != nil {
			log.Error("ack HDel retry count failed", "taskID", task.ID, logx.ErrKey, err)
		}
	}
}

// ackTask 在 handler 成功（或终态死信）后删除租约记录，并顺手清掉
// retry-count hash 字段（#188）：两条终态路径（worker 侧成功/死信、回扫侧
// 死信）共用本收口，避免孤儿计数残留。毒丸 member 解析不出任务时跳过
// HDel——无 ID 可清，hash 字段本来也没建过。
func (b *RedisBackend) ackTask(ctx context.Context, member string) {
	if err := b.client.ZRem(ctx, b.processingKey(), member).Err(); err != nil {
		log.Error("ack ZRem failed", "member", member, logx.ErrKey, err)
	}
	b.hdelRetryCount(ctx, member)
	b.hdelTrace(ctx, member)
}

// claimTaskWithLease 将到期任务原子移入 processing 租约集。
// 返回 true 表示本实例 claim 成功。
func (b *RedisBackend) claimTaskWithLease(ctx context.Context, shardKey, member string, now int64) (bool, error) {
	result, err := claimLeaseScript.Run(ctx, b.client, []string{shardKey, b.processingKey()},
		member, now, b.leaseDeadline(now)).Int()
	if err != nil {
		return false, err
	}
	return result > 0, nil
}

// leaseDeadline 计算租约到期时间（Unix 秒）：now + visibilityTimeout
// （秒级整除丢弃亚秒部分——租约集 score 是秒精度）。
//
// 短租补偿：配置不足 2s 时按 2s 计。score 的比较（回扫 ZRangeByScore
// Max=now）也是整秒粒度——若租约长度只领先 now 整 1 秒，续租间隔 < 1s 时
// 「上一次续租 → 本次回扫」之间跨过一个秒边界就会让 score == now，
// 活跃租约被误判过期重投。长度 ≥ 2s 保证跨边界后仍严格大于 now。
func (b *RedisBackend) leaseDeadline(now int64) int64 {
	secs := int64(b.visibilityTimeout / time.Second)
	return now + max(secs, 2)
}

// renewLoop 在 handler 执行期间周期续租（#93/#95）：把 processing 集中
// 本 member 的租约 deadline 推到 now+visibilityTimeout。
//
// 此前 claim 后租约永不续期：跑得比 visibilityTimeout 慢但最终成功的
// handler 到点必被 reapExpiredLeases 重投（RetryCount++），另一实例立刻
// 再 claim——**必现**重复投递，且首次成功后的 Ack 拦不住已重投的副本。
// 续租后「租约到期 = 持有者已死」的推断才真正成立（活着的持有者会心跳）。
//
// ZAddArgs 用 XX（仅更新已存在的 member）：租约已被 Ack（ZRem）或被回扫
// 摘除后，迟到的续租不会把 member 复活成孤儿租约。
//
// 续租调用限时（#122）：本循环位于 worker 的**关键退出路径**上——processTask
// 收尾要 join 本循环，裸 ZAddArgs 阻塞在黑洞（网络分区而非拒连）里时 join
// 只能等客户端 ReadTimeout 解救：持续黑洞下每个任务收尾都被拖一截
// ReadTimeout（吞吐塌方），优雅停机时所有 worker 的退出 defer 同时被卡。
// 与 Ack/死信同一纪律：收尾路径上的 Redis 调用必须限时。限时取
// min(2s, interval)——正常续租是单命令毫秒级返回；超窗放弃不破坏语义：
// 租约交给回扫兜底（at-least-once 退化为旧行为，不会丢）。join 因此有界：
// 至多等一个限时窗口。
func (b *RedisBackend) renewLoop(ctx context.Context, member string, stop <-chan struct{}) {
	// 续租周期取租约的 1/3（与回扫周期同比例）：任一跳的抖动都不会让
	// deadline 落后于 now。
	interval := max(b.visibilityTimeout/3, 20*time.Millisecond)
	renewTimeout := min(interval, 2*time.Second)
	// 单飞闸（#122）：限时是弃子实现——被放弃的调用还会卡在客户端里直到
	// 客户端自身的 ReadTimeout。interval 远小于 ReadTimeout 的配置下，若不
	// 设闸，每个 tick 都会再弃一个卡死的调用，堆积弃子 goroutine 与连接。
	// 闸保证同一时刻至多一个在途续租调用：在途未归（卡死中）时后续 tick
	// 直接跳过。闸的释放在**真实调用**返回时（含被弃子后迟到的返回），
	// 而不是弃子判定时。
	var inFlight atomic.Bool
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !inFlight.CompareAndSwap(false, true) {
				continue
			}
			if err := bestEffortRedisTimeout("lease_renew", renewTimeout, func(callCtx context.Context) error {
				defer inFlight.Store(false)
				return b.client.ZAddArgs(callCtx, b.processingKey(), goredis.ZAddArgs{
					XX: true,
					Members: []goredis.Z{{
						Score:  float64(b.leaseDeadline(b.now().Unix())), // #152
						Member: member,
					}},
				}).Err()
			}); err != nil {
				// 续租失败只记日志：下个周期重试；连续失败到租约真正过期时，
				// 由回扫兜底重投（at-least-once 语义退化为旧行为，不会丢）。
				log.Error("lease renew failed", "member", member, logx.ErrKey, err)
			}
		}
	}
}

// reapExpiredLeases 把租约到期的任务按 RetryCount 重投回分片 ZSet。
// 崩溃前未 Ack 的任务由本回扫捡回，实现 at-least-once（可容忍重复，调用方幂等）。
//
// 每条任务的处理收敛为单个 Lua 原子脚本（reapLeaseScript /
// reapPoisonLeaseScript）：过期复核、计数推进、回投/死信与摘租约同脚本
// 完成，多实例并发回扫或停机双入口下计数只 +1、死信不重复、回投不残留租约。
func (b *RedisBackend) reapExpiredLeases(ctx context.Context) {
	now := b.now().Unix() // #152：过期判定走注入时钟
	pkey := b.processingKey()
	// #432：下限 -inf——负 score 的租约同样按「已到期」参与回扫，不落扫描区间外。
	members, err := b.client.ZRangeByScore(ctx, pkey, &goredis.ZRangeBy{
		Min:    "-inf",
		Max:    fmt.Sprintf("%d", now),
		Offset: 0,
		Count:  defaultBatch,
	}).Result()
	if err != nil {
		if err != goredis.Nil {
			log.Error("reap ZRangeByScore error", logx.ErrKey, err)
		}
		return
	}
	for _, member := range members {
		task := b.parseTask(member)
		if task == nil {
			// #175：毒丸租约不能静默丢弃——原样进死信再摘租约止损。
			// #深挖：死信+摘租约走同一 ZSCORE 复核原子脚本，失败时租约保留。
			if err := b.reapPoisonLease(ctx, member, now); err != nil {
				log.Error("dead letter poison ack failed, lease kept for retry",
					"member", member, logx.ErrKey, err)
			}
			continue
		}
		// #433：trace 走独立 hash——回扫解码后按 member 恢复（死信条目保真；
		// 回投 member 由 canonicalMember 产出，trace 仍不进 member 身份）。
		b.restoreTrace(ctx, task, member)
		// 负数 MaxRetry 表示「不重试」，与 worker 侧 processTask 的归一口径
		// 一致（否则同一份任务在两条路径上的重试语义会分叉）。归一单源
		// （#169）：根包导出的 timertask.NormalizeRetry。
		timertask.NormalizeRetry(task)

		field := b.retryCountField(task)
		oldCount, err := b.client.HGet(ctx, b.retryCountKey(), field).Int64()
		if err != nil && err != goredis.Nil {
			log.Error("reap get retry count failed", "taskID", task.ID, logx.ErrKey, err)
			continue
		}
		if err == goredis.Nil {
			oldCount = 0
		}

		// 计数竞争/失败重试最多几轮；正常并发回扫的后来者会在脚本里走
		// ZSCORE 缺失分支返回 0，不需要重试。
		for range 4 {
			expected := oldCount
			nextCount := expected + 1
			requeueMember, mErr := b.canonicalMember(task)
			if mErr != nil {
				log.Error("reap marshal failed", "taskID", task.ID, logx.ErrKey, mErr)
				break
			}
			var deadMember string
			if nextCount > int64(task.MaxRetry) {
				deadTask := *task
				deadTask.RetryCount = int(nextCount)
				data, jErr := json.Marshal(&deadTask)
				if jErr != nil {
					log.Error("reap dead letter marshal failed", "taskID", task.ID, logx.ErrKey, jErr)
					break
				}
				deadMember = string(data)
			}

			status, count, sErr := b.reapLeaseAtomic(ctx, task, member, requeueMember, deadMember, expected, now)
			if sErr != nil {
				log.Error("reap lease script failed, lease kept for retry",
					"taskID", task.ID, logx.ErrKey, sErr)
				break
			}
			switch status {
			case 0:
				// 租约已被并发回扫认领或续租未过期：无事可做。
			case -1:
				// retry_count 已被并发路径推进（如失败重试留下的增量）：
				// 刷新期望值后再试，保证 deadMember 里的计数与脚本一致。
				oldCount = count
				continue
			case 1:
				task.RetryCount = int(count)
				log.Warn("lease expired, task requeued", "taskID", task.ID, "retryCount", task.RetryCount)
			case 2:
				task.RetryCount = int(count)
				// 判定「重试次数耗尽」**不能**再加 `task.MaxRetry > 0` 的守卫：
				// MaxRetry<=0 时该守卫会让本分支永远不可达 ⇒ 租约到期后任务被
				// 无限重投（既不进死信、也不停止）——而 worker 侧对同一份任务
				// 早就判过「执行一次、不重试」了。
				log.Error("lease requeue exhausted", "taskID", task.ID, "retryCount", task.RetryCount)
				if b.onFailure != nil {
					b.onFailure(task, pkgerrors.Newf("lease expired after %d attempts", task.RetryCount))
				}
			}
			break
		}
	}
}

// reapLeaseAtomic 执行单条任务的租约回扫原子脚本。
func (b *RedisBackend) reapLeaseAtomic(ctx context.Context, task *timertask.Task, leaseMember, requeueMember, deadMember string, expected, now int64) (status, count int64, err error) {
	res, err := reapLeaseScript.Run(ctx, b.client, []string{
		b.processingKey(),
		b.taskKey(task.ID),
		b.retryCountKey(),
		fmt.Sprintf(deadLetterKey, b.buzType),
	},
		leaseMember, now, b.retryCountField(task), expected, task.MaxRetry,
		task.EndTime, requeueMember, deadMember, now, deadLetterMaxLen,
	).Slice()
	if err != nil {
		return 0, 0, err
	}
	if len(res) < 2 {
		return 0, 0, pkgerrors.Newf("reap lease script returned %d values, want 2", len(res))
	}
	status, ok := res[0].(int64)
	if !ok {
		return 0, 0, pkgerrors.Newf("reap lease script status type %T", res[0])
	}
	count, ok = res[1].(int64)
	if !ok {
		return 0, 0, pkgerrors.Newf("reap lease script count type %T", res[1])
	}
	return status, count, nil
}

// reapPoisonLease 执行毒丸租约原子回扫脚本。
func (b *RedisBackend) reapPoisonLease(ctx context.Context, member string, now int64) error {
	return reapPoisonLeaseScript.Run(ctx, b.client, []string{
		b.processingKey(),
		fmt.Sprintf(deadLetterKey, b.buzType),
	}, member, now, now, deadLetterMaxLen).Err()
}

// requeueLeasesOnShutdown 停机时把本地 processing 中属于本进程可能未完成的
// 租约任务提前摘掉并回投（best-effort）。任一实例的回扫也能捡到，这里是加速。
//
// 整轮回扫限时 requeueShutdownWindow（#121）：reapExpiredLeases 内部是
// ZRangeByScore + 逐 member 串行 pipeline，黑洞（网络分区）下 N 个租约原本
// 会串行阻塞到 N×ReadTimeout，把 Start 退出路径挂死。限时是真实墙钟约束
// （go-redis 默认丢弃调用方 ctx deadline，裸 WithTimeout 是虚构的），套
// bestEffortRedisTimeout（select + 弃子 goroutine）实现。超窗放弃不破坏
// 语义：租约仍在 processing 集里，由任意实例的 reapLoop 按到期时间兜底捡回。
func (b *RedisBackend) requeueLeasesOnShutdown() {
	_ = bestEffortRedisTimeout("requeue_leases_shutdown", requeueShutdownWindow, func(ctx context.Context) error {
		b.reapExpiredLeases(ctx)
		return nil
	})
}

// reapLoop 周期回扫过期租约。
func (b *RedisBackend) reapLoop(ctx context.Context) {
	// 回扫周期取租约的 1/3，避免过期任务长时间滞留
	interval := max(b.visibilityTimeout/3, time.Second)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stopChan:
			return
		case <-ticker.C:
			b.reapExpiredLeases(ctx)
		}
	}
}
