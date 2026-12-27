package redis

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	mrand "math/rand"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	"github.com/oekit/timertask"
	goredis "github.com/redis/go-redis/v9"
)

// ShardOption 配置 ShardManager 的可选参数（函数选项模式，XxxOption 纪律）。
type ShardOption func(*shardOptions)

// shardOptions 是 ShardManager 的配置集合（New 时定版）。
type shardOptions struct {
	clock timertask.Clock
}

// WithShardClock 注入时钟（#260，#152 时间单源的补面）：心跳注册时间戳与
// 过期清理阈值走注入时钟——分片面的时间判断与 RedisBackend 的任务时间判断
// （#152 b.now()）同源，测试注入假时钟后心跳 TTL 判定/过期清理不必真睡即可
// 断言。nil/缺省取真实时钟（与 b.now 的零值兜底同口径；nil 参数 = 显式回退
// 默认值，不算非法）。
func WithShardClock(clock timertask.Clock) ShardOption {
	return func(o *shardOptions) { o.clock = clock }
}

// ShardManager 分片管理器。
// 负责心跳注册、一致性哈希分配分片。
type ShardManager struct {
	clientID    string
	buzType     string
	client      goredis.UniversalClient
	totalShards int
	myShards    []int
	mu          sync.RWMutex

	// 最近一次心跳是否成功。写路径故障（ZAdd 失败）时自己的旧条目
	// 仍留在 ZSET 中，若不做门控，下一拍 assignShards 会基于过期视图
	// 复活分片归属，恰好复现心跳失败清分片要防的双归属窗口。
	heartbeatOK atomic.Bool

	// clock 时钟抽象（#260）：心跳时间戳与过期清理阈值单源走 now()——
	// 分片面的时间判断不再绕开 #152 的时钟注入。nil 取真实时钟。
	// 心跳/分配的 ticker 节奏是循环调度约束（与 consumeRemoteLoop 的
	// 500ms ticker 同口径），维持真实时钟。
	clock timertask.Clock

	// 心跳配置
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration
}

// NewShardManager 创建分片管理器。
func NewShardManager(buzType string, client goredis.UniversalClient, totalShards int, opts ...ShardOption) *ShardManager {
	var o shardOptions
	for _, opt := range opts {
		opt(&o)
	}
	clientID := generateClientID()
	return &ShardManager{
		clientID:          clientID,
		buzType:           buzType,
		client:            client,
		totalShards:       totalShards,
		clock:             o.clock,
		heartbeatInterval: 300 * time.Millisecond,
		heartbeatTimeout:  5 * time.Second,
	}
}

// generateClientID 生成唯一的客户端 ID。
// 优先使用 crypto/rand；若失败（极罕见，如系统熵池耗尽），回退到时间戳+伪随机，
// 保证不会因随机源故障导致进程崩溃。
func generateClientID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		// 回退：crypto 不可用时用时间戳 + math/rand 保证唯一性，而非 panic
		// （#237：注释声称两者混合，实现只有时间戳——同纳秒启动的两实例
		// 会撞 ID。时间戳 ⊕ math/rand 混合。）
		binary.BigEndian.PutUint64(b, uint64(time.Now().UnixNano())^mrand.Uint64())
	}
	return hex.EncodeToString(b)
}

// StartHeartbeat 启动心跳注册。
func (s *ShardManager) StartHeartbeat(ctx context.Context) {
	ctx = contextx.OrBackground(ctx)
	ticker := time.NewTicker(s.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.heartbeat(ctx)
		}
	}
}

// now 返回注入时钟的当前时间（#260）：分片面的时间判断（心跳时间戳、过期
// 清理阈值）单源走这里，与 RedisBackend.now（#152）同一形态。
// nil 取真实时钟（零值兜底，与同包口径一致）。
func (s *ShardManager) now() time.Time {
	if s.clock == nil {
		return time.Now()
	}
	return s.clock.Now()
}

// heartbeat 注册心跳。
func (s *ShardManager) heartbeat(ctx context.Context) {
	key := s.heartbeatKey()
	now := s.now().UnixMilli() // #260：心跳时间戳与过期阈值走注入时钟

	// 使用 ZADD 注册心跳（score 为时间戳）
	_, err := s.client.ZAdd(ctx, key, goredis.Z{
		Score:  float64(now),
		Member: s.clientID,
	}).Result()
	if err != nil {
		log.Error("heartbeat failed, clearing shards to avoid dual-ownership", logx.ErrKey, err)
		// 心跳失败时清除分片分配并门控后续分配，防止其他客户端抢走分片后出现双归属。
		s.heartbeatOK.Store(false)
		s.mu.Lock()
		s.myShards = nil
		s.mu.Unlock()
		// #238：尽力摘除自己的注册条目——否则条目要等 heartbeatTimeout(5s)
		// 过期清理，期间其他实例的一致性哈希仍把分片路由给本实例（本实例
		// 已停消费 ⇒ 分片最长 5s 无人消费）。ZRem 失败回落到超时清理
		// （写路径故障下尽力而为）。
		if _, zerr := s.client.ZRem(ctx, key, s.clientID).Result(); zerr != nil {
			log.Warn("remove own heartbeat entry failed after heartbeat failure (fallback to TTL expiry)", logx.ErrKey, zerr)
		}
		return
	}
	s.heartbeatOK.Store(true)

	// 清理超时的心跳
	threshold := now - s.heartbeatTimeout.Milliseconds()
	_, err = s.client.ZRemRangeByScore(ctx, key, "0", strconv.FormatInt(threshold, 10)).Result()
	if err != nil {
		log.Error("cleanup heartbeat failed", logx.ErrKey, err)
	}
}

// StartAssign 启动分片分配。
func (s *ShardManager) StartAssign(ctx context.Context) {
	ctx = contextx.OrBackground(ctx)
	// 首次分配前先完成一次心跳：打开心跳门控（心跳失败则保持不分配，
	// 见 assignShards 的门控说明）
	s.heartbeat(ctx)

	// 立即分配一次
	s.assignShards(ctx)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.assignShards(ctx)
		}
	}
}

// assignShards 使用一致性哈希分配分片。
func (s *ShardManager) assignShards(ctx context.Context) {
	// 心跳门控：最近一次心跳失败（或尚未成功）时，ZSET 里自己的条目可能
	// 已经过期（写路径故障、读路径仍可用），此刻的分配结果不可信。
	// 跳过分配以维持心跳失败时的清空状态，直到心跳恢复。
	if !s.heartbeatOK.Load() {
		return
	}

	key := s.heartbeatKey()

	// 获取所有在线客户端
	members, err := s.client.ZRangeWithScores(ctx, key, 0, -1).Result()
	if err != nil {
		log.Error("get members failed", logx.ErrKey, err)
		return
	}

	// 提取客户端 ID 列表
	clients := make([]string, 0, len(members))
	for _, m := range members {
		if clientID, ok := m.Member.(string); ok {
			clients = append(clients, clientID)
		}
	}

	if len(clients) == 0 {
		return
	}

	// 排序确保一致性
	slices.Sort(clients)

	// 一致性哈希分配
	var myShards []int
	for shard := range s.totalShards {
		// 使用 FNV-1a 哈希分配（simpleHash）
		hash := simpleHash(s.buzType + "-" + strconv.Itoa(shard))
		idx := shardIndex(hash, len(clients))
		if clients[idx] == s.clientID {
			myShards = append(myShards, shard)
		}
	}

	s.mu.Lock()
	s.myShards = myShards
	s.mu.Unlock()
}

// GetMyShards 获取当前负责的分片列表。
func (s *ShardManager) GetMyShards() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]int, len(s.myShards))
	copy(result, s.myShards)
	return result
}

// GetClientID 获取客户端 ID。
func (s *ShardManager) GetClientID() string {
	return s.clientID
}

func (s *ShardManager) heartbeatKey() string {
	return fmt.Sprintf(heartbeatKey, s.buzType)
}

// simpleHash 使用 FNV-1a 计算哈希，分布更均匀。
//
// 这是客户端分配哈希：按「buzType-分片号」把分片派给在线实例（归属面分配）。
// 与 redis/redis.go taskKey 的任务放置哈希（crc32 按任务 ID 路由分片键，
// 数据面）**刻意不同函数**——用途不同、不要求同哈希；改动任一前先读另一处，
// 勿使任务放置与实例分配视图漂移（#285）。
func simpleHash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// shardIndex 由哈希值算出客户端下标（取值恒在 [0, n)）。
//
// **不能把 uint32 强转成 int 再取模**：32 位平台上 int 是 32 位有符号数，
// uint32 值大于 MaxInt32 时转换按位截断成**负数**（约一半的概率）⇒
// 负数取模在 Go 里仍是负数 ⇒ clients[idx] 越界 panic，整个分片分配
// goroutine 当场死亡（心跳门控还关着 ⇒ 分片永远分配不出来，实例静默
// 不消费任务）。
//
// 修法：先在 uint32 空间取模（结果恒非负），再转 int。
func shardIndex(hash uint32, n int) int {
	if n <= 0 {
		return 0
	}
	return int(hash % uint32(n))
}
