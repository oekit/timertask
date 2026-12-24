// wire_compat_test.go —— Redis 后端任务载荷 wire 格式兼容性回归。
//
// member 是 ZSet 里的 JSON 字节串（canonicalMember 序列化 Task）。滚动升级
// 窗口内「旧版本写入的 member 未消费、新版本消费」与「新版本写入、旧版本
// 消费」并存——载荷格式就是跨版本契约。本文件钉住两个方向：
//
//  1. 旧字节 → 新 struct：历史格式 member（无后加字段的字节串）解码不丢语义
//     （后加字段都必须 omitempty 或有稳定的零值口径，缺省解读归一）；
//  2. 新 struct → 字节：零值 Task 序列化的**键集合**恒定——未来新增字段必须
//     omitempty（零值不出现在字节里），否则滚动升级窗口内旧 reader 解新
//     字节虽不炸（json 忽略未知键），但语义面可能漂移；键集合门禁逼着
//     「加字段」这个动作在评审时显式回答兼容性问题。
package redis

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/oekit/timertask"
)

// goldenOldMember 历史格式 member 字节串（trace_id / retry_count / max_retry
// 加入之前的形态——那三个字段是后加的，旧版本写出的 member 就长这样）。
const goldenOldMember = `{"task_id":"t-1","create_time":1700000000,"end_time":1700000100,"action":"backup","param":"{}","extra":""}`

// TestOldMemberBytesDecodeIntoCurrentTask 旧字节 → 新 struct：全部稳定键
// 逐字段对位，后加字段落零值（缺省解读归一：MaxRetry=0 ⇒ 未指定 ⇒ 后端
// 默认重试次数；RetryCount=0；TraceID 空）。
func TestOldMemberBytesDecodeIntoCurrentTask(t *testing.T) {
	var task timertask.Task
	if err := json.Unmarshal([]byte(goldenOldMember), &task); err != nil {
		t.Fatalf("历史格式 member 必须可被当前版本解码: %v", err)
	}
	if task.ID != "t-1" || task.Action != "backup" || task.Param != "{}" {
		t.Fatalf("解码语义丢失: %+v", task)
	}
	if task.CreateTime != 1700000000 || task.EndTime != 1700000100 {
		t.Fatalf("时间字段解码错位: %+v", task)
	}
	if task.TraceID != "" || task.RetryCount != 0 || task.MaxRetry != 0 {
		t.Fatalf("后加字段应落零值（缺省解读归一）: %+v", task)
	}
}

// TestZeroTaskMarshalKeySetStable 新 struct → 字节：零值 Task 序列化的键
// 集合恒定（新字段必须 omitempty，零值不出键——键集合门禁）。
func TestZeroTaskMarshalKeySetStable(t *testing.T) {
	data, err := json.Marshal(&timertask.Task{})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	got := make([]string, 0, len(m))
	for k := range m {
		got = append(got, k)
	}
	slices.Sort(got)
	want := []string{"action", "create_time", "end_time", "extra", "max_retry", "param", "retry_count", "task_id"}
	if !slices.Equal(got, want) {
		t.Fatalf("零值 Task 的 wire 键集合漂移——新增字段必须 omitempty（滚动升级窗口内旧 reader 的兼容契约）:\n got = %v\nwant = %v", got, want)
	}
}

// TestCanonicalMemberRetryTriState canonicalMember 的 MaxRetry 三态钉：
// 0（未指定）⇒ 后端默认；负数（显式不重试）⇒ 原样保留——此前先
// NormalizeRetry 再补缺省把三态塌成两态，「只执行一次」的任务在 wire 上
// 被烤成后端默认，实际被重试多次（两后端语义分叉，local 无此问题）。
func TestCanonicalMemberRetryTriState(t *testing.T) {
	b := &RedisBackend{retryCount: 3}
	cases := []struct {
		name string
		in   int
		want int
	}{
		{"unspecified-defaults", 0, 3},
		{"explicit-kept", 5, 5},
		{"negative-no-retry-kept", -1, -1},
	}
	for _, tc := range cases {
		member, err := b.canonicalMember(&timertask.Task{ID: "t-3", EndTime: 1, MaxRetry: tc.in})
		if err != nil {
			t.Fatalf("%s: canonicalMember: %v", tc.name, err)
		}
		var back timertask.Task
		if err := json.Unmarshal([]byte(member), &back); err != nil {
			t.Fatalf("%s: decode: %v", tc.name, err)
		}
		if back.MaxRetry != tc.want {
			t.Fatalf("%s: wire 上的 MaxRetry = %d, want %d（member=%s）", tc.name, back.MaxRetry, tc.want, member)
		}
	}
}

// TestCanonicalMemberStableAcrossResend member 字节稳定性对负 MaxRetry
// 同样成立（#188「同拍重发 = 同 member」不因三态保留而破）。
func TestCanonicalMemberStableAcrossResend(t *testing.T) {
	b := &RedisBackend{retryCount: 3}
	task := &timertask.Task{ID: "t-4", EndTime: 1700000300, Action: "notify", MaxRetry: -1}
	m1, err := b.canonicalMember(task)
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	m2, err := b.canonicalMember(task)
	if err != nil {
		t.Fatalf("canonicalMember resend: %v", err)
	}
	if m1 != m2 {
		t.Fatalf("同任务重发字节不稳定：\n m1=%s\n m2=%s", m1, m2)
	}
}

// TestCanonicalMemberRoundTrip canonicalMember 产物可被当前版本解码回语义
// 等价的 Task（Send 面与消费面的最小闭环）。
func TestCanonicalMemberRoundTrip(t *testing.T) {
	b := &RedisBackend{retryCount: 3}
	orig := &timertask.Task{
		ID:       "t-2",
		EndTime:  1700000200,
		Action:   "cleanup",
		Param:    `{"k":"v"}`,
		MaxRetry: -1, // 显式不重试——负数语义经 wire 往返不得丢失
	}
	member, err := b.canonicalMember(orig)
	if err != nil {
		t.Fatalf("canonicalMember: %v", err)
	}
	var back timertask.Task
	if err := json.Unmarshal([]byte(member), &back); err != nil {
		t.Fatalf("canonical member 解码失败: %v（member=%s）", err, member)
	}
	if back.ID != "t-2" || back.Action != "cleanup" {
		t.Fatalf("往返语义丢失: %+v", back)
	}
	if back.MaxRetry != -1 {
		t.Fatalf("MaxRetry 负数语义（不重试）经 wire 往返丢失: %+v", back)
	}
}
