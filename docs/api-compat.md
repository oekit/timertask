# API 兼容策略与生命周期分级

> **口径单源**：三档分级、breaking 定义、`since`（承诺起点）复算公式、嵌套模块边界与 `symbols` `remove` 纪律统一见 [`oekit/matrix-tools/docs/api-lifecycle-guide.md`](https://github.com/oekit/matrix-tools/blob/main/docs/api-lifecycle-guide.md)；
> 本文件是其在本仓的实例化，字段语义以单源口径书为准。

本仓按 oekit 的 api-lifecycle 治理清单管理导出面稳定性：各模块的
`api-lifecycle.yaml` 是声明面，各包 package doc 的 `// 生命周期: <级别>` 标记是
可执行面，`matrix-tools/scripts/api_lifecycle_gate.py` 在 CI 对根模块与嵌套模块
各跑一次门禁，双向核对「清单 ↔ 包注释标记 ↔ 生产包集合」三处一致（新增包未
登记 / level 与标记不一致 / 标记缺失或重复 ⇒ 红），并开启 `--check-compat-doc`
核对本文承诺表与两份清单的 level / since 逐条一致。

## 三档定义

- **Experimental**：可随时改、删、拆，不承诺任何兼容；升级风险自负。适用于
  消费方为零、接口仍在演进，或测试辅助类的包。
- **Stable**：同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值
  默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为
  Experimental + 公告）再改——降级是承诺的兑现方式，不是违约。
- **Deprecated**：本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只
  发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段。

`breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号`。
修 bug（行为向文档已声明的语义收敛）不算 breaking。

## 本仓承诺

| 模块 | 包 | 级别 | since | 说明 |
|---|---|---|---|---|
| 根模块 | `.`（包名 `timertask`） | Experimental | v0.1.0 | 定时任务调度门面根包（Task/Send + 双投递语义 + 双后端接线）：生产消费方为零，不承诺兼容 |
| 根模块 | `cron` | Experimental | v0.2.23 | 动态 cron 装配（Reconcile 指纹 diff + 互斥 + 台账）：生产消费方为零，不承诺兼容 |
| 根模块 | `local` | Experimental | v0.6.1 | 本地/内存调度器（Scheduler 全集 + 假时钟注入面）：生产消费方为零，不承诺兼容 |
| 根模块 | `internal/gosafe` | Experimental | v0.2.23 | internal goSafe 统一出口，外部不可 import |
| 根模块 | `internal/reconcile` | Experimental | v0.2.23 | internal 两层 Reconcile 共享骨架，外部不可 import |
| redis | `.`（包名 `redis`） | Experimental | v0.2.0 | Redis 分布式定时任务后端（4 个 Lua 脚本原子语义）：生产消费方为零，不承诺兼容 |

`since`（承诺起点）的口径 = **当前级别承诺的起点**：最后一次已公告 breaking 的
**下一发布版**；从未 breaking 的包取首次落地的已发布版本（两份
`api-lifecycle.yaml` 台账同口径，本表逐条对齐台账）。嵌套模块走**自己的 tag
线**（`redis/vX.Y.Z`，台账剥前缀记 `vX.Y.Z`），拿顶层 `vX.Y.Z` 判嵌套模块会
得到错误的首现版本。复算方法：

```sh
# 根模块包（如 local）：
sha=$(git log --diff-filter=A --format=%H -- local | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -1

# 嵌套模块 redis（按 redis/ 前缀过滤）：
sha=$(git log --diff-filter=A --format=%H -- redis | tail -1)
git tag --contains "$sha" --sort=v:refname | grep -E '^redis/v[0-9]+\.[0-9]+\.[0-9]+$' | head -1
```

**cron / internal 双版本线追认自披露**：本仓 v0.2.x 补丁线与 v0.4.0+ minor 线
并行发车，cron / internal/gosafe / internal/reconcile 的首提交（2026-11-11 起）
落 main 早于 v0.2.23 切 tag（2026-12-02），故按口径书第二节复算命令
（`git tag --contains` 按 semver 序取首个）得出 v0.2.23——CHANGELOG 公告面
（cron 首发公告在 v0.4.0）与命令复算值并列写入台账 reason 供复核。

Stable 承诺覆盖：导出符号的存在性、签名、文档化的可观测语义。不覆盖：未导出
符号、内部实现、日志/错误文案的逐字措辞（除非 godoc 明确将其声明为契约）。

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号；两份清单的
`symbols` 段均为空。

## 分级依据（可复算）

消费方口径：oekit 工作区内除 timertask 自身外的全部 git 仓，逐仓扫 HEAD 源码里
`github.com/oekit/timertask`（含 `/redis` 子模块）的 import（生产 import 与
`_test.go` 分列；伞仓 `oekit/matrix.go` 的 BOM 元数据字符串不算 import）；
计数单位 = 消费方仓数 + import 文件数。跨 org 消费方按治理台账口径为零
（matrix-tools/scripts/cross_org_consumers.json 登记的候选仓零命中）。同仓
嵌套模块（redis）与父模块经 go.mod 地板的互相消费属模块边界内自用，不计外部
下游。本仓全部包实测 0 仓 / 0 import 文件 ⇒ 按口径书「生产消费方为零的包默认
标 Experimental」，两模块六个包一律 Experimental。

逐包 `since`（最后已公告 breaking 的下一发布版；从无 breaking 则取首次落地
发布版）：

- **根包 `.`**：根包导出面自 v0.1.0 落地无已公告 breaking（v0.6.1
  `Task.TraceID` / `WithTraceExtractor` / `WithTraceBridge` 属 additive 新增、
  缺省 nil 零行为）⇒ since **v0.1.0**。
- **cron**：v0.4.0 随 #159 首发，此后无已公告 breaking（v0.6.0 local.Clock
  归一 BREAKING 落 local 包，cron 仅测试注入面随迁）⇒ 按复算命令取首个含本包
  的已发布 tag **v0.2.23**（见上文追认自披露）。
- **local**：v0.5.0/v0.5.1 BREAKING（`local.Clock` 接口增 `NewTimer`）、
  v0.6.0 BREAKING（`local.Clock` 归一 `timex.Clock` 类型别名、`local.Timer`
  接口删除改 `*timex.Timer`、`Timer.C()` 改 `C` 字段、`SystemClock`/
  `FakeClock` 归一 pkg/timex 与 clocktest 单源，pkg#635 第三拍）为最后已公告
  breaking ⇒ 承诺自下一发布版 **v0.6.1** 起；v0.6.2 时钟漂移 TOCTOU 真修
  （#348）属收敛修复。
- **internal/gosafe / internal/reconcile**：`internal/` 包编译期即禁止模块外
  import，外部消费方恒为 0 ⇒ **Experimental**；`since` 按复算命令取首个含
  本包的已发布 tag **v0.2.23**。
- **redis `.`（嵌套模块）**：自 redis/v0.2.0 拆分首发（2026-10-19）以来本模块
  版本线（redis/vX.Y.Z）无已公告 breaking——redis/v0.5.0 版本线跃迁
  v0.2.26 → v0.5.0 纯版本号 + 地板、API 与行为零变化；redis/v0.2.23 随父模块
  v0.6.0 local.Clock BREAKING 零迁移（仅消费 Handler/TimerTaskOption 面）⇒
  **Experimental**，since 取首次落地发布版 **v0.2.0**。

> 口径边界：本表只统计 oekit 工作区内可复算的 Go import。矩阵外的下游若出现，
> 应先把该仓纳入同一口径统计，再按「有真实下游 + 接口面定型」评估晋升，而不是
> 凭感知把 Experimental 提前写成 Stable。

## 嵌套模块各自成册

`redis/` 自带 `go.mod`（module `github.com/oekit/timertask/redis`）与独立 tag
线（`redis/vX.Y.Z`），是**独立模块**：根模块清单不登记它的包，它有自己的
`redis/api-lifecycle.yaml`，CI 对两个模块各跑一次门禁（`for mod in . redis`；
判据按各自 `go.mod` 读 module 路径，replacement 只允许指向本模块内的符号），
`--check-compat-doc` 对嵌套模块自动向上查找本文件的承诺表（「模块」列为
`redis` 的行）。

## 维护纪律

- 新增生产包 ⇒ 同步登记对应模块的 `api-lifecycle.yaml` + 在 package doc 加
  标记，否则 CI 的 API Lifecycle job 判红；
- 包定级变更（升/降级）⇒ 同步改清单、包注释标记与本文档；
- 退役导出符号 ⇒ 源码标 `// Deprecated:` 并在清单 `symbols:` 段登记
  since/remove/reason/replacement，到期未删即门禁红；
- **嵌套模块发版与 `since` 核对**：每次嵌套模块发版前确认该版携带对应
  `api-lifecycle.yaml` 且 `since` 与实际发布版本线一致；
- **台账与本文档同 PR 改**：任一模块台账的 `since` 变更时，本文的汇总表必须
  同 PR 更新（registry#354 的教训）。
