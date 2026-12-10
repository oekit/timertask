// Package gosafe 是本模块（根包 timertask、local、cron 三包）goSafe 的统一
// 出口。历史（#168）：此前同模块三份拷贝——logging.go / local/gosafe.go /
// cron/gosafe.go，local 与 cron 两份逐字相同，根包版仅少 stack 字段——先收
// 敛到本 internal 包；2026-11-30 再进一步（2026-11-30 深挖审计，pkg#628）：
// 实现体委托 pkg/gosafe.Go 单源（pkg/cache 内联版与本地版逐字同构归一），
// 本包保留模块内统一出口。
//
// 依赖纪律注记（原「不用 async.GoSafe」的理由仍然成立）：根模块的依赖面
// 刻意只有 github.com/oekit/pkg（纯 stdlib 嵌入式场景可用，见根包
// logging.go），不为一个 recover 拖进 concurrency 仓；pkg/gosafe 同属
// pkg 底座，引它不破纪律。redis 嵌套模块不受此约束，仍用 async.GoSafe。
//
// 生命周期: Experimental
package gosafe

import pkggosafe "github.com/oekit/pkg/gosafe"

// Go 启动一个 panic 安全的后台 goroutine：panic 在 goroutine 出口被就地
// recover 并记日志（panic 值 + 栈），进程不因单个后台任务出错被打死。
func Go(fn func()) {
	pkggosafe.Go(fn)
}
