package service

import (
	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/pipeline"
)

// MetaProcessorError 与 MetaProcessorErrorLabel 是交给处理器 error_output 的
// 消息上写入的元数据：错误文本、出错处理器的 label（fork 新增）。
const (
	MetaProcessorError      = pipeline.MetaProcessorError
	MetaProcessorErrorLabel = pipeline.MetaProcessorErrorLabel
)

// SetUnroutedErrorHandler 设置"未路由错误"回调（fork 新增）。
//
// 处理器出错、而这个处理器和它之后都没有 error_output 接住时，流水线不再把这
// 一批交给下游，也不确认，而是调用 fn 并等待流停止。没有设置回调时保持 Bento
// 原行为（出错的批照常交给下游）。
//
// 回调可能被多个处理器链并发调用，实现应只处理第一次。
func SetUnroutedErrorHandler(r *Resources, fn func(error)) {
	processor.EnableErrorSplit()
	r.mgr.SetGeneric(pipeline.UnroutedHandlerKey{}, fn)
}

// EnableProcessorErrorSplit 进程级打开"出错的消息单独成批"（fork 新增）。配置 error_output
// 或设置未路由错误回调时会自动打开；在构造任何流之前调用，可保证从第一批起就满足约定。
func EnableProcessorErrorSplit() {
	processor.EnableErrorSplit()
}

// MarkStreamFatal 标记任务已判定失败（fork 新增）。之后流开始优雅停止、输入已停止读取时，
// 输出的无限重试 / 断线重连循环放弃重试、nack 在途的批：auto_replay_nacks 的输入不提交位点、
// 不再重放，优雅停止不必等到超时。用户正常停止（没有标记）时不受影响。可重复调用。
func MarkStreamFatal(r *Resources) {
	if r == nil {
		return
	}
	component.MarkFatal(r.mgr)
}
