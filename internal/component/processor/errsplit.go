package processor

import (
	"sync/atomic"

	"github.com/warpstreamlabs/bento/internal/message"
)

// fork 新增：出错的消息单独成批。
//
// 流水线的 error_output 只看每批第一条判断整批是否出错，所以要求处理器输出的
// 每一批要么全部带错误、要么全部不带。处理器包装层（auto_observed.go）在
// ProcessBatch 前后各读一次 message.ErrorSeq()，变化了（这一批里有消息被打上错误
// 标记，不论走的是 SetError、Copy().SetError 还是 MarkErr）才调用 SplitErrored；
// 没有错误时每批只多两次原子读。parallel 也被同一个包装层包着，子处理器的错误
// 同样会被发现。
//
// 默认不启用，保持 Bento 原行为；流水线配置了 error_output 或设置了未路由错误
// 回调时启用（进程级）。

var errorSplitEnabled atomic.Bool

// EnableErrorSplit 启用出错消息拆批（进程级，不可关闭）。
func EnableErrorSplit() { errorSplitEnabled.Store(true) }

// ErrorSplitEnabled 报告是否已启用出错消息拆批。
func ErrorSplitEnabled() bool { return errorSplitEnabled.Load() }

// SplitErrored 把每一批按"连续的出错 / 不出错消息"切成多批：消息的整体顺序
// 不变，只改变批的边界。没有混合的批原样保留。
func SplitErrored(batches []message.Batch) []message.Batch {
	out := make([]message.Batch, 0, len(batches)+1)
	for _, b := range batches {
		start := 0
		for i := 1; i < len(b); i++ {
			if (b[i].ErrorGet() != nil) != (b[i-1].ErrorGet() != nil) {
				out = append(out, b[start:i:i])
				start = i
			}
		}
		if start == 0 {
			out = append(out, b)
		} else {
			out = append(out, b[start:])
		}
	}
	return out
}

// splitIfErrored 在 seq 之后有消息被打上错误标记、且已启用时拆批。
func splitIfErrored(seq uint64, batches []message.Batch) []message.Batch {
	if message.ErrorSeq() == seq || !ErrorSplitEnabled() {
		return batches
	}
	return SplitErrored(batches)
}

// BatchErrored 返回一批的错误。按拆批约定只看第一条。
func BatchErrored(b message.Batch) error {
	if len(b) == 0 {
		return nil
	}
	return b[0].ErrorGet()
}
