package service

import (
	"context"

	"github.com/warpstreamlabs/bento/internal/component"
)

// CopyIndex 返回并发副本编号（fork）：输出 max_in_flight 大于 1 时是写入协程的序号，
// parallel 处理器 cap 大于 1 时是这一批里处理该消息的协程序号。没有并发时返回 false。
// 组件可以在 Write/WriteBatch/Process 里用它把日志写成 "名字.N"。
func CopyIndex(ctx context.Context) (int, bool) {
	return component.CopyIndex(ctx)
}
