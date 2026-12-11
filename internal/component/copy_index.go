package component

import "context"

// fork：副本编号。Bento 没有 Hop 那种"一个步骤开 N 个独立实例"的副本：并发写入的输出
// （max_in_flight）是一个输出实例里的 N 个常驻写入协程，parallel 处理器是一个处理器实例里
// 每批临时开的 N 个协程。这里把协程的序号放进 ctx 传给组件，组件写日志时可以显示成
// Hop 那样的 "名字.N"。只有并发数大于 1 时才设置；没有设置时 CopyIndex 返回 false。
//
// 语义和 Hop 不完全一样：输出的写入协程是常驻的，编号稳定；parallel 的协程每批重新分配，
// 编号只表示"这一批里第几个协程处理的"，不是固定的一部分数据。

type copyIndexKey struct{}

// WithCopyIndex 返回带副本编号的 ctx。
func WithCopyIndex(ctx context.Context, index int) context.Context {
	return context.WithValue(ctx, copyIndexKey{}, index)
}

// CopyIndex 返回 ctx 里的副本编号；没有设置时返回 false。
func CopyIndex(ctx context.Context) (int, bool) {
	if ctx == nil {
		return 0, false
	}
	i, ok := ctx.Value(copyIndexKey{}).(int)
	return i, ok
}
