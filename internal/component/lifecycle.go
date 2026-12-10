package component

import "sync"

// fork 新增：流的生命周期信号，经 manager 通用键值在同一个流的所有组件间共享。
//
//   - stopping：流开始优雅停止、输入已停止读取（stream.Type.StopGracefully 触发）；
//   - fatal：任务已判定失败（service.MarkStreamFatal 触发）；
//   - abort：fatal 且 stopping。输出的无限重试/重连循环收到后放弃重试、nack 这一批：输入已
//     停止读取，auto_replay_nacks 的输入把它放回重试列表、不提交位点、也不会再重放，优雅停止
//     不必等到超时。只有 stopping 没有 fatal（用户正常停止）时不放弃，仍按原样重试。

// Generics 是 manager 的通用键值（bundle.NewManagement / *manager.Type 满足）。
type Generics interface {
	GetOrSetGeneric(key, value any) (actual any, loaded bool)
}

type lifecycleKey struct{}

type lifecycle struct {
	mu       sync.Mutex
	fatal    bool
	stopping bool
	stopCh   chan struct{}
	abortCh  chan struct{}
}

func lifecycleOf(g any) *lifecycle {
	gen, ok := g.(Generics)
	if !ok || gen == nil {
		return nil
	}
	v, _ := gen.GetOrSetGeneric(lifecycleKey{}, &lifecycle{stopCh: make(chan struct{}), abortCh: make(chan struct{})})
	return v.(*lifecycle)
}

func (l *lifecycle) update(fatal, stopping bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	wasAbort := l.fatal && l.stopping
	if stopping && !l.stopping {
		l.stopping = true
		close(l.stopCh)
	}
	if fatal {
		l.fatal = true
	}
	if !wasAbort && l.fatal && l.stopping {
		close(l.abortCh)
	}
}

// TriggerStopping 标记流开始优雅停止、输入已停止读取。g 不是 Generics 时什么都不做。
func TriggerStopping(g any) {
	if l := lifecycleOf(g); l != nil {
		l.update(false, true)
	}
}

// MarkFatal 标记任务已判定失败。
func MarkFatal(g any) {
	if l := lifecycleOf(g); l != nil {
		l.update(true, false)
	}
}

// StoppingChan 在流开始停止时关闭；g 不是 Generics 时返回 nil（永不就绪）。
func StoppingChan(g any) <-chan struct{} {
	if l := lifecycleOf(g); l != nil {
		return l.stopCh
	}
	return nil
}

// AbortChan 在"任务已失败且流开始停止"时关闭；g 不是 Generics 时返回 nil（永不就绪）。
func AbortChan(g any) <-chan struct{} {
	if l := lifecycleOf(g); l != nil {
		return l.abortCh
	}
	return nil
}
