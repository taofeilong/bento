package pipeline

import (
	"context"
	"sync"

	"github.com/warpstreamlabs/bento/internal/component/output"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/message"
)

// fork 新增：处理器错误通道。
//
// 约定：处理器输出的每一批要么全部带错误标记、要么全部不带（由处理器包装层
// 的 processor.SplitErrored 保证），所以这里只看每批第一条。
//
//   - 配了 error_output 的处理器执行后，出错的批交给它的错误输出，不再往下走；
//   - 执行配了 error_output 的处理器之前、以及链路末尾，若还有出错的批，就是
//     "未路由错误"：这一批不发出、不确认，调用 UnroutedHandlerKey 对应的回调；
//     没有设置回调时保持 Bento 原行为。
//
// 没配 error_output 的处理器后面不做任何检查。

// MetaProcessorError / MetaProcessorErrorLabel 是交给错误输出的消息上写入的
// 元数据：错误文本与出错处理器的 label。交出前会清除消息的错误标记。
const (
	MetaProcessorError      = "processor_error"
	MetaProcessorErrorLabel = "processor_error_label"
)

// UnroutedHandlerKey 是 manager 通用键值中未路由错误回调的键，值类型为
// func(error)。
type UnroutedHandlerKey struct{}

// Generics 是 manager 的通用键值（bundle.NewManagement 满足）。同一个流的所有组件共享。
type Generics interface {
	GetGeneric(key any) (any, bool)
	GetOrSetGeneric(key, value any) (actual any, loaded bool)
}

type stoppingKey struct{}

type stoppingSignal struct {
	once sync.Once
	ch   chan struct{}
}

func stoppingOf(g Generics) *stoppingSignal {
	v, _ := g.GetOrSetGeneric(stoppingKey{}, &stoppingSignal{ch: make(chan struct{})})
	return v.(*stoppingSignal)
}

// TriggerStopping 由流在开始优雅停止、输入已停止读取之后调用：因未路由错误持有的批此时
// 被 nack 释放（见 Processor.loop）。可重复调用。
func TriggerStopping(g Generics) {
	if g == nil {
		return
	}
	s := stoppingOf(g)
	s.once.Do(func() { close(s.ch) })
}

// Step 是处理器链中的一个处理器及其错误输出（没有时为 nil）。
type Step struct {
	Proc        processor.V1
	Label       string
	ErrorOutput output.Streamed
}

type stepPlan struct {
	// checkBefore：执行这一步前要检查（上一个检查点之后执行过没配错误输出的处理器）。
	checkBefore bool
	// route 非空表示这一步配了错误输出。
	route *errorOutput
}

type errorOutput struct {
	label string
	out   output.Streamed
	ch    chan message.Transaction
}

// NewRoutedProcessor 用带错误输出的处理器链构造流水线。generics 用于在出错时
// 读取未路由错误回调，为 nil 时不做末尾检查（与 NewProcessor 相同）。
func NewRoutedProcessor(steps []Step, generics Generics) (*Processor, error) {
	procs := make([]processor.V1, len(steps))
	for i, s := range steps {
		procs[i] = s.Proc
	}
	p := NewProcessor(procs...)
	p.generics = generics
	p.endCheck = generics != nil
	lookup := generics

	unchecked := false
	for i, s := range steps {
		if s.ErrorOutput != nil {
			processor.EnableErrorSplit()
			e := &errorOutput{label: s.Label, out: s.ErrorOutput, ch: make(chan message.Transaction)}
			if err := s.ErrorOutput.Consume(e.ch); err != nil {
				return nil, err
			}
			p.errOuts = append(p.errOuts, e)
			p.plan[i] = stepPlan{checkBefore: unchecked && lookup != nil, route: e}
			unchecked = false
			continue
		}
		unchecked = true
	}
	// 最后一步配了错误输出、之后没有其它处理器时，末尾不必再检查。
	if !unchecked && len(steps) > 0 && p.plan[len(steps)-1].route != nil {
		p.endCheck = false
	}
	return p, nil
}

// execute 依次执行处理器，返回交给主输出的批、交给错误输出的批，以及未路由错误。
// 返回的 err 非空时语义与 processor.ExecuteAll 相同（整批 nack）。
func (p *Processor) execute(ctx context.Context, msg message.Batch) (good []message.Batch, routed []target, unrouted error, err error) {
	batches := []message.Batch{msg}
	for i := 0; len(batches) > 0 && i < len(p.msgProcessors); i++ {
		plan := p.plan[i]
		if plan.checkBefore {
			if e := firstErrored(batches); e != nil {
				return nil, nil, e, nil
			}
		}

		var next []message.Batch
		for _, m := range batches {
			rMsgs, perr := p.msgProcessors[i].ProcessBatch(ctx, m)
			if perr != nil {
				return nil, nil, nil, perr
			}
			if ctx.Err() != nil {
				return nil, nil, nil, ctx.Err()
			}
			next = append(next, rMsgs...)
		}
		batches = next

		if plan.route != nil && firstErrored(batches) != nil {
			// 只有确实有出错的批时才重新整理，没有错误时不分配。
			kept := make([]message.Batch, 0, len(batches))
			for _, m := range batches {
				if processor.BatchErrored(m) != nil {
					routed = append(routed, target{batch: toErrorOutput(m, plan.route.label), ch: plan.route.ch})
					continue
				}
				kept = append(kept, m)
			}
			batches = kept
		}
	}
	if p.endCheck {
		if e := firstErrored(batches); e != nil {
			return batches, routed, e, nil
		}
	}
	return batches, routed, nil, nil
}

func (p *Processor) unroutedHandler() func(error) {
	if p.generics == nil {
		return nil
	}
	v, ok := p.generics.GetGeneric(UnroutedHandlerKey{})
	if !ok {
		return nil
	}
	fn, _ := v.(func(error))
	return fn
}

func firstErrored(batches []message.Batch) error {
	for _, b := range batches {
		if err := processor.BatchErrored(b); err != nil {
			return err
		}
	}
	return nil
}

// toErrorOutput 把出错的批交给错误输出前：错误文本与处理器 label 写进元数据，
// 清除错误标记，使错误输出自己的处理器链从干净状态开始。
func toErrorOutput(b message.Batch, label string) message.Batch {
	for _, part := range b {
		if err := part.ErrorGet(); err != nil {
			part.MetaSetMut(MetaProcessorError, err.Error())
			part.ErrorSet(nil)
		}
		part.MetaSetMut(MetaProcessorErrorLabel, label)
	}
	return b
}
