package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/Jeffail/shutdown"

	"github.com/warpstreamlabs/bento/internal/batch"
	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/message"
)

// Processor is a pipeline that supports both Consumer and Producer interfaces.
// The processor will read from a source, perform some processing, and then
// either propagate a new message or drop it.
type Processor struct {
	msgProcessors []processor.V1

	// fork 新增：错误通道（见 routed.go）。plan 与 msgProcessors 一一对应。
	plan     []stepPlan
	errOuts  []*errorOutput
	endCheck bool
	generics Generics
	// failed 非空表示已发生未路由错误：之后收到的批一律 nack，不再处理。
	failed error

	messagesOut chan message.Transaction
	responsesIn chan error

	messagesIn <-chan message.Transaction

	shutSig *shutdown.Signaller
}

// NewProcessor returns a new message processing pipeline.
func NewProcessor(msgProcessors ...processor.V1) *Processor {
	return &Processor{
		msgProcessors: msgProcessors,
		plan:          make([]stepPlan, len(msgProcessors)),
		messagesOut:   make(chan message.Transaction),
		responsesIn:   make(chan error),
		shutSig:       shutdown.NewSignaller(),
	}
}

//------------------------------------------------------------------------------

// target 是处理结果中的一批及其去向（主输出或某个错误输出）。
type target struct {
	batch message.Batch
	ch    chan message.Transaction
}

// loop is the processing loop of this pipeline.
func (p *Processor) loop() {
	closeNowCtx, cnDone := p.shutSig.HardStopCtx(context.Background())
	defer cnDone()

	defer func() {
		// Signal all children to close.
		for _, c := range p.msgProcessors {
			if err := c.Close(closeNowCtx); err != nil {
				break
			}
		}

		close(p.messagesOut)
		p.closeErrorOutputs(closeNowCtx)
		p.shutSig.TriggerHasStopped()
	}()

	var open bool
	for !p.shutSig.IsSoftStopSignalled() {
		var tran message.Transaction
		select {
		case tran, open = <-p.messagesIn:
			if !open {
				return
			}
		case <-p.shutSig.HardStopChan():
			return
		}

		if p.failed != nil {
			if _ = tran.Ack(closeNowCtx, p.failed); closeNowCtx.Err() != nil {
				return
			}
			continue
		}

		sorter, sortBatch := message.NewSortGroup(tran.Payload)

		resultBatches, routed, unrouted, err := p.execute(closeNowCtx, sortBatch)
		if err != nil {
			if _ = tran.Ack(closeNowCtx, err); closeNowCtx.Err() != nil {
				return
			}
			continue
		}
		if unrouted != nil {
			if handler := p.unroutedHandler(); handler != nil {
				// 没拉错误连线的处理器出错：这一批不发出、不确认，交给回调停止任务。
				// 持有这一批直到流开始停止、输入已停止读取，再 nack 释放：auto_replay_nacks
				// 的输入把它放回重试列表、不提交位点，又因为已停止读取，不会再重放；输入的
				// 优雅停止也不必等这一批超时。之前已发出的批照常写完、确认。
				handler(unrouted)
				select {
				case <-component.StoppingChan(p.generics):
				case <-p.shutSig.HardStopChan():
					return
				}
				p.failed = unrouted
				if _ = tran.Ack(closeNowCtx, unrouted); closeNowCtx.Err() != nil {
					return
				}
				continue
			}
			// 没有设置回调：保持 Bento 原行为，出错的批照常交给下游。
		}

		if len(resultBatches) == 0 && len(routed) == 0 {
			if _ = tran.Ack(closeNowCtx, nil); closeNowCtx.Err() != nil {
				return
			}
			continue
		}

		if len(resultBatches) == 1 && len(routed) == 0 {
			select {
			case p.messagesOut <- message.NewTransactionFunc(resultBatches[0], tran.Ack):
			case <-p.shutSig.HardStopChan():
				return
			}
			continue
		}

		targets := make([]target, 0, len(resultBatches)+len(routed))
		for _, b := range resultBatches {
			targets = append(targets, target{batch: b, ch: p.messagesOut})
		}
		targets = append(targets, routed...)

		var (
			errMut     sync.Mutex
			batchErr   *batch.Error
			generalErr error
			batchWG    sync.WaitGroup
		)

		for _, t := range targets {
			var wgOnce sync.Once
			batchWG.Add(1)
			tmpBatch := t.batch.ShallowCopy()

			select {
			case t.ch <- message.NewTransactionFunc(tmpBatch, func(ctx context.Context, err error) error {
				if err != nil {
					errMut.Lock()
					defer errMut.Unlock()

					if batchErr == nil {
						batchErr = batch.NewError(sortBatch, err)
					}
					for _, m := range tmpBatch {
						if bIndex := sorter.GetIndex(m); bIndex >= 0 {
							batchErr.Failed(bIndex, err)
						} else {
							// We are unable to link this message with an origin
							// and therefore we must provide a general
							// batch-wide error instead.
							generalErr = err
						}
					}
				}

				wgOnce.Do(func() {
					batchWG.Done()
				})
				return nil
			}):
			case <-p.shutSig.HardStopChan():
				return
			}
		}

		// fork：等待期间可被硬停止打断。错误输出（如 retry 包住的写入）可能一直重试、永远不确认，
		// 不能让它挡住流的强制停止。
		waitDone := make(chan struct{})
		go func() {
			batchWG.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
		case <-p.shutSig.HardStopChan():
			return
		}

		if generalErr != nil {
			_ = tran.Ack(closeNowCtx, generalErr)
		} else if batchErr != nil {
			_ = tran.Ack(closeNowCtx, batchErr)
		} else {
			_ = tran.Ack(closeNowCtx, nil)
		}
	}
}

// closeErrorOutputs 关闭错误输出：先关闭它们的输入通道让其优雅结束，硬停止时
// 强制关闭。
func (p *Processor) closeErrorOutputs(ctx context.Context) {
	for _, e := range p.errOuts {
		close(e.ch)
	}
	for _, e := range p.errOuts {
		if err := e.out.WaitForClose(ctx); err != nil {
			e.out.TriggerCloseNow()
			wctx, done := context.WithTimeout(context.Background(), 5*time.Second)
			_ = e.out.WaitForClose(wctx)
			done()
		}
	}
}

//------------------------------------------------------------------------------

// Consume assigns a messages channel for the pipeline to read.
func (p *Processor) Consume(msgs <-chan message.Transaction) error {
	if p.messagesIn != nil {
		return component.ErrAlreadyStarted
	}
	// fork：错误输出随流水线一起启动；某个启动失败时关闭已启动的，不留下运行中的输出。
	for i, e := range p.errOuts {
		if err := e.out.Consume(e.ch); err != nil {
			for _, started := range p.errOuts[:i] {
				started.out.TriggerCloseNow()
			}
			return err
		}
	}
	p.messagesIn = msgs
	go p.loop()
	return nil
}

// TransactionChan returns the channel used for consuming messages from this
// pipeline.
func (p *Processor) TransactionChan() <-chan message.Transaction {
	return p.messagesOut
}

// TriggerCloseNow signals that the processor pipeline should close immediately.
func (p *Processor) TriggerCloseNow() {
	p.shutSig.TriggerHardStop()
	// fork：错误输出归这个流水线所有，流强制停止时一起强制关闭。
	for _, e := range p.errOuts {
		e.out.TriggerCloseNow()
	}
}

// WaitForClose blocks until the component has closed down or the context is
// cancelled. Closing occurs either when the input transaction channel is closed
// and messages are flushed (and acked), or when CloseNowAsync is called.
func (p *Processor) WaitForClose(ctx context.Context) error {
	select {
	case <-p.shutSig.HasStoppedChan():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}
