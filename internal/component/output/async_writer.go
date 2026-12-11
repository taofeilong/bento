package output

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"go.opentelemetry.io/otel/trace"

	"github.com/Jeffail/shutdown"

	"github.com/warpstreamlabs/bento/internal/batch"
	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/component/metrics"
	"github.com/warpstreamlabs/bento/internal/log"
	"github.com/warpstreamlabs/bento/internal/message"
	"github.com/warpstreamlabs/bento/internal/tracing"
)

// AsyncSink is a type that writes Bento messages to a third party sink. If
// the protocol supports a form of acknowledgement then it will be returned by
// the call to Write.
type AsyncSink interface {
	// Connect attempts to establish a connection to the sink, if
	// unsuccessful returns an error. If the attempt is successful (or not
	// necessary) returns nil.
	Connect(ctx context.Context) error

	// WriteBatch should block until either the message is sent (and
	// acknowledged) to a sink, or a transport specific error has occurred, or
	// the Type is closed.
	WriteBatch(ctx context.Context, msg message.Batch) error

	// Close is a blocking call to wait until the component has finished
	// shutting down and cleaning up resources.
	Close(ctx context.Context) error
}

// AsyncWriter is an output type that writes messages to a writer.Type.
type AsyncWriter struct {
	connection atomic.Pointer[component.ConnectionStatus]

	typeStr     string
	maxInflight int
	writer      AsyncSink

	mgr    component.Observability
	log    log.Modular
	stats  metrics.Type
	tracer trace.TracerProvider

	transactions <-chan message.Transaction

	shutSig *shutdown.Signaller
}

// errAborted 是任务已失败、流停止时放弃重连重写返回的错误（fork）。
var errAborted = errors.New("output write aborted: task failed and stream is stopping")

// NewAsyncWriter creates a Streamed implementation around an AsyncSink.
func NewAsyncWriter(typeStr string, maxInflight int, w AsyncSink, mgr component.Observability) (Streamed, error) {
	aWriter := &AsyncWriter{
		typeStr:      typeStr,
		maxInflight:  maxInflight,
		writer:       w,
		mgr:          mgr,
		log:          mgr.Logger(),
		stats:        mgr.Metrics(),
		tracer:       mgr.Tracer(),
		transactions: nil,
		shutSig:      shutdown.NewSignaller(),
	}
	aWriter.connection.Store(component.ConnectionPending(mgr))
	return aWriter, nil
}

//------------------------------------------------------------------------------

func (w *AsyncWriter) latencyMeasuringWrite(ctx context.Context, msg message.Batch) (latencyNs int64, err error) {
	t0 := time.Now()
	err = w.writer.WriteBatch(ctx, msg)
	if latencyNs = time.Since(t0).Nanoseconds(); latencyNs < 1 {
		latencyNs = 1
	}
	return latencyNs, err
}

// loop is an internal loop that brokers incoming messages to output pipe.
func (w *AsyncWriter) loop() {
	// Metrics paths
	var (
		mSent       = w.stats.GetCounter("output_sent")
		mBatchSent  = w.stats.GetCounter("output_batch_sent")
		mError      = w.stats.GetCounter("output_error")
		mLatency    = w.stats.GetTimer("output_latency_ns")
		mConn       = w.stats.GetCounter("output_connection_up")
		mFailedConn = w.stats.GetCounter("output_connection_failed")
		mLostConn   = w.stats.GetCounter("output_connection_lost")

		// fork：写入中的条数。写入协程拿到一批时记 started，这一批的写入返回时（成功、失败、
		// 关闭都算）记 finished，两者之差是正在写的条数。外面套了 retry 时每次重发都会各记一次，
		// 差值仍然对得上。每批各一次原子加法。
		mWriteStarted  = w.stats.GetCounter("output_write_started")
		mWriteFinished = w.stats.GetCounter("output_write_finished")

		traceName = "output_" + w.typeStr
	)

	defer func() {
		_ = w.writer.Close(context.Background())

		w.connection.Store(component.ConnectionClosed(w.mgr))
		w.shutSig.TriggerHasStopped()
	}()

	connBackoff := backoff.NewExponentialBackOff()
	connBackoff.InitialInterval = time.Millisecond * 500
	connBackoff.MaxInterval = time.Second
	connBackoff.MaxElapsedTime = 0

	closeLeisureCtx, done := w.shutSig.SoftStopCtx(context.Background())
	defer done()

	// fork：任务已失败且流开始停止时，放弃重连重写，nack 这一批（见 component.AbortChan）。
	abortCh := component.AbortChan(w.mgr)
	abortCtx, abortDone := context.WithCancel(closeLeisureCtx)
	defer abortDone()
	if abortCh != nil {
		go func() {
			select {
			case <-abortCh:
				abortDone()
			case <-abortCtx.Done():
			}
		}()
	}

	initConnection := func(ctx context.Context) bool {
		for {
			if err := w.writer.Connect(ctx); err != nil {
				if w.shutSig.IsSoftStopSignalled() || errors.Is(err, component.ErrTypeClosed) || ctx.Err() != nil {
					return false
				}
				w.connection.Store(component.ConnectionFailing(w.mgr, err))
				w.log.Error("Failed to connect to %v: %v\n", w.typeStr, err)
				mFailedConn.Incr(1)

				var nextBoff time.Duration

				if ebo, ok := errors.AsType[*component.ErrBackOff](err); ok {
					nextBoff = ebo.Wait
				} else {
					nextBoff = connBackoff.NextBackOff()
				}

				if sleepWithCancellation(ctx, nextBoff) != nil {
					return false
				}
			} else {
				connBackoff.Reset()
				return true
			}
		}
	}
	if !initConnection(closeLeisureCtx) {
		return
	}

	w.log.Info("Output type %v is now active", w.typeStr)
	mConn.Incr(1)
	w.connection.Store(component.ConnectionActive(w.mgr))

	wg := sync.WaitGroup{}
	wg.Add(w.maxInflight)

	connectMut := sync.Mutex{}
	connectLoop := func(writeCtx context.Context, msg message.Batch) (latency int64, err error) {
		w.connection.Store(component.ConnectionFailing(w.mgr, component.ErrNotConnected))

		connectMut.Lock()
		defer connectMut.Unlock()

		// If another goroutine got here first and we're able to send over the
		// connection, then we gracefully accept defeat.
		if w.connection.Load().Connected {
			if latency, err = w.latencyMeasuringWrite(writeCtx, msg); err != component.ErrNotConnected {
				return
			} else if err != nil {
				mError.Incr(1)
			}
		}
		mLostConn.Incr(1)

		// Continue to try to reconnect while still active.
		for {
			// fork：每次重试前检查。Connect 立即成功、写入仍返回 ErrNotConnected 时，原来会在这里空转，
			// 不响应停止。
			if closeLeisureCtx.Err() != nil {
				err = component.ErrTypeClosed
				return
			}
			if abortCtx.Err() != nil {
				err = errAborted
				return
			}
			if !initConnection(abortCtx) {
				if abortCtx.Err() != nil && closeLeisureCtx.Err() == nil {
					// fork：放弃重连，nack 这一批（不是 ErrTypeClosed，写循环继续处理后续批）。
					err = errAborted
					return
				}
				err = component.ErrTypeClosed
				return
			}
			if latency, err = w.latencyMeasuringWrite(writeCtx, msg); err != component.ErrNotConnected {
				w.connection.Store(component.ConnectionActive(w.mgr))
				mConn.Incr(1)
				return
			} else if err != nil {
				mError.Incr(1)
			}
		}
	}

	writerLoop := func(copyIndex int) {
		defer wg.Done()

		// fork：max_in_flight 大于 1 时，把写入协程的序号放进写入 ctx、加到这个协程的日志字段里
		// （见 component.WithCopyIndex），日志可以显示成 "名字.N"。写入协程是常驻的，编号稳定。
		writeCtx := closeLeisureCtx
		wlog := w.log
		if w.maxInflight > 1 {
			writeCtx = component.WithCopyIndex(closeLeisureCtx, copyIndex)
			wlog = w.log.WithFields(map[string]string{"copy": strconv.Itoa(copyIndex)})
		}

		for {
			var ts message.Transaction
			var open bool
			select {
			case ts, open = <-w.transactions:
				if !open {
					return
				}
			case <-w.shutSig.SoftStopChan():
				return
			}

			rows := int64(ts.Payload.Len())
			mWriteStarted.Incr(rows)
			wlog.Trace("Attempting to write %v messages to '%v'.\n", ts.Payload.Len(), w.typeStr)
			_, spans := tracing.WithChildSpans(w.tracer, traceName, ts.Payload)

			latency, err := w.latencyMeasuringWrite(writeCtx, ts.Payload)

			// If our writer says it is not connected.
			if errors.Is(err, component.ErrNotConnected) {
				latency, err = connectLoop(writeCtx, ts.Payload)
			} else if err != nil {
				mError.Incr(1)
			}
			mWriteFinished.Incr(rows)

			// Close immediately if our writer is closed.
			if errors.Is(err, component.ErrTypeClosed) {
				return
			}

			if err != nil {
				if w.typeStr != "reject" {
					// TODO: Maybe reintroduce a sleep here if we encounter a
					// busy retry loop.
					wlog.Error("Failed to send message to %v: %v\n", w.typeStr, err)
				} else {
					wlog.Debug("Rejecting message: %v\n", err)
				}
			} else {
				mBatchSent.Incr(1)
				mSent.Incr(int64(batch.MessageCollapsedCount(ts.Payload)))
				mLatency.Timing(latency)
				wlog.Trace("Successfully wrote %v messages to '%v'.\n", ts.Payload.Len(), w.typeStr)
			}

			for _, s := range spans {
				s.Finish()
			}

			_ = ts.Ack(closeLeisureCtx, err)
		}
	}

	for i := 0; i < w.maxInflight; i++ {
		go writerLoop(i)
	}
	wg.Wait()
}

// Consume assigns a messages channel for the output to read.
func (w *AsyncWriter) Consume(ts <-chan message.Transaction) error {
	if w.transactions != nil {
		return component.ErrAlreadyStarted
	}
	w.transactions = ts
	go w.loop()
	return nil
}

// ConnectionStatus returns the status of the given output connection.
func (w *AsyncWriter) ConnectionStatus() component.ConnectionStatuses {
	return component.ConnectionStatuses{
		w.connection.Load(),
	}
}

// TriggerCloseNow shuts down the output and stops processing messages.
func (w *AsyncWriter) TriggerCloseNow() {
	w.shutSig.TriggerHardStop()
}

// WaitForClose blocks until the File output has closed down.
func (w *AsyncWriter) WaitForClose(ctx context.Context) error {
	select {
	case <-w.shutSig.HasStoppedChan():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func sleepWithCancellation(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
