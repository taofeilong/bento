package output

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/internal/component/metrics"
	"github.com/warpstreamlabs/bento/internal/message"
)

// fork：写入中条数计数（output_write_started/finished）与副本编号（component.CopyIndex）。

type localMetricsObs struct {
	component.Observability
	m *metrics.Local
}

func (o localMetricsObs) Metrics() metrics.Type { return o.m }

type copyRecordingSink struct {
	mu    sync.Mutex
	seen  map[int]int
	unset int
}

func (s *copyRecordingSink) Connect(context.Context) error { return nil }

func (s *copyRecordingSink) WriteBatch(ctx context.Context, _ message.Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i, ok := component.CopyIndex(ctx); ok {
		s.seen[i]++
	} else {
		s.unset++
	}
	return nil
}

func (s *copyRecordingSink) Close(context.Context) error { return nil }

func runCopyRecordingWriter(t *testing.T, maxInFlight, batches int) (*copyRecordingSink, map[string]int64) {
	t.Helper()
	local := metrics.NewLocal()
	sink := &copyRecordingSink{seen: map[int]int{}}
	w, err := NewAsyncWriter("foo", maxInFlight, sink, localMetricsObs{component.NoopObservability(), local})
	require.NoError(t, err)

	msgChan := make(chan message.Transaction)
	require.NoError(t, w.Consume(msgChan))
	for i := 0; i < batches; i++ {
		resChan := make(chan error, 1)
		select {
		case msgChan <- message.NewTransaction(message.QuickBatch([][]byte{[]byte("a"), []byte("b")}), resChan):
		case <-time.After(time.Second):
			t.Fatal("timed out sending")
		}
		select {
		case res := <-resChan:
			require.NoError(t, res)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for ack")
		}
	}
	w.TriggerCloseNow()
	ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	require.NoError(t, w.WaitForClose(ctx))
	return sink, local.GetCounters()
}

func TestAsyncWriterForkWriteCountersAndCopyIndex(t *testing.T) {
	sink, counters := runCopyRecordingWriter(t, 3, 6)
	require.Equal(t, int64(12), counters["output_write_started"])
	require.Equal(t, int64(12), counters["output_write_finished"])
	require.Equal(t, int64(12), counters["output_sent"])
	require.Zero(t, sink.unset, "max_in_flight>1 时每次写入都应带副本编号")
	total := 0
	for idx, n := range sink.seen {
		require.True(t, idx >= 0 && idx < 3, "副本编号越界: %d", idx)
		total += n
	}
	require.Equal(t, 6, total)
}

func TestAsyncWriterForkNoCopyIndexWhenSingle(t *testing.T) {
	sink, counters := runCopyRecordingWriter(t, 1, 2)
	require.Equal(t, int64(4), counters["output_write_started"])
	require.Equal(t, int64(4), counters["output_write_finished"])
	require.Empty(t, sink.seen, "max_in_flight=1 时不设置副本编号")
	require.Equal(t, 2, sink.unset)
}
