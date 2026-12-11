package transaction

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/warpstreamlabs/bento/internal/batch"
	"github.com/warpstreamlabs/bento/internal/message"
)

func TestTaggingErrorsSinglePart(t *testing.T) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")
	errTest3 := errors.New("test err 3")

	tran := NewTracked(msg, nil)

	// No error
	assert.NoError(t, tran.resFromError(nil))

	// Static error
	assert.Equal(t, errTest1, tran.resFromError(errTest1))

	// Create batch error with single part
	batchErr := batch.NewError(tran.Message(), errTest1)
	batchErr.Failed(0, errTest2)

	assert.Equal(t, errTest2, tran.resFromError(batchErr))

	// Create new message, no common part, and create batch error
	newMsg := message.QuickBatch([][]byte{[]byte("bar")})
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.Equal(t, errTest1, tran.resFromError(batchErr))

	// Add tran part to new message and create batch error with error on non-tran part
	newMsg = append(newMsg, tran.Message().Get(0))
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.NoError(t, tran.resFromError(batchErr))

	// Create batch error for tran part
	batchErr.Failed(1, errTest3)

	assert.Equal(t, errTest3, tran.resFromError(batchErr))
}

func TestTaggingErrorsMultiplePart(t *testing.T) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")
	errTest3 := errors.New("test err 3")

	tran := NewTracked(msg, nil)

	// No error
	assert.NoError(t, tran.resFromError(nil))

	// Static error
	assert.Equal(t, errTest1, tran.resFromError(errTest1))

	// Create batch error with single part
	batchErr := batch.NewError(tran.Message(), errTest1)
	batchErr.Failed(0, errTest2)

	// fork：只有第 0 条失败，返回只标记第 0 条的 batch error。
	assertPartial(t, tran, tran.resFromError(batchErr), errTest2, map[int]error{0: errTest2})

	// Create new message, no common part, and create batch error
	newMsg := message.QuickBatch([][]byte{[]byte("baz")})
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.Equal(t, errTest1, tran.resFromError(batchErr))

	// Add tran part to new message, still returning general error due to
	// missing part
	newMsg = append(newMsg, tran.Message().Get(0))
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.Equal(t, errTest1, tran.resFromError(batchErr))

	// Add next tran part to new message, and return ack now
	newMsg = append(newMsg, tran.Message().Get(1))
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.NoError(t, tran.resFromError(batchErr))

	// Create batch error with error on non-tran part
	batchErr = batch.NewError(newMsg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.NoError(t, tran.resFromError(batchErr))

	// Create batch error for tran part
	batchErr.Failed(1, errTest3)
	assertPartial(t, tran, tran.resFromError(batchErr), errTest3, map[int]error{0: errTest3})

	// fork：这个事务的消息全部失败时仍返回原来的错误。
	batchErr.Failed(2, errTest2)
	assert.Equal(t, errTest3, tran.resFromError(batchErr))
}

// assertPartial 检查 resFromError 返回只标记部分消息失败的 batch error（fork）。
func assertPartial(t *testing.T, tran *Tracked, res, headline error, want map[int]error) {
	t.Helper()
	var bErr *batch.Error
	if !errors.As(res, &bErr) {
		t.Fatalf("expected partial batch error, got %T %v", res, res)
	}
	assert.Equal(t, headline, bErr.Unwrap())
	got := map[int]error{}
	bErr.WalkPartsBySource(tran.group, tran.Message(), func(i int, _ *message.Part, err error) bool {
		if err != nil {
			got[i] = err
		}
		return true
	})
	assert.Equal(t, want, got)
}

func TestTaggingErrorsNestedOverlap(t *testing.T) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")

	tranOne := NewTracked(msg, nil)

	msgTwo := message.QuickBatch(nil)
	msgTwo = append(msgTwo, tranOne.Message().Get(1), tranOne.Message().Get(0))
	tranTwo := NewTracked(msgTwo, nil)

	// No error
	assert.NoError(t, tranOne.resFromError(nil))
	assert.NoError(t, tranTwo.resFromError(nil))

	// Static error
	assert.Equal(t, errTest1, tranOne.resFromError(errTest1))
	assert.Equal(t, errTest1, tranTwo.resFromError(errTest1))

	// Create batch error with single part
	batchErr := batch.NewError(tranTwo.Message(), errTest1)
	batchErr.Failed(0, errTest2)

	// fork：tranTwo 的第 0 条就是 tranOne 的第 1 条。
	assertPartial(t, tranOne, tranOne.resFromError(batchErr), errTest2, map[int]error{1: errTest2})
	assertPartial(t, tranTwo, tranTwo.resFromError(batchErr), errTest2, map[int]error{0: errTest2})

	// And if the batch error only touches the first message, only see error in
	// first transaction
	batchErr = batch.NewError(tranOne.Message(), errTest1)
	batchErr.Failed(0, errTest2)

	assertPartial(t, tranOne, tranOne.resFromError(batchErr), errTest2, map[int]error{0: errTest2})
	assert.Equal(t, errTest1, tranTwo.resFromError(batchErr))
}

func TestTaggingErrorsNestedSerial(t *testing.T) {
	msgOne := message.QuickBatch([][]byte{
		[]byte("foo"),
	})
	msgTwo := message.QuickBatch([][]byte{
		[]byte("bar"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")

	tranOne := NewTracked(msgOne, nil)
	tranTwo := NewTracked(msgTwo, nil)

	msg := message.Batch{
		tranOne.Message().Get(0),
		tranTwo.Message().Get(0),
	}

	// No error
	assert.NoError(t, tranOne.resFromError(nil))
	assert.NoError(t, tranTwo.resFromError(nil))

	// Static error
	assert.Equal(t, errTest1, tranOne.resFromError(errTest1))
	assert.Equal(t, errTest1, tranTwo.resFromError(errTest1))

	// Create batch error with single part
	batchErr := batch.NewError(msg, errTest1)
	batchErr.Failed(0, errTest2)

	assert.Equal(t, errTest2, tranOne.resFromError(batchErr))
	assert.NoError(t, tranTwo.resFromError(batchErr))
}

func BenchmarkErrorWithTagging(b *testing.B) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
		[]byte("baz"),
		[]byte("buz"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")

	for i := 0; i < b.N; i++ {
		tran := NewTracked(msg, nil)

		batchErr := batch.NewError(tran.Message(), errTest1)
		batchErr.Failed(0, errTest2)

		assert.Equal(b, errTest2, tran.resFromError(batchErr))
	}
}

func BenchmarkErrorWithTaggingN3(b *testing.B) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
		[]byte("baz"),
		[]byte("buz"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")

	for i := 0; i < b.N; i++ {
		tran := NewTracked(msg, nil)
		tranTwo := NewTracked(tran.Message(), nil)
		tranThree := NewTracked(tranTwo.Message(), nil)

		batchErr := batch.NewError(tranThree.Message(), errTest1)
		batchErr.Failed(0, errTest2)

		assert.Equal(b, errTest2, tran.resFromError(batchErr))
		assert.Equal(b, errTest2, tranTwo.resFromError(batchErr))
		assert.Equal(b, errTest2, tranThree.resFromError(batchErr))
	}
}

func BenchmarkErrorWithTaggingN2(b *testing.B) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
		[]byte("baz"),
		[]byte("buz"),
	})

	errTest1 := errors.New("test err 1")
	errTest2 := errors.New("test err 2")

	for i := 0; i < b.N; i++ {
		tran := NewTracked(msg, nil)
		tranTwo := NewTracked(tran.Message(), nil)

		batchErr := batch.NewError(tranTwo.Message(), errTest1)
		batchErr.Failed(0, errTest2)

		assert.Equal(b, errTest2, tran.resFromError(batchErr))
		assert.Equal(b, errTest2, tranTwo.resFromError(batchErr))
	}
}

func BenchmarkErrorNoTagging(b *testing.B) {
	msg := message.QuickBatch([][]byte{
		[]byte("foo"),
		[]byte("bar"),
		[]byte("baz"),
		[]byte("buz"),
	})

	errTest1 := errors.New("test err 1")

	for i := 0; i < b.N; i++ {
		tran := NewTracked(msg, nil)
		assert.Equal(b, errTest1, tran.resFromError(errTest1))
	}
}
