package transaction

import (
	"context"
	"errors"

	"github.com/warpstreamlabs/bento/internal/batch"
	"github.com/warpstreamlabs/bento/internal/message"
)

// Tracked is a transaction type that adds identifying tags to messages such
// that an error returned resulting from multiple transaction messages can be
// reduced.
type Tracked struct {
	msg   message.Batch
	group *message.SortGroup
	ackFn func(context.Context, error) error
}

// NewTracked creates a transaction from a message batch and a response channel.
// The message is tagged with an identifier for the transaction, and if an error
// is returned from a downstream component that merged messages from other
// transactions the tag can be used in order to determine whether the message
// owned by this transaction succeeded.
func NewTracked(msg message.Batch, ackFn func(context.Context, error) error) *Tracked {
	group, trackedMsg := message.NewSortGroup(msg)
	return &Tracked{
		msg:   trackedMsg,
		group: group,
		ackFn: ackFn,
	}
}

// Message returns the message owned by this transaction.
func (t *Tracked) Message() message.Batch {
	return t.msg
}

func (t *Tracked) getResFromGroup(walkable *batch.Error) error {
	// We're faced with a batch error. However, there's a chance that the
	// messages failed in the batch were not sourced from this transaction due
	// to batching, archiving, etc.
	//
	// Therefore, we can be cheeky, poke around, and if we both can verify that
	// all of our messages are represented in this batch error and also that
	// they are all nil within it then we can safely say that the parts making
	// up this transaction are safe to acknowledge.
	remainingIndexes := make(map[int]struct{}, t.msg.Len())
	for i := 0; i < t.msg.Len(); i++ {
		remainingIndexes[i] = struct{}{}
	}

	// fork：记下每条消息的结果，不在第一个错误处停下。这个事务里只有一部分消息失败时，返回只标记
	// 失败消息的 batch.Error（原版返回第一条的错误，上游只能当成整个事务失败）：fallback 据此只把
	// 失败的消息转去下一个输出，输入端（auto_replay_nacks）只重放失败的消息。
	var firstErr error
	failed := map[int]error{}
	walkable.WalkPartsBySource(t.group, t.msg, func(index int, p *message.Part, err error) bool {
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if _, seen := failed[index]; !seen {
				failed[index] = err
			}
		}
		delete(remainingIndexes, index)
		return true
	})
	if firstErr == nil {
		if len(remainingIndexes) > 0 {
			return errors.Unwrap(walkable)
		}
		return nil
	}

	// 没出现在 batch error 里的消息结果未知，按失败处理。
	for i := range remainingIndexes {
		if _, seen := failed[i]; !seen {
			failed[i] = firstErr
		}
	}
	if len(failed) >= t.msg.Len() {
		return firstErr
	}
	res := batch.NewError(t.msg, firstErr)
	for i, err := range failed {
		res.Failed(i, err)
	}
	return res
}

func (t *Tracked) resFromError(err error) error {
	if err != nil {
		if walkable, ok := errors.AsType[*batch.Error](err); ok {
			err = t.getResFromGroup(walkable)
		}
	}
	return err
}

// Ack provides a response to the upstream service from an error.
func (t *Tracked) Ack(ctx context.Context, err error) error {
	return t.ackFn(ctx, t.resFromError(err))
}
