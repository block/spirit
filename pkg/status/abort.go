package status

import (
	"context"
	"errors"
)

// ErrFatalAbort marks the cause a runner cancels its own context with when the
// change feed (or another out-of-band check) reports a fatal condition. Wrap a
// cause with FatalAbort before cancelling; AbortCause substitutes only causes
// that carry it.
var ErrFatalAbort = errors.New("fatal abort")

// FatalAbort marks err with ErrFatalAbort. The result has err's message
// unchanged, and errors.Is and errors.As still match err and everything it
// wraps.
func FatalAbort(err error) error {
	return &fatalAbortError{err: err}
}

type fatalAbortError struct {
	err error
}

func (e *fatalAbortError) Error() string   { return e.err.Error() }
func (e *fatalAbortError) Unwrap() []error { return []error{ErrFatalAbort, e.err} }

// AbortCause returns err with the cause ctx was cancelled with (see
// WithFatalCause). err is returned unchanged when ctx is not cancelled.
//
// Runners cancel their context with a FatalAbort cause when the change feed
// reports a fatal condition. Without this, every phase would report the error
// the cancellation produced, and the abort would be reported, and recorded as
// a phase outcome, as something else.
func AbortCause(ctx context.Context, err error) error {
	if ctx.Err() == nil {
		return err
	}
	return WithFatalCause(context.Cause(ctx), err)
}

// WithFatalCause returns err with cause, when cause carries ErrFatalAbort:
//
//   - A cancellation (context.Canceled) is replaced by the cause, so the abort
//     is not reported as if an operator had cancelled the run.
//   - Any other error is joined after the cause. A phase can fail on a side
//     effect of the abort before it sees the cancellation (the fatal handler
//     drops the checkpoint table before it cancels), and that error must not
//     hide the cause. The error is kept because it may be a failure of its
//     own, and because it may carry ErrDurableMutation or
//     ErrOwnershipAmbiguous, evidence the caller must still be able to
//     inspect; a cancellation that carries that evidence is joined too.
//
// err is returned unchanged when it is nil, when cause does not carry
// ErrFatalAbort (an operator cancellation: the runner's Cancel, or the caller
// cancelling its own context, with or without a cause of its own), and when
// err is not a plain cancellation and already carries ErrFatalAbort.
func WithFatalCause(cause, err error) error {
	if err == nil || !errors.Is(cause, ErrFatalAbort) {
		return err
	}
	carriesEvidence := errors.Is(err, ErrDurableMutation) || errors.Is(err, ErrOwnershipAmbiguous)
	if errors.Is(err, context.Canceled) && !carriesEvidence {
		return cause
	}
	if errors.Is(err, ErrFatalAbort) {
		return err
	}
	return errors.Join(cause, err)
}
