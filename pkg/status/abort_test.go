package status

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAbortCause(t *testing.T) {
	fatal := FatalAbort(errors.New("fatal condition"))
	aborted, abort := context.WithCancelCause(t.Context())
	abort(fatal)
	cancelled, cancel := context.WithCancelCause(t.Context())
	cancel(nil)
	unmarked, cancelUnmarked := context.WithCancelCause(t.Context())
	cancelUnmarked(errors.New("caller's own cause"))
	live := t.Context()
	other := errors.New("some other failure")
	ambiguous := errors.Join(ErrOwnershipAmbiguous, context.Canceled)
	durable := errors.Join(ErrDurableMutation, context.Canceled)
	durableFailure := fmt.Errorf("%w: rename failed", ErrDurableMutation)
	wrappedCause := fmt.Errorf("checkpoint: %w", fatal)
	cancelWithCause := fmt.Errorf("%w: %w", context.Canceled, fatal)

	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want error
	}{
		{name: "NoError", ctx: aborted, err: nil, want: nil},
		{name: "CancellationReplacedByCause", ctx: aborted, err: context.Canceled, want: fatal},
		{name: "WrappedCancellationReplacedByCause", ctx: aborted, err: fmt.Errorf("copy: %w", context.Canceled), want: fatal},
		{name: "OtherErrorJoinedAfterCause", ctx: aborted, err: other, want: errors.Join(fatal, other)},
		{name: "EvidenceFailureJoinedAfterCause", ctx: aborted, err: durableFailure, want: errors.Join(fatal, durableFailure)},
		{name: "ErrorCarryingCauseKept", ctx: aborted, err: wrappedCause, want: wrappedCause},
		{name: "CancellationCarryingCauseReplacedByCause", ctx: aborted, err: cancelWithCause, want: fatal},
		{name: "OtherErrorKeptWithoutAbort", ctx: cancelled, err: other, want: other},
		{name: "OwnershipEvidenceJoinedAfterCause", ctx: aborted, err: ambiguous, want: errors.Join(fatal, ambiguous)},
		{name: "DurableMutationJoinedAfterCause", ctx: aborted, err: durable, want: errors.Join(fatal, durable)},
		{name: "PlainCancellationKept", ctx: cancelled, err: context.Canceled, want: context.Canceled},
		{name: "UnmarkedCauseKept", ctx: unmarked, err: context.Canceled, want: context.Canceled},
		{name: "LiveContextKept", ctx: live, err: context.Canceled, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, AbortCause(tc.ctx, tc.err))
		})
	}
}

// TestWithFatalCauseWithoutCause pins that no cause, or one that is not a
// fatal abort, leaves err unchanged.
func TestWithFatalCauseWithoutCause(t *testing.T) {
	err := errors.New("some failure")
	require.Equal(t, err, WithFatalCause(nil, err))
	require.Equal(t, context.Canceled, WithFatalCause(context.Canceled, context.Canceled))
	require.NoError(t, WithFatalCause(FatalAbort(err), nil))
}

// TestFatalAbortOutcomeIsFailed pins that an error carrying a fatal-abort
// cause is recorded as a failed phase, even when the cause is joined to a
// cancellation or a deadline error.
func TestFatalAbortOutcomeIsFailed(t *testing.T) {
	fatal := FatalAbort(errors.New("fatal condition"))
	for _, err := range []error{
		errors.Join(fatal, context.DeadlineExceeded),
		errors.Join(fatal, ErrDurableMutation, context.Canceled),
	} {
		require.Equal(t, WorkflowPhaseOutcomeFailed, workflowPhaseOutcome(err))
	}
}

// TestDoContextRecordsAbortAsFailed checks that a phase stopped by a
// cancellation with a fatal-abort cause returns the cause and is recorded as
// failed, while a plain cancellation is still recorded as cancelled.
func TestDoContextRecordsAbortAsFailed(t *testing.T) {
	fatal := FatalAbort(errors.New("fatal condition"))
	aborted, abort := context.WithCancelCause(t.Context())
	abort(fatal)
	cancelled, cancel := context.WithCancelCause(t.Context())
	cancel(nil)

	sink := newTypedRecordingSink()
	var tracker Tracker
	tracker.SetMetricsSink(sink, nil)

	err := tracker.DoContext(aborted, CopyRows, func() error { return aborted.Err() })
	require.Equal(t, fatal, err)
	err = tracker.DoContext(cancelled, Checksum, func() error { return cancelled.Err() })
	require.ErrorIs(t, err, context.Canceled)

	_, finished, _, _ := sink.workflowSnapshot()
	require.Equal(t, []typedPhaseEvent{
		{state: CopyRows, outcome: WorkflowPhaseOutcomeFailed},
		{state: Checksum, outcome: WorkflowPhaseOutcomeCancelled},
	}, finished)
}

// A caller that stops a run by cancelling its own context with a cause is an
// operator cancellation: the run returns context.Canceled, not the cause.
func TestAbortCauseKeepsCallerCancellation(t *testing.T) {
	parent, stop := context.WithCancelCause(t.Context())
	runCtx, runCancel := context.WithCancelCause(parent) // the runner's own context
	defer runCancel(nil)
	stop(errors.New("service shutting down"))
	require.ErrorIs(t, AbortCause(runCtx, runCtx.Err()), context.Canceled)
}

// TestFatalAbortKeepsMessageAndChain checks that marking a cause with
// FatalAbort changes neither its message nor what it wraps.
func TestFatalAbortKeepsMessageAndChain(t *testing.T) {
	inner := errors.New("disk full")
	cause := fmt.Errorf("checkpoint write failed: %w", inner)
	marked := FatalAbort(cause)
	require.Equal(t, cause.Error(), marked.Error())
	require.ErrorIs(t, marked, ErrFatalAbort)
	require.ErrorIs(t, marked, cause)
	require.ErrorIs(t, marked, inner)
	require.NotErrorIs(t, marked, context.Canceled)
}
