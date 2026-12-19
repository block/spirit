package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/status"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fatalRun records what a FatalGate did to it. ctx is the run's: the gate's
// cancel cause is context.Cause(ctx).
type fatalRun struct {
	tracker   status.Tracker
	lifecycle Lifecycle
	ctx       context.Context
	drops     int
	dropErr   error
}

func newFatalRun(t *testing.T) *fatalRun {
	f := &fatalRun{}
	f.ctx, _ = f.lifecycle.Begin(t.Context())
	return f
}

func (f *fatalRun) target() FatalTarget {
	return FatalTarget{
		Noun:    "migration",
		Tracker: &f.tracker,
		DropCheckpoint: func(context.Context) error {
			f.drops++
			return f.dropErr
		},
		Lifecycle: &f.lifecycle,
	}
}

// TestFatalGateCheckpointPolicy pins which reasons drop the checkpoint. Only
// a failed stream or a failed flush leaves it resumable; every other reason
// must drop it, because resuming against it streams into the same failure or
// against a changed table.
func TestFatalGateCheckpointPolicy(t *testing.T) {
	for _, tc := range []struct {
		reason contract.FatalReason
		drops  int
	}{
		{contract.FatalReasonSchemaChange, 1},
		{contract.FatalReasonStreamError, 0},
		{contract.FatalReasonUnsupportedXA, 1},
		{contract.FatalReasonLogPosWrapped, 1},
		{contract.FatalReasonFlushError, 0},
	} {
		t.Run(tc.reason.String(), func(t *testing.T) {
			var gate FatalGate
			run := newFatalRun(t)
			require.True(t, gate.Trip(tc.reason, run.target()))
			assert.Equal(t, tc.drops, run.drops)
			assert.Equal(t, status.ErrCleanup, run.tracker.Get())
			cause := context.Cause(run.ctx)
			require.ErrorIs(t, cause, status.ErrFatalAbort)
			require.ErrorContains(t, cause, "migration aborted")
			require.ErrorContains(t, cause, tc.reason.String())
		})
	}
}

// TestFatalGateOnce pins that only the first trip acts, including when the
// first one could not drop the checkpoint: a failed drop is logged, and the run
// is still cancelled.
func TestFatalGateOnce(t *testing.T) {
	var gate FatalGate
	run := newFatalRun(t)
	run.dropErr = errors.New("server gone")
	require.True(t, gate.Trip(contract.FatalReasonSchemaChange, run.target()))
	// The tracker is now at ErrCleanup, past CutOver, so later trips report
	// false. Reset it to pin that the once guard holds on its own, as it must
	// for a caller that raced the first past the cutover check.
	run.tracker.Set(status.CopyRows)
	require.True(t, gate.Trip(contract.FatalReasonSchemaChange, run.target()))
	assert.Equal(t, 1, run.drops)
	require.ErrorIs(t, context.Cause(run.ctx), status.ErrFatalAbort)
}

// TestFatalGatePastCutOver pins that a run at or past cutover is not aborted:
// spirit's own RENAME TABLE shows up on the feed as DDL.
func TestFatalGatePastCutOver(t *testing.T) {
	var gate FatalGate
	run := newFatalRun(t)
	run.tracker.Set(status.CutOver)
	require.False(t, gate.Trip(contract.FatalReasonSchemaChange, run.target()))
	assert.Equal(t, 0, run.drops)
	require.NoError(t, run.ctx.Err())
	assert.Equal(t, status.CutOver, run.tracker.Get())
}

// TestFatalGateCauseOutranksPhaseError reproduces block/spirit#1601: the gate
// drops the checkpoint before it cancels, so a phase still running (the
// continuous checksum at the sentinel) can fail on the missing checkpoint table
// with an error that is not context.Canceled. The phase and the run must still
// report the fatal cause, and keep the phase's error alongside it.
func TestFatalGateCauseOutranksPhaseError(t *testing.T) {
	var (
		gate      FatalGate
		lifecycle Lifecycle
		tracker   status.Tracker
	)
	tracker.Set(status.WaitingOnSentinelTable)
	ctx, end := lifecycle.Begin(t.Context())
	checkpointGone := errors.New("checkpoint table doesn't exist")
	var dropped bool
	target := FatalTarget{
		Noun:           "move",
		Tracker:        &tracker,
		DropCheckpoint: func(context.Context) error { dropped = true; return nil },
		Lifecycle:      &lifecycle,
	}

	phaseErr := tracker.DoContext(ctx, status.WaitingOnSentinelTable, func() error {
		require.True(t, gate.Trip(contract.FatalReasonSchemaChange, target))
		require.True(t, dropped)
		return fmt.Errorf("continuous checksum failed: %w", checkpointGone)
	})
	runErr := phaseErr
	end(&runErr)

	for _, err := range []error{phaseErr, runErr} {
		require.ErrorIs(t, err, status.ErrFatalAbort)
		require.ErrorContains(t, err, "move aborted: fatal change feed condition (schema-change)")
		require.ErrorIs(t, err, checkpointGone)
	}
}

// TestFatalGateCauseOutranksErrorBeforeCancel covers the other interleaving of
// block/spirit#1601: the phase fails on the dropped checkpoint, and Run
// returns, while the gate has not cancelled yet. The context is still live,
// so only the cause the gate marked before the drop can name the abort.
func TestFatalGateCauseOutranksErrorBeforeCancel(t *testing.T) {
	var (
		gate      FatalGate
		lifecycle Lifecycle
		tracker   status.Tracker
	)
	tracker.Set(status.WaitingOnSentinelTable)
	ctx, end := lifecycle.Begin(t.Context())
	checkpointGone := errors.New("checkpoint table doesn't exist")
	dropped := make(chan struct{})
	runReturned := make(chan struct{})
	target := FatalTarget{
		Noun:    "move",
		Tracker: &tracker,
		DropCheckpoint: func(context.Context) error {
			close(dropped)
			<-runReturned // hold the cancel until Run has returned
			return nil
		},
		Lifecycle: &lifecycle,
	}
	var tripped sync.WaitGroup
	tripped.Go(func() { gate.Trip(contract.FatalReasonSchemaChange, target) })

	<-dropped
	phaseErr := tracker.DoContext(ctx, status.WaitingOnSentinelTable, func() error {
		return fmt.Errorf("continuous checksum failed: %w", checkpointGone)
	})
	runErr := phaseErr
	end(&runErr)
	close(runReturned)
	tripped.Wait()

	require.ErrorIs(t, runErr, status.ErrFatalAbort)
	require.ErrorContains(t, runErr, "move aborted: fatal change feed condition (schema-change)")
	require.ErrorIs(t, runErr, checkpointGone)
}
