package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/status"
)

// FatalGate is the change feed's fatal-condition handler
// (change.ClientConfig.CancelFunc) shared by the finite runners. The zero value
// is ready to use. A runner owns one gate for its lifetime and wires every
// change feed it starts to it, so a burst of fatal events from several feed
// goroutines is realistic: the gate acts on the first and ignores the rest.
//
// Datasync does not use it. It has no cutover to guard and always keeps its
// checkpoint (see contract.FatalReason.PreservesCheckpoint).
type FatalGate struct {
	once sync.Once
}

// FatalTarget is the run a FatalGate aborts.
type FatalTarget struct {
	// Noun names the run in log lines and the abort error ("migration", "move").
	Noun    string
	Tracker *status.Tracker
	Logger  *slog.Logger
	// DropCheckpoint invalidates the run's checkpoint. It must return nil
	// without doing anything when setup has not created the checkpoint table
	// yet: a feed can fail during early setup.
	DropCheckpoint func(context.Context) error
	// Lifecycle is the run's. The gate marks the abort cause on it before it
	// drops the checkpoint, and cancels it after. Run returns the cause (see
	// Lifecycle.Begin), so the abort is reported as the failure it is and not
	// as an operator cancellation, or as the failure the drop caused.
	Lifecycle *Lifecycle
}

// Trip aborts the run for reason. It returns false, and does nothing, once the
// run has reached cutover: the tables have been swapped, so there is nothing
// left to abort. Otherwise it returns true, and on the first call only:
//
//   - sets the state to status.ErrCleanup,
//   - logs reason's operator advice (change.FatalAdvice),
//   - marks the run's Lifecycle with a status.FatalAbort cause,
//   - drops the checkpoint unless reason leaves it resumable
//     (contract.FatalReason.PreservesCheckpoint). A schema change, for example,
//     would otherwise block the run from proceeding permanently; starting
//     again is the better choice. A dead stream preserves it: that is exactly
//     the failure checkpoint resume exists to recover from.
//   - cancels the run with the cause.
//
// The mark comes before the drop: a phase (the continuous checksum at the
// sentinel) can fail on the missing checkpoint table, and Run return, before
// the cancel lands. Run's error then still names the cause.
//
// Doing these once keeps the side effects from racing each other and the
// runner's Close.
func (g *FatalGate) Trip(reason contract.FatalReason, t FatalTarget) bool {
	if t.Tracker.Get() >= status.CutOver {
		return false
	}
	g.once.Do(func() {
		t.Tracker.Set(status.ErrCleanup)
		logger := t.Logger
		if logger == nil {
			logger = slog.Default()
		}
		if advice := change.FatalAdvice(reason, t.Noun); advice != "" {
			logger.Error(advice)
		}
		cause := status.FatalAbort(fmt.Errorf("%s aborted: fatal change feed condition (%s); see the preceding log lines for details", t.Noun, reason))
		t.Lifecycle.MarkFatal(cause)
		if !reason.PreservesCheckpoint() {
			// The run's context may already be cancelled.
			if err := t.DropCheckpoint(context.Background()); err != nil {
				logger.Error("could not remove checkpoint",
					"error", err,
				)
			}
		}
		t.Lifecycle.Cancel(cause)
	})
	return true
}
