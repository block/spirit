package datasync

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// The lockless checksum resumes across restarts, in either of its two phases.
//
// A sync checkpoint's checksum_watermark column holds a checksumCheckpoint: the
// verified prefix of the pass in progress, and which phase that pass belongs
// to. A resumed run opens the checker at that prefix, in that phase:
//
//   - initial: no pass has been clean yet. The resumed run continues the
//     repairing Run from the prefix, as move and migrate resume theirs.
//   - continuous: a pass was clean at FirstCleanPassAt, and nothing has
//     diverged since. The resumed run skips Run and continues the continuous
//     pass from the prefix. It never repairs, and it reports the earlier clean
//     pass as its own (see ChecksumStats), so a restart after the first clean
//     pass does not take the sync back to unverified.
//
// A resumed prefix is sound for the same reason it is in move. A restart
// replays the change feed from the checkpointed position onto the target,
// including changes made to rows below the watermark while the sync was
// stopped, and replaying a full row image twice gives the same result. The
// rows below the watermark were observed equal no later than the watermark was
// read, and dumpCheckpoint reads the position first, so every change after
// that observation is either already applied or replayed. That is the
// assumption the live checker already makes about a chunk that passed: later
// changes are replication's job. A sync has one source, so a replayed change
// cannot remove a row that another source's feed wrote (see move's
// checksumResumeWatermark for why that rules out several).
//
// A continuous divergence (checksum.ErrPermanentDivergence) puts the checkpoint
// back to the initial phase with no watermark before the sync stops. Resuming
// a continuous pass after one would skip the range that diverged, and nothing
// would repair it: the next run must repair from the beginning. A crash before
// that write lands still resumes safely: the diverged range is above the
// watermark, because only chunks that resolved clean advance it, so the
// resumed continuous pass finds it again.

const (
	checksumPhaseInitial    = "initial"
	checksumPhaseContinuous = "continuous"

	checksumCheckpointVersion = 1
)

// checksumCheckpoint is the lockless checksum's resume state, stored as JSON in
// the checkpoint's checksum_watermark column. The zero value means nothing to
// resume, and is stored as "".
type checksumCheckpoint struct {
	Version int    `json:"version"`
	Phase   string `json:"phase"`
	// Watermark is the checker's PassWatermark: the verified prefix of the
	// pass in progress. "" starts the pass at the beginning.
	Watermark string `json:"watermark,omitempty"`
	// FirstCleanPassAt is when a pass was first clean. Set in, and only in,
	// the continuous phase.
	FirstCleanPassAt time.Time `json:"first_clean_pass_at,omitzero"`
}

func (c checksumCheckpoint) encode() (string, error) {
	if c.Phase == "" {
		return "", nil
	}
	c.Version = checksumCheckpointVersion
	b, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("encode checksum checkpoint: %w", err)
	}
	return string(b), nil
}

// decodeChecksumCheckpoint parses a checksum_watermark column. An empty column
// is nothing to resume. Anything it cannot vouch for is an error, which the
// caller treats as nothing to resume: starting the verification again is always
// safe, and resuming on state it does not understand is not.
func decodeChecksumCheckpoint(s string) (checksumCheckpoint, error) {
	if s == "" {
		return checksumCheckpoint{}, nil
	}
	var c checksumCheckpoint
	if err := json.Unmarshal([]byte(s), &c); err != nil {
		return checksumCheckpoint{}, fmt.Errorf("parse checksum checkpoint: %w", err)
	}
	if c.Version != checksumCheckpointVersion {
		return checksumCheckpoint{}, fmt.Errorf("checksum checkpoint version %d is not %d", c.Version, checksumCheckpointVersion)
	}
	switch c.Phase {
	case checksumPhaseInitial:
		if !c.FirstCleanPassAt.IsZero() {
			return checksumCheckpoint{}, fmt.Errorf("checksum checkpoint in the %s phase has a clean pass", c.Phase)
		}
	case checksumPhaseContinuous:
		if c.FirstCleanPassAt.IsZero() {
			return checksumCheckpoint{}, fmt.Errorf("checksum checkpoint in the %s phase has no clean pass", c.Phase)
		}
	default:
		return checksumCheckpoint{}, fmt.Errorf("checksum checkpoint has an unknown phase %q", c.Phase)
	}
	return c, nil
}

// resumableChecksumCheckpoint is the checkpointed checksum state a resume may
// continue from. It is evidence only alongside the change-feed position
// written with it, which replays every change since onto the target: without
// a position there is nothing to replay from, and verification starts again.
// So does a column that does not parse, which is logged.
func (r *Runner) resumableChecksumCheckpoint(column, pos string) checksumCheckpoint {
	if pos == "" {
		return checksumCheckpoint{}
	}
	c, err := decodeChecksumCheckpoint(column)
	if err != nil {
		r.logger.Warn("lockless checksum: ignoring the checkpointed verification state; verification starts again", "error", err)
		return checksumCheckpoint{}
	}
	return c
}

// checksumCheckpointValue is the checksum_watermark a checkpoint written now
// records. Called with checkpointMu held, after the position has been read.
//
// Until the checker is built it is the state this run resumed from, unchanged:
// those rows are still verified, and the position written with it is the
// current one. From then on the watermark is the checker's own progress, in
// whichever phase it is.
func (r *Runner) checksumCheckpointValue() (string, error) {
	state := r.checksumState
	if r.checksumLive {
		r.progMu.RLock()
		checker := r.locklessChecker
		r.progMu.RUnlock()
		if checker != nil {
			state.Watermark = checker.PassWatermark()
		}
	}
	return state.encode()
}

// setChecksumState replaces the checksum state the checkpoint records and
// writes a checkpoint with it at once, so a crash after a phase change cannot
// resume in the phase before it. It holds checkpointMu while it changes the
// state, so a periodic write that read the older state cannot land after it.
//
// A failed write is logged rather than returned: the periodic checkpoint
// writes the same state at its next tick, and a resume from the previous
// state is safe in every transition this makes (see the comments at its
// callers).
func (r *Runner) setChecksumState(ctx context.Context, state checksumCheckpoint, live bool) {
	r.checkpointMu.Lock()
	r.checksumState = state
	r.checksumLive = live
	r.checkpointMu.Unlock()
	if err := r.dumpCheckpoint(ctx); err != nil {
		r.logger.Warn("lockless checksum: could not record the verification phase; the next checkpoint will", "phase", state.Phase, "error", err)
	}
}
