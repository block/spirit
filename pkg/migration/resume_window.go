package migration

import (
	"context"
	"fmt"
	"time"

	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/utils"
)

// ReadResumeWindow reports how long the stopped migration m can wait before a
// run of it can no longer resume from its checkpoint, and starts the copy over
// instead. It reads the checkpoint the way a resume does, so it fails the same
// way: checkpoint.ErrNotFound when there is none, status.ErrMismatchedAlter
// when the checkpoint is for a different statement, status.ErrCheckpointCollision
// when it is another table's, and an error checkpoint.IsIncompatible reports
// when the table cannot be read.
//
// The window closes at the earlier of two deadlines: when the source's binlog
// retention purges the checkpointed position (see change.ReadResumeWindow), and
// when the checkpoint becomes older than --checkpoint-max-age.
func ReadResumeWindow(ctx context.Context, m *Migration) (contract.ResumeWindow, error) {
	r, err := NewRunner(m)
	if err != nil {
		return contract.ResumeWindow{}, err
	}
	dbConfig := dbconn.NewDBConfig()
	r.migration.Common.ApplyTo(dbConfig)
	db, err := dbconn.New(r.dsn(), dbConfig)
	if err != nil {
		return contract.ResumeWindow{}, fmt.Errorf("failed to connect to main database (DSN: %s): %w", dbconn.RedactDSN(r.dsn()), err)
	}
	defer utils.CloseAndLog(db)

	rec, err := checkpoint.NewTable(db, r.checkpointTableName(), checkpoint.Transient).ReadLatest(ctx)
	if err != nil {
		return contract.ResumeWindow{}, fmt.Errorf("could not read checkpoint table '%s': %w", r.checkpointTableName(), err)
	}
	if r.migration.Statement != rec.Statement {
		return contract.ResumeWindow{}, status.ErrMismatchedAlter
	}
	if len(r.changes) == 1 && rec.OriginalTableName != "" && rec.OriginalTableName != r.changes[0].stmt.Table {
		return contract.ResumeWindow{}, fmt.Errorf("%w: stored=%q expected=%q", status.ErrCheckpointCollision, rec.OriginalTableName, r.changes[0].stmt.Table)
	}
	// A resume also needs the tables it was copying into.
	for _, tc := range r.changes {
		newName := utils.NewTableName(tc.stmt.Table)
		err := dbconn.Exec(ctx, db, "SELECT 1 FROM %n.%n LIMIT 1", tc.stmt.Schema, newName)
		if checkpoint.IsIncompatible(err) {
			return contract.ResumeWindow{State: contract.ResumeWindowClosed, Position: rec.Position, PositionAt: rec.PositionAt}, nil
		}
		if err != nil {
			return contract.ResumeWindow{}, fmt.Errorf("could not read new table '%s': %w", newName, err)
		}
	}
	window, err := change.ReadResumeWindow(ctx, db, rec.Position, rec.PositionAt)
	if err != nil {
		return contract.ResumeWindow{}, err
	}
	return limitToCheckpointMaxAge(window, rec.CreatedAt, r.migration.CheckpointMaxAge, time.Now()), nil
}

// resumeWindowReadTimeout bounds the retention read after a checkpoint write,
// which outlives the run's context when the run is being stopped.
const resumeWindowReadTimeout = 10 * time.Second

// recordResumeWindow stores, for Progress, the resume window of the checkpoint
// DumpCheckpoint just wrote. The checkpoint is already written, so a failure to
// read the window is logged and reported as an unknown window, never returned.
func (r *Runner) recordResumeWindow(ctx context.Context, position string, positionAt time.Time) {
	// The checkpoint is already written, so its window is read even when the
	// run is being stopped: a stop is exactly when a caller asks for it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resumeWindowReadTimeout)
	defer cancel()
	window, err := change.ReadResumeWindow(ctx, r.db, position, positionAt)
	if err != nil {
		r.logger.Warn("could not read how long this migration could stay stopped and still resume from its checkpoint", "position", position, "error", err)
		window = contract.ResumeWindow{Position: position, PositionAt: positionAt}
	}
	now := time.Now()
	r.lastCheckpoint.RecordResumeWindow(limitToCheckpointMaxAge(window, now, r.migration.CheckpointMaxAge, now))
}

// limitToCheckpointMaxAge closes window no later than when a checkpoint written
// at createdAt becomes too old to resume from. A source that never purges then
// still has a deadline, and one that has passed closes the window.
func limitToCheckpointMaxAge(window contract.ResumeWindow, createdAt time.Time, maxAge time.Duration, now time.Time) contract.ResumeWindow {
	if maxAge <= 0 {
		return window
	}
	expiresAt := createdAt.Add(maxAge)
	switch window.State {
	case contract.ResumeWindowNoExpiry:
		window.State = contract.ResumeWindowOpen
		window.ResumeBy = expiresAt
	case contract.ResumeWindowOpen:
		if !window.ResumeBy.IsZero() && expiresAt.Before(window.ResumeBy) {
			window.ResumeBy = expiresAt
		}
	case contract.ResumeWindowUnknown, contract.ResumeWindowClosed:
		return window
	}
	if !now.Before(expiresAt) {
		window.State = contract.ResumeWindowClosed
		window.ResumeBy = time.Time{}
	}
	return window
}
