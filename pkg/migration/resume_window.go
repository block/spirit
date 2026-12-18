package migration

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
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
// when the checkpoint becomes older than --checkpoint-max-age. A retention that
// cannot be read, for example without EXECUTE on mysql.rds_show_configuration,
// is logged and leaves a present position with no deadline.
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
	// A resume also needs the tables it was copying into. Each statement's
	// Schema is --database, which the migration fills in for a statement that
	// does not name one.
	for _, tc := range r.changes {
		newName := utils.NewTableName(tc.stmt.Table)
		err := dbconn.Exec(ctx, db, "SELECT 1 FROM %n.%n LIMIT 1", tc.stmt.Schema, newName)
		if isNoSuchTable(err) {
			return contract.ResumeWindow{State: contract.ResumeWindowClosed, Position: rec.Position, PositionAt: rec.PositionAt}, nil
		}
		if err != nil {
			return contract.ResumeWindow{}, fmt.Errorf("could not read new table '%s': %w", newName, err)
		}
	}
	retention, err := change.ReadBinlogRetention(ctx, db)
	if err != nil {
		r.logger.Warn("could not read the source's binlog retention; the resume window will have no deadline", "error", err)
	}
	window, err := change.ReadResumeWindow(ctx, db, rec.Position, rec.PositionAt, retention)
	if err != nil {
		return contract.ResumeWindow{}, err
	}
	return limitToCheckpointMaxAge(window, rec.CreatedAt, r.migration.CheckpointMaxAge, time.Now()), nil
}

// isNoSuchTable reports whether err is MySQL's ER_NO_SUCH_TABLE.
func isNoSuchTable(err error) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == parsermysql.ErrNoSuchTable
}

// resumeWindowReadTimeout bounds the window read after a checkpoint write,
// which outlives the run's context when the run is being stopped.
const resumeWindowReadTimeout = 10 * time.Second

// readResumeWindow reads, for Progress, the resume window of the checkpoint
// DumpCheckpoint wrote at writtenAt. The checkpoint is already written, so a
// failure to read the window is logged and reported as an unknown window,
// never returned.
func (r *Runner) readResumeWindow(ctx context.Context, position string, positionAt, writtenAt time.Time) contract.ResumeWindow {
	// The checkpoint is already written, so its window is read even when the
	// run is being stopped: a stop is exactly when a caller asks for it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resumeWindowReadTimeout)
	defer cancel()
	window, err := change.ReadResumeWindow(ctx, r.db, position, positionAt, r.binlogRetention(ctx))
	if err != nil {
		r.logger.Warn("could not read how long this migration could stay stopped and still resume from its checkpoint", "position", position, "error", err)
		window = contract.ResumeWindow{Position: position, PositionAt: positionAt}
	}
	return limitToCheckpointMaxAge(window, writtenAt, r.migration.CheckpointMaxAge, time.Now())
}

// binlogRetention returns the source's binlog retention, read on the first
// checkpoint and kept for the rest of the run, so each later checkpoint reads
// only whether its position is present. A retention that cannot be read is
// logged once, and the run's windows then have no deadline.
func (r *Runner) binlogRetention(ctx context.Context) change.BinlogRetention {
	r.retentionMu.Lock()
	defer r.retentionMu.Unlock()
	if r.retentionRead {
		return r.retention
	}
	retention, err := change.ReadBinlogRetention(ctx, r.db)
	if err != nil {
		r.logger.Warn("could not read the source's binlog retention; resume windows for this run will have no deadline", "error", err)
	}
	r.retention = retention
	r.retentionRead = true
	return retention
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
		if expiresAt.Before(window.ResumeBy) {
			window.ResumeBy = expiresAt
		}
	case contract.ResumeWindowNoDeadline, contract.ResumeWindowAtRisk:
		// The source can purge the position before expiresAt, so expiresAt
		// is no deadline to promise. It still closes the window once passed.
	case contract.ResumeWindowUnknown, contract.ResumeWindowClosed:
		return window
	}
	if !now.Before(expiresAt) {
		window.State = contract.ResumeWindowClosed
		window.ResumeBy = time.Time{}
	}
	return window
}
