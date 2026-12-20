package migration

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/dbconn"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/utils"
)

// ResumeWindowState says whether a stopped migration can still resume from its
// checkpoint.
type ResumeWindowState string

const (
	// ResumeWindowOpen means a run can resume now, and should until ResumeBy.
	// ResumeBy can already be in the past: MySQL purges an expired binary log
	// only when it rotates, flushes or restarts its logs, so a quiet source can
	// keep the checkpointed position after its retention runs out. The window
	// can then close at any moment.
	ResumeWindowOpen ResumeWindowState = "open"
	// ResumeWindowRetentionUnknown means a run can resume now, but Spirit
	// cannot read when the source will purge the binary logs it needs, as on
	// Amazon RDS and Aurora. ResumeBy is then only the latest the window can
	// close: the source can purge the position before it.
	ResumeWindowRetentionUnknown ResumeWindowState = "retention unknown"
	// ResumeWindowClosed means a run starts the copy over: the source no
	// longer has the checkpointed position, a table the copy writes to is
	// gone, or the checkpoint is older than --checkpoint-max-age.
	ResumeWindowClosed ResumeWindowState = "closed"
)

// ResumeWindow is how long a stopped migration can wait and still resume from
// its checkpoint.
type ResumeWindow struct {
	State ResumeWindowState
	// ResumeBy is the estimated end of the window: the earlier of when the
	// source's binlog retention purges the checkpointed position and when the
	// checkpoint becomes older than --checkpoint-max-age. Both are counted from
	// when the checkpoint was written, which is shortly after its position was
	// committed, so the source can purge the position a little before
	// ResumeBy. When the retention is unknown it is the max-age limit alone.
	// It is in the past when the retention ran out but the source has not
	// purged the position yet, which leaves State open. Zero when State is
	// ResumeWindowClosed.
	ResumeBy time.Time
}

// ReadResumeWindow reports how long the stopped migration m can wait before a
// run of it can no longer resume from its checkpoint, and starts the copy over
// instead. It reads the checkpoint the way a resume does, so it fails the same
// way: checkpoint.ErrNotFound when there is none, its table included, status.ErrMismatchedAlter
// when the checkpoint is for a different statement, and
// status.ErrCheckpointCollision when it is another table's.
func ReadResumeWindow(ctx context.Context, m *Migration) (ResumeWindow, error) {
	r, err := NewRunner(m)
	if err != nil {
		return ResumeWindow{}, err
	}
	dbConfig := dbconn.NewDBConfig()
	r.migration.Common.ApplyTo(dbConfig)
	db, err := dbconn.New(r.dsn(), dbConfig)
	if err != nil {
		return ResumeWindow{}, fmt.Errorf("failed to connect to main database (DSN: %s): %w", dbconn.RedactDSN(r.dsn()), err)
	}
	defer utils.CloseAndLog(db)

	rec, err := checkpoint.NewTable(db, r.checkpointTableName(), checkpoint.Transient).ReadLatest(ctx)
	if isNoSuchTable(err) {
		// A migration stopped before its first checkpoint has no checkpoint
		// table yet, which is the same answer as an empty one.
		return ResumeWindow{}, fmt.Errorf("checkpoint table '%s' does not exist: %w", r.checkpointTableName(), checkpoint.ErrNotFound)
	}
	if err != nil {
		return ResumeWindow{}, fmt.Errorf("could not read checkpoint table '%s': %w", r.checkpointTableName(), err)
	}
	if r.migration.Statement != rec.Statement {
		return ResumeWindow{}, status.ErrMismatchedAlter
	}
	if len(r.changes) == 1 && rec.OriginalTableName != "" && rec.OriginalTableName != r.changes[0].stmt.Table {
		return ResumeWindow{}, fmt.Errorf("%w: stored=%q expected=%q", status.ErrCheckpointCollision, rec.OriginalTableName, r.changes[0].stmt.Table)
	}
	maxAge := r.migration.CheckpointMaxAge
	if rec.Age() >= maxAge {
		return ResumeWindow{State: ResumeWindowClosed}, nil
	}
	// A resume also needs the tables it was copying into. Each statement's
	// Schema is --database, which the migration fills in for a statement that
	// does not name one.
	for _, tc := range r.changes {
		newName := utils.NewTableName(tc.stmt.Table)
		err := dbconn.Exec(ctx, db, "SELECT 1 FROM %n.%n LIMIT 1", tc.stmt.Schema, newName)
		if isNoSuchTable(err) {
			return ResumeWindow{State: ResumeWindowClosed}, nil
		}
		if err != nil {
			return ResumeWindow{}, fmt.Errorf("could not read new table '%s': %w", newName, err)
		}
	}
	present, err := change.PositionIsPresent(ctx, db, rec.Position)
	if err != nil {
		return ResumeWindow{}, fmt.Errorf("could not check whether the source still has position %q: %w", rec.Position, err)
	}
	if !present {
		return ResumeWindow{State: ResumeWindowClosed}, nil
	}
	retention, err := change.ReadBinlogRetention(ctx, db)
	if err != nil {
		return ResumeWindow{}, err
	}
	return presentPositionWindow(rec.CreatedAt, maxAge, retention), nil
}

// presentPositionWindow is the window of a checkpoint written at createdAt
// whose position the source still has.
func presentPositionWindow(createdAt time.Time, maxAge time.Duration, retention change.BinlogRetention) ResumeWindow {
	resumeBy := createdAt.Add(maxAge)
	if !retention.Known {
		return ResumeWindow{State: ResumeWindowRetentionUnknown, ResumeBy: resumeBy}
	}
	if purgeAt := createdAt.Add(retention.Duration); retention.Expires && purgeAt.Before(resumeBy) {
		resumeBy = purgeAt
	}
	return ResumeWindow{State: ResumeWindowOpen, ResumeBy: resumeBy}
}

// isNoSuchTable reports whether err is MySQL's ER_NO_SUCH_TABLE.
func isNoSuchTable(err error) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == parsermysql.ErrNoSuchTable
}
