// Package checkpoint owns the checkpoint table shared by all three runners
// (migration, move, datasync): its schema, lifecycle (create / drop / exists),
// and row read/write. A checkpoint records where the row copy and (for
// migrate/move) the checksum got to, plus the change-feed position, so an
// interrupted run can resume instead of starting over.
//
// The table holds a single row, overwritten in place each dump (REPLACE on
// id=1), and resume reads it. Two Modes cover the runners' differing
// lifecycles — Transient (one finite run) and Persistent (a continuous run);
// see Mode. The package owns the table mechanics; callers own the
// interpretation of the watermarks and the resume policy (staleness max-age,
// statement match, table-name collision, and — for datasync — using Exists as
// the resume signal) via the returned Record, Age, and Exists.
package checkpoint

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/utils"
)

// IsIncompatible reports whether err means the checkpoint table can't be read
// with this spirit version's schema — a missing column (ER_BAD_FIELD_ERROR,
// what a table written by an incompatible version looks like) or the table
// having vanished (ER_NO_SUCH_TABLE). Callers use it to tell an unusable
// checkpoint (recover / start fresh) apart from a transient read failure
// (permission, server gone), which must not be mistaken for "no checkpoint".
func IsIncompatible(err error) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && (myErr.Number == parsermysql.ErrNoSuchTable || myErr.Number == parsermysql.ErrBadField)
}

// ErrNotFound is returned by ReadLatest when the table holds no checkpoint row
// to resume from (it is empty). It is a normal state, distinct from a read
// failure.
var ErrNotFound = errors.New("checkpoint: no checkpoint found")

// Record is one checkpoint row. Watermarks and Position are opaque strings the
// caller produces and consumes; this package never interprets them.
type Record struct {
	// CopierWatermark is the row-copy resume point.
	CopierWatermark string
	// ChecksumWatermark is the checksum resume point ("" when not in / not past
	// the checksum phase, or deliberately blanked to force re-verification).
	ChecksumWatermark string
	// Position is the change-feed resume position: a single opaque position for
	// a single source (migration), or a JSON map of per-source positions for a
	// multi-source move. Stored in the binlog_position column.
	Position string
	// Statement is the migration's ALTER statement, which the runner uses to
	// match a resume to its checkpoint (ErrMismatchedAlter). Empty for move and
	// datasync.
	Statement string
	// OriginalTableName is the untruncated source table name, stored so a
	// single-table migration can detect the rare case where two long table
	// names truncate to the same checkpoint table name. Empty otherwise.
	OriginalTableName string
	// Phase is the move's reverse-window lifecycle: "" (copying — the default,
	// and the only value migration/datasync ever use), "reverse_window" (forward
	// cutover done, reverse feed live), or "reverting" (reverse cutover under
	// way). It gates resume so a restart neither re-copies nor re-cuts-over.
	// Stored in move_phase.
	Phase string
	// PositionAt is the source's commit time of the newest change at or before
	// Position, which is what the source's binlog retention counts from (see
	// change.ReadResumeWindow). Zero when unknown: move and datasync do not
	// record it, nor did older versions of Spirit. Stored in position_at as an
	// RFC3339 string ("" when zero).
	PositionAt time.Time
	// CutoverAt is when the forward cutover completed, used to compute the
	// reverse-window deadline across a resume. Zero when not past cutover; stored
	// in cutover_at as an RFC3339 string ("" when zero).
	CutoverAt time.Time
	// CreatedAt is when the row was written (UTC; spirit connections use
	// time_zone="+00:00").
	CreatedAt time.Time
}

// Age reports how long ago the checkpoint was written. Callers compare it to
// their configured max age to decide whether replaying from here is worthwhile.
func (r Record) Age() time.Duration { return time.Since(r.CreatedAt) }

// Mode selects how a Table is created, matching spirit's checkpoint lifecycles.
// Either way Write keeps a single row (REPLACE on id=1) and ReadLatest reads it.
type Mode int

const (
	// Transient is a checkpoint for one finite run: it lives only as long as the
	// migration/move that owns it. Create DROPs and recreates the table (so it
	// always matches this version's schema and carries no stale rows) and Drop
	// drops it. Used by single-table and atomic multi-table migrations (only one
	// of the latter runs per schema at a time, so the shared _spirit_checkpoint
	// has a single owner) and by move.
	Transient Mode = iota
	// Persistent is a checkpoint for a continuous, never-ending run (datasync):
	// the table outlives any single run, so Create is idempotent and never
	// clears, and the caller decides fresh-vs-resume from Exists and ReadLatest
	// (not by recreating the table) — Create must never destroy the rows a
	// resume needs. Drop drops it.
	Persistent
)

// Table manages a checkpoint table named name on db. Operations are unqualified
// and run against db's currently-selected schema (DATABASE()), so callers point
// the connection at the right schema rather than passing one — this is what lets
// it work under Vitess, and it matches pkg/sentinel. mode selects its
// create / clear / read behaviour; see Mode.
type Table struct {
	db   *sql.DB
	name string
	mode Mode
	// withoutPositionAt is set once a write finds the table has no position_at
	// column, so later writes skip straight to the statement without it.
	withoutPositionAt atomic.Bool
}

// NewTable returns a handle to the checkpoint table name on db (in db's selected
// schema), with the lifecycle selected by mode.
func NewTable(db *sql.DB, name string, mode Mode) *Table {
	return &Table{db: db, name: name, mode: mode}
}

// tableDDL is the column list for CREATE TABLE. The schema is the union of what
// the runners need; move and datasync leave statement and original_table_name
// empty. id is the primary key single-owner modes REPLACE on to keep one row.
const tableDDL = `(
	id int NOT NULL AUTO_INCREMENT PRIMARY KEY,
	copier_watermark TEXT,
	checksum_watermark TEXT,
	binlog_position TEXT,
	statement TEXT,
	original_table_name VARCHAR(64) NOT NULL DEFAULT '',
	move_phase VARCHAR(32) NOT NULL DEFAULT '',
	cutover_at TEXT,
	position_at TEXT,
	created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
)`

// Create prepares the checkpoint table for a run. Behaviour depends on Mode:
//
//   - Transient (single-table / atomic multi-table migration, move): DROP +
//     CREATE, so the table always matches this spirit version's schema and
//     carries no stale rows. Safe for the shared multi-table _spirit_checkpoint
//     because only one multi-table migration runs per schema at a time.
//   - Persistent (datasync): CREATE IF NOT EXISTS and nothing else. The table
//     is long-lived and its existence is the caller's resume signal, so it is
//     never dropped or cleared here.
func (t *Table) Create(ctx context.Context) error {
	switch t.mode {
	case Transient:
		if err := dbconn.Exec(ctx, t.db, "DROP TABLE IF EXISTS %n", t.name); err != nil {
			return err
		}
		return dbconn.Exec(ctx, t.db, "CREATE TABLE %n "+tableDDL, t.name)
	case Persistent:
		return dbconn.Exec(ctx, t.db, "CREATE TABLE IF NOT EXISTS %n "+tableDDL, t.name)
	default:
		return fmt.Errorf("checkpoint: unknown table mode %d", t.mode)
	}
}

// Drop removes this run's checkpoint (DROP TABLE IF EXISTS).
func (t *Table) Drop(ctx context.Context) error {
	return dbconn.Exec(ctx, t.db, "DROP TABLE IF EXISTS %n", t.name)
}

// writeCancelGrace bounds how long Write keeps waiting for the server after
// its caller's context is canceled, and writeKillTimeout bounds killing the
// write's session once that grace has run out. See Write.
var (
	writeCancelGrace = 10 * time.Second
	writeKillTimeout = 5 * time.Second
)

// ErrWriteAbandoned means Write gave up on a REPLACE the server had not
// answered in time and killed its session. The row holds either the previous
// checkpoint or this one; nothing is left pending.
var ErrWriteAbandoned = errors.New("checkpoint write abandoned")

// ErrWriteNotSent means Write failed before the REPLACE reached the server
// (getting a session, reading its ID, or a driver.ErrBadConn from the REPLACE
// itself, which the driver returns only when nothing was written or the server
// refused the statement on a read-only session). The REPLACE cannot commit
// later, so the row holds the previous checkpoint. The underlying error stays
// in the chain, so it may also be a connection-loss error.
var ErrWriteNotSent = errors.New("checkpoint write not sent")

func notSent(err error) error {
	return fmt.Errorf("%w: %w", ErrWriteNotSent, err)
}

// Write records a checkpoint row, keeping a single row by overwriting it in
// place (REPLACE on the fixed primary key id=1). The table has one logical
// owner, so there is no value in accumulating history, and REPLACE is one atomic
// statement — a crash mid-write leaves either the old row or the new one, never
// none. created_at is (re)assigned by the server on each write.
//
// When Write returns, the REPLACE is no longer pending on the server: it has
// committed, failed, or been rolled back. Callers rely on this. They stop the
// checkpoint dumper by canceling its context and joining it (Runner.Close,
// move's stopWatchTask), then read, edit, or rewrite the row, and a REPLACE
// still queued on the server would overwrite that row later. The driver's
// cancellation only closes the socket; it does not stop the statement. So:
//
//   - If ctx is already done, Write sends nothing. This and every other
//     failure before the REPLACE reaches the server wraps ErrWriteNotSent.
//   - Canceling ctx mid-write does not abort it: Write waits up to
//     writeCancelGrace for the server to answer. ctx's deadline, if any, still
//     applies.
//   - If the server has not answered by then, Write kills the session and waits
//     for it to exit, then returns an error wrapping ErrWriteAbandoned.
//
// See github.com/block/spirit/issues/1313.
//
// A table created by an older Spirit has no position_at column, and a resumed
// run keeps writing to it. Write then stores the row without PositionAt rather
// than failing the run.
func (t *Table) Write(ctx context.Context, rec Record) error {
	if err := ctx.Err(); err != nil {
		return notSent(err)
	}
	if !t.withoutPositionAt.Load() {
		err := t.replace(ctx, rec, true)
		if !isBadField(err) {
			return err
		}
		t.withoutPositionAt.Store(true)
	}
	return t.replace(ctx, rec, false)
}

// replace runs Write's REPLACE, with or without the position_at column.
func (t *Table) replace(ctx context.Context, rec Record, withPositionAt bool) error {
	columns := "id, copier_watermark, checksum_watermark, binlog_position, statement, original_table_name, move_phase, cutover_at"
	values := []any{rec.CopierWatermark, rec.ChecksumWatermark, rec.Position, rec.Statement, rec.OriginalTableName,
		rec.Phase, formatOptionalTime(rec.CutoverAt)}
	if withPositionAt {
		columns += ", position_at"
		values = append(values, formatOptionalTime(rec.PositionAt))
	}
	placeholders := "1" + strings.Repeat(", %?", len(values))
	stmt, err := sqlescape.EscapeSQL("REPLACE INTO %n ("+columns+") VALUES ("+placeholders+")",
		append([]any{t.name}, values...)...)
	if err != nil {
		return notSent(err)
	}
	writeCtx, cancel := utils.WithCancelGrace(ctx, writeCancelGrace)
	defer cancel()
	// A dedicated session, so that its ID is known if it has to be killed.
	conn, err := t.db.Conn(writeCtx)
	if err != nil {
		return notSent(err)
	}
	defer func() { _ = conn.Close() }()
	var connID int
	if err := conn.QueryRowContext(writeCtx, "SELECT CONNECTION_ID()").Scan(&connID); err != nil {
		return notSent(err)
	}
	_, err = conn.ExecContext(writeCtx, stmt)
	if err == nil {
		return nil
	}
	if writeCtx.Err() == nil {
		if errors.Is(err, driver.ErrBadConn) {
			return notSent(err)
		}
		return err
	}
	// Keep the context error in the chain whatever the driver returned, so
	// callers still classify this as a cancellation or a timeout.
	if cerr := writeCtx.Err(); !errors.Is(err, cerr) {
		err = errors.Join(err, cerr)
	}
	// The grace or ctx's deadline ran out and the driver closed the socket, but
	// the server may still be running the REPLACE (for example queued behind a
	// metadata lock, which waits up to lock_wait_timeout). Kill the session so
	// that it cannot commit after Write returns.
	killCtx, cancelKill := context.WithTimeout(context.WithoutCancel(ctx), writeKillTimeout)
	defer cancelKill()
	if kerr := dbconn.KillSessionAndWait(killCtx, t.db, connID); kerr != nil {
		return fmt.Errorf("%w: session %d did not answer in time and could not be killed, so the REPLACE may still commit: %w", ErrWriteAbandoned, connID, errors.Join(err, kerr))
	}
	return fmt.Errorf("%w: session %d did not answer in time and was killed: %w", ErrWriteAbandoned, connID, err)
}

// ReadLatest returns the most recent checkpoint row, or ErrNotFound when there
// is none.
//
// Columns are selected explicitly (not SELECT *): a checkpoint table written by
// an incompatible spirit version that is missing a column surfaces as a read
// error, so resume fails safely rather than silently misreading. The one
// exception is position_at, which older versions did not have: a table without
// it reads with a zero PositionAt.
func (t *Table) ReadLatest(ctx context.Context) (Record, error) {
	rec, err := t.readLatest(ctx, true)
	if isBadField(err) {
		return t.readLatest(ctx, false)
	}
	return rec, err
}

// readLatest runs ReadLatest's SELECT, with or without the position_at column.
func (t *Table) readLatest(ctx context.Context, withPositionAt bool) (Record, error) {
	columns := "copier_watermark, checksum_watermark, binlog_position, statement, original_table_name, move_phase, cutover_at, created_at"
	if withPositionAt {
		columns += ", position_at"
	}
	query := fmt.Sprintf("SELECT %s FROM %s ORDER BY id DESC LIMIT 1", columns, sqlescape.EscapeIdentifier(t.name))

	var rec Record
	var createdAt string
	var cutoverAt, positionAt sql.NullString
	dest := []any{&rec.CopierWatermark, &rec.ChecksumWatermark, &rec.Position, &rec.Statement, &rec.OriginalTableName,
		&rec.Phase, &cutoverAt, &createdAt}
	if withPositionAt {
		dest = append(dest, &positionAt)
	}
	err := t.db.QueryRowContext(ctx, query).Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, err
	}
	if rec.CutoverAt, err = parseOptionalTime(cutoverAt); err != nil {
		return Record{}, fmt.Errorf("could not parse checkpoint cutover_at timestamp: %w", err)
	}
	if rec.PositionAt, err = parseOptionalTime(positionAt); err != nil {
		return Record{}, fmt.Errorf("could not parse checkpoint position_at timestamp: %w", err)
	}
	// Spirit connections use time_zone="+00:00", so created_at is UTC.
	rec.CreatedAt, err = time.Parse(time.DateTime, createdAt)
	if err != nil {
		return Record{}, fmt.Errorf("could not parse checkpoint created_at timestamp: %w", err)
	}
	return rec, nil
}

// Exists reports whether the checkpoint table exists in db's selected schema
// (DATABASE()). datasync uses this as its resume signal: the table is created
// before any rows are copied, so its presence means a prior run already owns
// the target — even one that died before writing its first checkpoint row.
// Because it keys on DATABASE(), the connection must have the target schema
// selected (it cannot be a no-database admin connection).
func (t *Table) Exists(ctx context.Context) (bool, error) {
	var one int
	err := t.db.QueryRowContext(ctx,
		"SELECT 1 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
		t.name).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// isBadField reports whether err is MySQL's ER_BAD_FIELD_ERROR, which a table
// without the position_at column returns. A missing table is not one: it is
// not a table from an older version, and the caller reports it as it is.
func isBadField(err error) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == parsermysql.ErrBadField
}

// formatOptionalTime stores a time in a TEXT column as RFC3339, and the zero
// time as "".
func formatOptionalTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// parseOptionalTime reads back a time stored by formatOptionalTime. NULL and ""
// are the zero time.
func parseOptionalTime(s sql.NullString) (time.Time, error) {
	if !s.Valid || s.String == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339Nano, s.String)
}
