package testutils

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/block/mysql"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/utils"
)

// helperLockWaitTimeout bounds how long any statement issued by a testutils
// helper waits for a metadata lock (lock_wait_timeout). MySQL's default is a
// year, so a leaked metadata lock would otherwise hang the whole package until
// the go test timeout and fail every test with only a goroutine dump. InnoDB
// row-lock waits are governed by innodb_lock_wait_timeout instead, which this
// does not change. It applies only to connections the helpers open
// themselves, never to the DSN returned by DSN(), so tests that deliberately
// wait on locks through spirit's own connections are unaffected.
//
// It must be shorter than testCleanupTimeout, the context deadline on setup
// and cleanup drops: the server must return error 1205 (and so the lock
// holder diagnostics) before the client gives up with a context error.
const helperLockWaitTimeout = 20 * time.Second

// helperReadTimeout bounds how long a helper connection waits for a reply to a
// statement (the driver's readTimeout). Without it a client whose reply was
// lost or desynced waits forever, and a statement whose read never returns
// hangs the whole package until the go test timeout (#1624). It must be
// longer than helperLockWaitTimeout so that a metadata lock wait still fails
// with error 1205 and the lock holder diagnostics; a stuck read fails with
// "invalid connection" and the statement session diagnostics.
const helperReadTimeout = 60 * time.Second

// boundedDSN returns dsn with a session lock_wait_timeout (metadata locks) of
// d, rounded up to whole seconds, and a client readTimeout of
// helperReadTimeout, unless the DSN already sets one. The driver sends unknown
// DSN parameters as SET statements on connect.
func boundedDSN(dsn string, d time.Duration) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	if cfg.Params == nil {
		cfg.Params = map[string]string{}
	}
	if _, ok := cfg.Params["lock_wait_timeout"]; !ok {
		secs := max(int((d+time.Second-1)/time.Second), 1)
		cfg.Params["lock_wait_timeout"] = fmt.Sprint(secs)
	}
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = helperReadTimeout
	}
	return cfg.FormatDSN(), nil
}

// openBounded opens a *sql.DB whose sessions have a bounded
// lock_wait_timeout and readTimeout.
func openBounded(dsn string) (*sql.DB, error) {
	bounded, err := boundedDSN(dsn, helperLockWaitTimeout)
	if err != nil {
		return nil, err
	}
	return sql.Open(driverName, bounded)
}

// execBounded runs stmt on a pinned connection from db and records that
// connection's session id first, so a failure can say what the server was
// doing with the statement. If it fails with a lock wait timeout, the
// returned error includes the current metadata lock holders, read over a
// fresh connection to dsn, so the holder is visible in the failure. If the
// client stopped waiting for the reply (read timeout, dropped connection or
// an expired deadline), the error includes the statement's session from
// performance_schema.processlist.
func execBounded(ctx context.Context, db *sql.DB, dsn, stmt string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(conn)
	var sessionID int64
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&sessionID); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, stmt)
	if err == nil {
		return nil
	}
	return withStatementDiagnostics(dsn, stmt, sessionID, err)
}

// withStatementDiagnostics appends diagnostics to err when the failure is
// worth explaining, and returns err unchanged otherwise. Diagnostics run on a
// background context because the caller's may already be done.
func withStatementDiagnostics(dsn, stmt string, sessionID int64, err error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if isLockWaitTimeout(err) {
		return fmt.Errorf("%w\nstatement: %s\nmetadata lock holders:\n%s", err, stmt, describeLockHolders(ctx, dsn))
	}
	if isReadWithoutReply(err) {
		return fmt.Errorf("%w\nstatement: %s\nhelper session %d in performance_schema.processlist:\n%s",
			err, stmt, sessionID, describeStatementSession(ctx, dsn, sessionID))
	}
	return err
}

// isLockWaitTimeout reports whether err is MySQL's metadata lock wait timeout
// (error 1205), the one failure whose diagnostics name the lock holders.
func isLockWaitTimeout(err error) bool {
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && myErr.Number == parsermysql.ErrLockWaitTimeout
}

// isReadWithoutReply reports whether err means the client stopped waiting for
// the statement's reply: the read timed out or the connection dropped
// (mysql.ErrInvalidConn), the packet sequence was lost (mysql.ErrPktSync,
// mysql.ErrPktSyncMul), or the helper's context deadline expired while the
// statement was in flight.
func isReadWithoutReply(err error) bool {
	return errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, mysql.ErrPktSync) ||
		errors.Is(err, mysql.ErrPktSyncMul) ||
		errors.Is(err, context.DeadlineExceeded)
}

// lockHoldersQuery lists metadata locks on user objects with the owning
// session. It needs SELECT on performance_schema.
const lockHoldersQuery = `SELECT ml.object_schema, ml.object_name, ml.lock_type, ml.lock_status,
	t.processlist_id, t.processlist_command, t.processlist_time, COALESCE(t.processlist_info, '')
FROM performance_schema.metadata_locks ml
LEFT JOIN performance_schema.threads t ON t.thread_id = ml.owner_thread_id
WHERE ml.object_type IN ('TABLE', 'SCHEMA')
AND ml.object_schema IS NOT NULL
AND ml.object_schema NOT IN ('performance_schema', 'mysql', 'sys', 'information_schema')
AND (t.processlist_id IS NULL OR t.processlist_id <> CONNECTION_ID())
ORDER BY ml.object_schema, ml.object_name, ml.lock_status`

// describeLockHolders is best effort: a failure to read performance_schema is
// reported in the text rather than hiding the original error.
func describeLockHolders(ctx context.Context, dsn string) string {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return fmt.Sprintf("  (could not open a diagnostic connection: %v)", err)
	}
	defer utils.CloseAndLog(db)
	rows, err := db.QueryContext(ctx, lockHoldersQuery)
	if err != nil {
		return fmt.Sprintf("  (could not read performance_schema.metadata_locks: %v)", err)
	}
	defer utils.CloseAndLog(rows)
	var b strings.Builder
	for rows.Next() {
		var schema, object, lockType, status, command, info sql.NullString
		var pid, ptime sql.NullInt64
		if err := rows.Scan(&schema, &object, &lockType, &status, &pid, &command, &ptime, &info); err != nil {
			return fmt.Sprintf("  (could not scan metadata lock row: %v)", err)
		}
		fmt.Fprintf(&b, "  %s.%s lock_type=%s status=%s processlist_id=%d command=%s time=%ds info=%q\n",
			schema.String, object.String, lockType.String, status.String, pid.Int64, command.String, ptime.Int64, info.String)
	}
	if err := rows.Err(); err != nil {
		fmt.Fprintf(&b, "  (error reading rows: %v)\n", err)
	}
	if b.Len() == 0 {
		return "  (none visible: the holder may be a row lock, or performance_schema instrumentation is off)"
	}
	return strings.TrimRight(b.String(), "\n")
}

// statementSessionQuery reads one session from performance_schema.processlist.
// It needs SELECT on performance_schema, which the helper connections already
// need for metadata_locks.
const statementSessionQuery = `SELECT ID, COALESCE(DB, ''), COALESCE(COMMAND, ''), TIME, COALESCE(STATE, ''), COALESCE(INFO, '')
FROM performance_schema.processlist
WHERE ID = ?`

// describeStatementSession is best effort: a failure to read performance_schema
// is reported in the text rather than hiding the original error. A session
// still in the processlist was still known to the server, so its state names
// what the server was doing with the statement; a missing session means the
// server had finished or closed it, so the reply was lost or the connection
// was desynced.
func describeStatementSession(ctx context.Context, dsn string, sessionID int64) string {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return fmt.Sprintf("  (could not open a diagnostic connection: %v)", err)
	}
	defer utils.CloseAndLog(db)
	var id, ptime int64
	var dbName, command, state, info string
	err = db.QueryRowContext(ctx, statementSessionQuery, sessionID).Scan(&id, &dbName, &command, &ptime, &state, &info)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Sprintf("  (session %d is not present: the server has finished or closed it, so the reply was lost or the connection was desynced)", sessionID)
	}
	if err != nil {
		return fmt.Sprintf("  (could not read performance_schema.processlist: %v)", err)
	}
	return formatStatementSession(id, dbName, command, ptime, state, info)
}

// formatStatementSession renders one processlist row for the failure text on
// one line. The server truncates info at 1024 bytes.
func formatStatementSession(id int64, dbName, command string, ptime int64, state, info string) string {
	info = strings.ReplaceAll(strings.ReplaceAll(info, "\r", " "), "\n", " ")
	return fmt.Sprintf("  id=%d db=%s command=%s time=%ds state=%q info=%q", id, dbName, command, ptime, state, info)
}
