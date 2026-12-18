// Package dbconn contains a series of database-related utility functions.
package dbconn

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
)

// MySQL error numbers with no constant in pkg/parser/mysql. The rest come from
// there (parsermysql.ErrLockWaitTimeout, ...).
const (
	// errCannotConnect (2003) and errConnLost (2013) are client-library CR_*
	// codes: go-sql-driver itself never returns them as a *mysql.MySQLError
	// (client-side failures surface as driver.ErrBadConn or
	// mysql.ErrInvalidConn, handled separately in canRetryError). They are
	// kept here because proxies (e.g. ProxySQL, RDS Proxy) can relay them
	// inside real server error packets.
	errCannotConnect = 2003
	errConnLost      = 2013
)

type DBConfig struct {
	ForceKillAfter           time.Duration // Zero preserves the default: 90% of LockWaitTimeout.
	LockWaitTimeout          int
	InnodbLockWaitTimeout    int
	MaxRetries               int // Total attempts, not retries after the first: 1 means a single attempt.
	MaxOpenConnections       int
	RangeOptimizerMaxMemSize int64
	InterpolateParams        bool
	ForceKill                bool // If true, kill locking transactions to acquire metadata locks (default: true)
	// StrictSQLMode adds STRICT_ALL_TABLES and NO_ENGINE_SUBSTITUTION to the
	// session sql_mode (see newDSN), for a caller that runs DDL natively with
	// whatever algorithm the server picks. Spirit's own native DDL is limited
	// to ALGORITHM=INSTANT and ALGORITHM=INPLACE, LOCK=NONE, and everything
	// else goes through the copy, whose warnings check refuses a row that
	// would change. A native ALGORITHM=COPY rebuild has no such check: in a
	// non-strict session, narrowing a column truncates the values that no
	// longer fit and NULLs become '' under a new NOT NULL, each with only a
	// warning, and the ALTER has committed before SHOW WARNINGS could report
	// it. Strict mode makes MySQL refuse those statements instead. The
	// zero-date checks (NO_ZERO_DATE, NO_ZERO_IN_DATE) stay off, as in every
	// spirit session, so a table holding or defaulting to '0000-00-00' can
	// still be altered. The mode is part of the DSN, so it takes effect when
	// the pool is opened: set it on the DBConfig passed to New or NewContext.
	// Setting it only on the DBConfig passed to ForceExec leaves the pool's
	// sessions non-strict. Default: false.
	StrictSQLMode bool
	// ServerTimeZone keeps the server's global time_zone for the session,
	// instead of "+00:00" (see newDSN). It is for a caller that runs a query
	// the user wrote, such as `spirit archive`: there NOW() and a literal
	// compared with a DATETIME or TIMESTAMP column must mean what they mean
	// in a default session. Like StrictSQLMode it takes effect when the pool
	// is opened. Default: false.
	ServerTimeZone bool
	// There is deliberately no RejectReadOnly here. It used to map to the
	// driver's rejectReadOnly option and defaulted to true, guarding against
	// landing on a demoted, now-read-only Aurora primary after a blue/green
	// deploy or failover. [DriverName] now does that unconditionally and has
	// removed the option, so there is nothing left to configure.
	//
	// The field also carried an opt-out, used by the sync runner for a
	// read-only source. That turned out to be guarding against an error the
	// workload cannot raise: 1290/1792/1836 are raised by *writes*, and a
	// read-only source only reads. Verified against a super_read_only MySQL
	// 8.0 — SELECT, SHOW TABLES, SHOW CREATE TABLE, SHOW MASTER STATUS, every
	// session SET newDSN adds, and the binlog client's FLUSH BINARY LOGS all
	// succeed; an INSERT is what returns 1290.
	// TLS Configuration
	TLSMode            string // TLS connection mode (DISABLED, PREFERRED, REQUIRED, VERIFY_CA, VERIFY_IDENTITY)
	TLSCertificatePath string // Path to custom TLS certificate file
	// RequirePQTLS refuses any connection, SQL or binlog, whose TLS handshake
	// does not negotiate a post-quantum key exchange (X25519MLKEM768). It
	// needs a TLSMode that verifies the server (REQUIRED against an RDS host
	// without TLSCertificatePath, VERIFY_CA or VERIFY_IDENTITY), because
	// PREFERRED and DISABLED allow plaintext and an unverified server could
	// run a post-quantum handshake of its own. It applies to the connections
	// Spirit opens: a *sql.DB the caller supplies (such as move.Targets) is
	// used as given. Default: false.
	RequirePQTLS bool
}

func NewDBConfig() *DBConfig {
	return &DBConfig{
		LockWaitTimeout:          30,
		InnodbLockWaitTimeout:    3,
		MaxRetries:               3,
		MaxOpenConnections:       32,    // default is high for historical tests; every real caller overwrites it (migrate with --max-connections, move from its thread counts).
		RangeOptimizerMaxMemSize: 0,     // default is 8M, we set to unlimited. Not user configurable (may reconsider in the future).
		InterpolateParams:        false, // default is false
		ForceKill:                true,  // default is true
		// TLS defaults
		TLSMode:            "PREFERRED", // default to PREFERRED mode like MySQL
		TLSCertificatePath: "",          // no custom certificate by default
	}
}

// ValidateForceKillAfter rejects delays that cannot leave time for lock acquisition.
// LockWaitTimeout is in whole seconds, matching MySQL's session variable.
func (c *DBConfig) ValidateForceKillAfter() error {
	if c.ForceKillAfter < 0 {
		return fmt.Errorf("force-kill-after must be non-negative")
	}
	if c.ForceKillAfter > 0 && c.ForceKillAfter >= time.Duration(c.LockWaitTimeout)*time.Second {
		return fmt.Errorf("force-kill-after must be less than lock-wait-timeout (%ds)", c.LockWaitTimeout)
	}
	return nil
}

func (c *DBConfig) forceKillDelay() time.Duration {
	if c.ForceKillAfter > 0 {
		return c.ForceKillAfter
	}
	return forceKillGracePeriod(c.LockWaitTimeout)
}

// StatementCompletionTimeout is how long to wait for a statement whose outcome
// the caller must know, such as a cutover RENAME TABLE: the session's
// lock_wait_timeout plus lockedStatementCompletionMargin. The server reports a
// metadata lock wait as ER_LOCK_WAIT_TIMEOUT after lock_wait_timeout, and that
// error is conclusive, so the client-side bound must be longer. A statement
// still running when this bound expires has an unknown outcome.
func (c *DBConfig) StatementCompletionTimeout() time.Duration {
	return time.Duration(c.LockWaitTimeout)*time.Second + lockedStatementCompletionMargin
}

// IsConnectionLossError reports whether err indicates that the connection to
// MySQL failed or was lost, meaning the client cannot know whether the last
// statement it sent was executed by the server. Connection-level failures
// never surface as a *mysql.MySQLError: go-sql-driver returns
// driver.ErrBadConn when the failure was detected before anything was
// written, and mysql.ErrInvalidConn when the connection died mid-statement —
// possibly *after* the server executed the statement but before the client
// read the result. Raw io.EOF is included for paths that surface the
// TCP-level error directly, and the client-library codes CR_CONN_HOST_ERROR
// (2003) / CR_SERVER_LOST (2013) are included because proxies (e.g. ProxySQL,
// RDS Proxy) can relay them inside real server error packets.
//
// In contrast to deterministic SQL errors (lock wait timeout, deadlock, ...),
// where the server has positively reported that the statement did NOT take
// effect, these errors are ambiguous. Callers retrying a non-idempotent
// statement (e.g. the cutover RENAME TABLE) must verify server-side state
// before deciding whether the statement was applied. The exception is
// ER_CLIENT_INTERACTION_TIMEOUT (4031): the server killed the session for
// inactivity *before* the observing statement arrived, so that statement
// positively did not execute — verification is still safe, just guaranteed
// to conclude "not applied".
func IsConnectionLossError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, io.EOF) {
		return true
	}
	val, ok := errors.AsType[*mysql.MySQLError](err)
	if !ok {
		return false
	}
	// ER_CLIENT_INTERACTION_TIMEOUT is written by MySQL >= 8.0.24 as a final
	// packet when the server disconnects an idle connection (wait_timeout); the
	// client reads it on the connection's next use. Aurora does not always
	// deliver it — a wait_timeout kill can also surface as a bare
	// driver.ErrBadConn — so both shapes must classify the same way.
	switch val.Number {
	case errCannotConnect, errConnLost, parsermysql.ErrClientInteractionTimeout:
		return true
	default:
		return false
	}
}

// IsOutcomeUnknown reports whether err leaves the outcome of the statement
// unknown: the connection was lost (see IsConnectionLossError), or
// TableLock.ExecUnderLock stopped waiting for the reply
// (ErrStatementOutcomeUnknown). The caller must check the server state before
// it treats the statement as failed.
func IsOutcomeUnknown(err error) bool {
	return IsConnectionLossError(err) || errors.Is(err, ErrStatementOutcomeUnknown)
}

// UnsafeWarningError reports a warning that MySQL raised on a statement Spirit
// executed without error, and that Spirit treats as fatal. Statements such as
// INSERT IGNORE succeed while discarding rows, so the warning is the only
// signal that the copy would silently lose data.
//
// It unwraps to the underlying *mysql.MySQLError, so callers can classify the
// warning by its code with errors.As or errors.AsType rather than by matching
// on the message. The code matters because the same fatal branch covers
// unrelated conditions — a NOT NULL column with no default (1364), a duplicate
// on a unique key (1062), a value too long for its column (1406) — which a
// caller may want to report or act on differently.
type UnsafeWarningError struct {
	Warning *mysql.MySQLError
}

// Error reports the warning and its code. The type is exported, so a caller can
// hold one without a warning; Error stays callable on that value because the
// places an error's text is read — logs, %v, a failing test — are the last
// places a panic is affordable.
func (e *UnsafeWarningError) Error() string {
	if e.Warning == nil {
		return "unsafe warning"
	}
	return fmt.Sprintf("unsafe warning %d: %s", e.Warning.Number, e.Warning.Message)
}

// Unwrap returns the underlying warning, or nil when the error carries none.
// A nil return ends the chain, which is what errors.Is and errors.As expect.
func (e *UnsafeWarningError) Unwrap() error {
	if e.Warning == nil {
		return nil
	}
	return e.Warning
}

// canRetryError looks at the MySQL error and decides if it is considered
// a permanent failure or not. For simplicity a "retryable" error means
// rollback the transaction and start the transaction again.
// This is because it gets complicated in cases where the statement could
// succeed but then there is a deadlock later on.
func canRetryError(err error) bool {
	// Connection-loss errors (driver.ErrBadConn, mysql.ErrInvalidConn, ...)
	// are retryable: a network blip, a killed connection, or an Aurora
	// failover (the driver converts read-only errors 1290/1792/1836 into
	// driver.ErrBadConn and discards the connection) all qualify. Retrying is safe because each retry starts
	// a fresh transaction — database/sql hands BeginTx a new connection if the
	// old one is dead. Note this function does not itself enforce idempotency;
	// callers are responsible for routing only idempotent statements through
	// RetryableTransaction. Spirit's own callers do so (INSERT IGNORE /
	// REPLACE / DELETE by PK), but the function does not verify it.
	if IsConnectionLossError(err) {
		return true
	}
	val, ok := errors.AsType[*mysql.MySQLError](err)
	if !ok {
		return false
	}
	switch val.Number {
	// The read-only errors (1290, 1792, 1836) are consumed by the driver and
	// converted to driver.ErrBadConn, unconditionally now that rejectReadOnly
	// is not an option. They are listed for the one case the driver exempts:
	// a transaction the caller opened with sql.TxOptions{ReadOnly: true},
	// where the read-only error is the answer that was asked for and
	// database/sql would not retry anyway.
	case parsermysql.ErrLockWaitTimeout, parsermysql.ErrLockDeadlock, parsermysql.ErrOptionPreventsStatement,
		parsermysql.ErrCantExecuteInReadOnlyTransaction, parsermysql.ErrReadOnlyMode, parsermysql.ErrQueryInterrupted:
		return true
	default:
		return false
	}
}

// IsLockContentionError reports whether err is InnoDB lock contention: a lock
// wait timeout (1205) or a deadlock (1213). Both are already covered by
// canRetryError, but callers that can *adapt* — by backing off harder or by
// lowering their own write concurrency — need to tell contention apart from
// the other retryable classes, which no amount of self-throttling would fix.
//
// This distinction matters because contention can be self-inflicted. Spirit
// runs on READ COMMITTED (see conn.go), so concurrent REPLACE batches with
// disjoint primary keys never gap-conflict on the clustered index. They do
// still take next-key locks during duplicate-key handling on every *secondary*
// index, where "disjoint by PK" buys nothing — so a wide enough flush fan-out
// deadlocks against itself with no external workload at all.
func IsLockContentionError(err error) bool {
	val, ok := errors.AsType[*mysql.MySQLError](err)
	if !ok {
		return false
	}
	return val.Number == parsermysql.ErrLockWaitTimeout || val.Number == parsermysql.ErrLockDeadlock
}

// IsDeadlockError reports whether err is an InnoDB deadlock (1213): the
// server rolled this transaction back to break a lock cycle. Unlike a lock
// wait timeout it is detected as soon as the cycle forms, so it says the
// statement overlapped another one, not that a lock was held for long.
func IsDeadlockError(err error) bool {
	val, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && val.Number == parsermysql.ErrLockDeadlock
}

// DupKeyHandling selects how warning checks treat duplicate-key (1062)
// warnings. Copy / INSERT IGNORE paths legitimately expect dup-key warnings
// (e.g. resume re-inserts); checksum-fix DELETE/REPLACE/UPSERT paths do not and
// want them surfaced. Using a named int enum (rather than a bool) keeps call
// sites self-documenting and stops a bare positional bool (true/false) from
// compiling.
type DupKeyHandling int

const (
	// ErrorOnDupKey surfaces duplicate-key warnings as errors.
	ErrorOnDupKey DupKeyHandling = iota
	// IgnoreDupKeyWarnings tolerates duplicate-key warnings.
	IgnoreDupKeyWarnings
)

// warningReader is the session that executed the statement: a transaction for
// ordinary writes or the reserved connection for a locked flush. Warnings are
// session-local, so querying the pool could inspect an unrelated statement.
type warningReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// checkWarnings returns an error for any unsafe SHOW WARNINGS entry left by
// the preceding statement. fatal reports that retrying cannot help.
func checkWarnings(ctx context.Context, session warningReader, dupKeyHandling DupKeyHandling) (fatal bool, err error) {
	rows, err := session.QueryContext(ctx, "SHOW WARNINGS")
	if err != nil {
		return false, err
	}
	defer utils.CloseAndLog(rows)
	var level, message string
	var code int
	for rows.Next() {
		if err := rows.Scan(&level, &code, &message); err != nil {
			return false, err
		}
		// Connections run a non-strict sql_mode (see New), so a
		// historical value like 0000-00-00 00:00:00 copies without a
		// warning. Non-strict mode does not silence every row the new
		// table cannot hold, though: a value out of range for a
		// narrowed column is clipped and raises 1264, and that reaches
		// the default case like any other write that changes the data.
		switch {
		case code == parsermysql.ErrDupEntry && dupKeyHandling == IgnoreDupKeyWarnings:
			continue // ignore duplicate key warnings
		case code == parsermysql.ErrWarnDeprecatedSyntax:
			// A deprecation notice, raised when the statement is
			// parsed; it says nothing about the rows written. The
			// binlog applier emits the charset introducer of a
			// column's own charset (see table.Datum.String), and
			// naming one MySQL has deprecated (ucs2, macroman,
			// macce, dec8, hp8) in any form raises this warning.
			continue
		case code == parsermysql.ErrCapacityExceeded:
			// "Memory capacity of 8388608 bytes for 'range_optimizer_max_mem_size' exceeded.
			// Range optimization was not done for this query."
			// i.e. the query can still execute, but it won't be efficient. Prior to
			// https://github.com/block/spirit/issues/239 we allowed this warning
			// to be ignored. *However* if range optimization is disabled the query is going to
			// tablescan, so it's better to just bail out and present a useful error message.
			return true, errors.New("MySQL refused to optimize a statement because the value of 'range_optimizer_max_mem_size' is too low. Please decrease the target-chunk-size, or increase the value of 'range_optimizer_max_mem_size'")
		default:
			return true, &UnsafeWarningError{Warning: &mysql.MySQLError{
				Number:  uint16(code),
				Message: message,
			}}
		}
	}
	return false, rows.Err()
}

// RetryableTransaction retries all statements in a transaction, retrying if a statement
// errors, or there is a deadlock. It will retry up to maxRetries times.
func RetryableTransaction(ctx context.Context, db *sql.DB, dupKeyHandling DupKeyHandling, config *DBConfig, stmts ...string) (int64, error) {
	switch dupKeyHandling {
	case ErrorOnDupKey, IgnoreDupKeyWarnings:
	default:
		return 0, fmt.Errorf("RetryableTransaction: invalid DupKeyHandling value %d", dupKeyHandling)
	}
	var (
		err          error
		trx          *sql.Tx
		rowsAffected int64
		isFatal      bool
	)
	for i := range config.MaxRetries {
		func() {
			var attemptRowsAffected int64
			// Start a transaction
			if trx, err = db.BeginTx(ctx, nil); err != nil {
				return
			}
			// If anything was non successful as we exit
			// then rollback before either retrying or finishing up
			// If we are going to retry, then backoff first.
			defer func() {
				if err != nil {
					_ = trx.Rollback()
					if i < config.MaxRetries-1 && !isFatal {
						backoff(i)
					}
				}
			}()
			// Execute all statements.
			for _, stmt := range stmts {
				if stmt == "" {
					continue
				}
				var res sql.Result
				if res, err = trx.ExecContext(ctx, stmt); err != nil {
					if !canRetryError(err) {
						isFatal = true
					}
					return
				}
				// Even though there was no ERROR we still need to inspect SHOW
				// WARNINGS: an INSERT IGNORE turns row errors into warnings.
				if isFatal, err = checkWarnings(ctx, trx, dupKeyHandling); err != nil {
					return
				}
				// As long as it is a statement that supports affected rows (err == nil)
				// Get the number of rows affected and add it to the total balance.
				// This uses errC because some statements don't support affected rows,
				// and that's absolutely fine!
				count, errC := res.RowsAffected()
				if errC == nil { // affectedRows is supported
					attemptRowsAffected += count
				}
			} // end for each statement
			// Commit it!
			if err = trx.Commit(); err != nil {
				return
			}
			rowsAffected = attemptRowsAffected
		}()
		if isFatal { // don't retry loop if fatal
			return rowsAffected, err
		}
		// If error is nil, break the loop and return
		// The transaction was successful
		if err == nil {
			return rowsAffected, nil
		}
	} // end of retry loop
	// We've exhausted retries and the error is non-nil
	// return the last error
	return rowsAffected, err
}

// backoffDuration returns the delay before a retry for the given 0-based
// attempt: a short, jittered interval that grows with the attempt. The
// (attempt+1) factor and the +1 on the jitter guarantee that every retry —
// including the first (attempt 0) — backs off for a non-zero time. The
// previous formula (i * rand.IntN(10) * ms) slept 0ns on the first retry and
// whenever the jitter rolled 0, so the retry-storm protection did not actually
// apply when it was first needed.
func backoffDuration(attempt int) time.Duration {
	return time.Duration((attempt+1)*(rand.IntN(10)+1)) * time.Millisecond
}

// backoff sleeps for backoffDuration(attempt) before retrying.
func backoff(attempt int) {
	time.Sleep(backoffDuration(attempt))
}

// ForceExec is like Exec but it has some added logic to force kill
// any connections that are holding up metadata locks preventing this from
// succeeding. It kills only while the statement is waiting for a table
// metadata lock, never while it holds its locks and runs. The statement holds
// one connection from db while the checks and the kill run over others, so db
// must be able to supply a second connection: a check that cannot get one in
// time fails, and a failed check kills nothing. Like Exec, stmt is a sqlescape
// format string: embed raw user SQL (such as an ALTER clause) with the %r verb
// and a sqlescape.RawSQL argument, never by concatenating it into stmt.
func ForceExec(ctx context.Context, db *sql.DB, tables []*table.TableInfo, dbConfig *DBConfig, logger *slog.Logger, stmt string, args ...any) error {
	// Escape before the kill worker below starts: a bad format string must
	// fail fast here, not while a worker that kills other connections is
	// already pending.
	stmt, err := sqlescape.EscapeSQL(stmt, args...)
	if err != nil {
		return err
	}
	waiting := func(ctx context.Context, connID int) (bool, error) {
		return statementIsWaitingForTableLock(ctx, db, tables, logger, connID)
	}
	return forceExec(ctx, db, dbConfig, logger, stmt, waiting, func(ctx context.Context, connID int) ([]int, error) {
		return killLockingTransactions(ctx, db, tables, logger, []int{connID})
	}, waitForKilledTransactions, nil)
}

// forceExec receives the waiting check and the kill and cleanup operations so
// tests can control their outcomes while exercising the statement and retry
// against real MySQL.
// afterExec, when provided by a test, observes the first client-side statement
// result before the kill-worker join; production callers leave it nil.
func forceExec(ctx context.Context, db *sql.DB, dbConfig *DBConfig, logger *slog.Logger, stmt string, waiting func(context.Context, int) (bool, error), kill func(context.Context, int) ([]int, error), waitForCleanup func(context.Context, *sql.DB, []int) error, afterExec func(error)) error {
	if err := dbConfig.ValidateForceKillAfter(); err != nil {
		return err
	}
	// DDL needs session affinity for the connection ID and retry, not a
	// transaction (ALTER TABLE implicitly commits). Keep ownership through
	// the kill-worker join even if the caller cancels while the session is idle.
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	discarded := false
	defer func() {
		if !discarded {
			utils.CloseAndLog(conn)
		}
	}()
	target, err := readKillTarget(ctx, conn)
	if err != nil {
		return err
	}
	connID := int(target.ThreadID)

	// Each attempt runs its own kill worker. A single retry with no kill is
	// only as good as the first kill: a blocker that rolls back slowly, or a
	// fresh blocker that arrives between attempts, makes the retry time out
	// too and sends the migration into a table copy. Bound the loop with
	// MaxRetries, the same budget cutover uses for its LOCK TABLES attempts.
	attempts := max(1, dbConfig.MaxRetries)
	for attempt := 1; ; attempt++ {
		result := execWithKillWorker(ctx, db, conn, target, dbConfig.forceKillDelay(), stmt, waiting, kill, logger, afterExec)
		if ctx.Err() != nil {
			// The kill worker has joined, so nothing else uses conn.
			var err error
			discarded, err = endCancelled(ctx, db, conn, connID, result.err, result.interrupt, logger)
			return err
		}
		if !shouldRetryForceExecAfterKill(result.err, result.killAttempted) || attempt == attempts {
			if result.skippedKillAfterFailedCheck() {
				logger.Warn("not retrying statement after lock wait timeout: a check of whether it was waiting for a metadata lock failed, and nothing was killed",
					"attempt", attempt,
					"max_attempts", attempts,
					"error", result.err,
					"check_error", result.checkErr,
				)
			}
			return result.err
		}
		// A blocker the kill could not end is still there for the next
		// attempt, whose kill cannot end it either. That attempt succeeds only
		// if the blocker happens to finish in time. Until then its exclusive
		// metadata lock request queues for a full lock wait timeout again,
		// blocking reads and writes to the table.
		if reason, survives := blockerSurvivesKill(result); survives {
			logger.Warn("not retrying statement after lock wait timeout: "+reason,
				"attempt", attempt,
				"max_attempts", attempts,
				"error", result.err,
				"kill_error", result.killErr,
			)
			return result.err
		}
		// These operations use other connections. Their errors must not enter
		// the statement's error tree: callers use it to detect ambiguous DDL.
		if result.killErr != nil {
			logger.Warn("force-kill failed; retrying statement anyway", "error", result.killErr)
		}
		// MySQL KILL is asynchronous. Wait only for sessions already signalled.
		if len(result.killed) > 0 {
			logger.Debug("waiting for killed sessions to exit", "pids", result.killed)
			cleanupCtx, cancel := context.WithTimeout(ctx, forceKillCleanupTimeout)
			cleanupErr := waitForCleanup(cleanupCtx, db, result.killed)
			cancel()
			if cleanupErr != nil {
				logger.Warn("killed-session cleanup failed; retrying statement anyway", "pids", result.killed, "error", cleanupErr)
			}
		}
		logger.Warn("retrying statement after lock wait timeout: it waited for its lock for the kill delay, so the kill ran",
			"attempt", attempt,
			"max_attempts", attempts,
			"error", result.err,
		)
	}
}

// ErrCancelledStatementMayStillRun reports that the caller cancelled a
// statement and its session could not be confirmed to have ended, so the
// statement may still be running on the server and take effect later.
var ErrCancelledStatementMayStillRun = errors.New("cancelled statement may still be running")

// CancelledStatementError is the error for a cancelled statement whose session
// could not be confirmed to have ended. It matches
// ErrCancelledStatementMayStillRun with errors.Is, and names the session so a
// caller can check later whether the statement is still running on the server.
type CancelledStatementError struct {
	// ConnID is the server's connection ID of the statement's session.
	ConnID int
	// Err is the statement's own error, joined with the cancellation.
	Err error
}

func (e *CancelledStatementError) Error() string {
	return fmt.Sprintf("%s: session %d: %s", ErrCancelledStatementMayStillRun, e.ConnID, e.Err)
}

func (e *CancelledStatementError) Unwrap() []error {
	return []error{ErrCancelledStatementMayStillRun, e.Err}
}

// cancelledStatementKillTimeout bounds killing the session of a cancelled
// statement and waiting for it to exit. A killed statement that was changing a
// table rolls back before its session exits, so this is independent of
// LockWaitTimeout. It bounds two waits in turn: for the statement to reply to
// KILL QUERY, and then for its session to exit after KILL CONNECTION. A cancel
// that needs both can take up to twice this long to return.
const cancelledStatementKillTimeout = 30 * time.Second

// endCancelledConn discards conn, whose statement the caller cancelled, and
// then ends that statement on the server. The connection goes first: it keeps
// its slot in the pool until closed, and the kill needs a connection of its
// own, so on a full pool the kill could not run while conn was held. The
// cancelled session cannot be used again either way.
func endCancelledConn(ctx context.Context, db *sql.DB, conn *sql.Conn, connID int, err error, logger *slog.Logger) error {
	discardErr := discardConn(conn)
	return errors.Join(endCancelledStatement(ctx, db, connID, err, logger), discardErr)
}

// endCancelledStatement makes sure a statement the caller cancelled is no
// longer running on the server. On cancel the Go MySQL driver closes the
// socket, but MySQL keeps running the statement: a DDL queued behind a
// metadata lock still takes effect once the lock is released. So this kills
// the statement's session and waits for it to exit. Once it has, the statement
// has either finished or been rolled back, and nothing it started can change
// the table later. When that cannot be confirmed, the error is a
// *CancelledStatementError. Either way the error also carries the
// statement's own error and the cancellation.
func endCancelledStatement(ctx context.Context, db *sql.DB, connID int, err error, logger *slog.Logger) error {
	if cause := ctx.Err(); !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelledStatementKillTimeout)
	defer cancel()
	if killErr := KillSessionAndWait(killCtx, db, connID); killErr != nil {
		logger.Error("cancelled statement may still be running: its session could not be confirmed stopped",
			"pid", connID,
			"error", err,
			"kill_error", killErr,
		)
		// The kill error is only logged: callers inspect the returned error
		// tree to classify the statement's outcome.
		return &CancelledStatementError{ConnID: connID, Err: err}
	}
	logger.Info("killed the session of a cancelled statement, so it cannot take effect after the caller stopped", "pid", connID)
	return err
}

// forceExecAttempt is the outcome of one statement execution under a kill worker.
type forceExecAttempt struct {
	err error
	// interrupt is what ending the statement on a cancel did.
	interrupt     mysql.InterruptOutcome
	killAttempted bool
	killed        []int
	killErr       error
	// checkErr is the first error from a check of whether the statement was
	// waiting for a metadata lock.
	checkErr error
}

// skippedKillAfterFailedCheck reports whether the statement timed out waiting
// for a lock while a failed check was keeping its blockers alive. The caller
// returns the timeout without retrying, so this is what tells an operator the
// retries were skipped rather than used up.
func (a forceExecAttempt) skippedKillAfterFailedCheck() bool {
	return a.checkErr != nil && !a.killAttempted && isLockWaitTimeout(a.err)
}

// killPollInterval is how often, while the statement runs, the kill worker
// checks whether it is waiting for a metadata lock.
const killPollInterval = 100 * time.Millisecond

// waitingCheckTimeout bounds each check, so a check that cannot get a
// connection fails and is logged instead of stalling the worker. It is longer
// than the poll interval, so a connection redial or a slow read still counts.
const waitingCheckTimeout = time.Second

// execWithKillWorker runs stmt on conn once. It kills the blockers of connID,
// but only once the statement has been waiting for a table metadata lock for
// at least delay. A statement that holds its locks and is still executing,
// such as a table rebuild, is not blocked: the sessions holding locks on the
// table beside it are concurrent traffic, and killing them would end
// application transactions that never blocked anything. The worker checks from
// the start of the statement until it returns, so a statement that starts
// waiting part-way through, such as a rebuild upgrading its lock to finish,
// still has its blockers killed, and only once they have blocked it for the
// delay. The kill worker is always joined before returning, so a late kill can
// never target sessions that a later attempt or the caller is already using.
func execWithKillWorker(ctx context.Context, db *sql.DB, conn *sql.Conn, target mysql.KillTarget, delay time.Duration, stmt string, waiting func(context.Context, int) (bool, error), kill func(context.Context, int) ([]int, error), logger *slog.Logger, afterExec func(error)) forceExecAttempt {
	connID := int(target.ThreadID)
	var wg sync.WaitGroup
	var attempt forceExecAttempt
	// stmtCtx ends when the statement returns, so a check still waiting for a
	// connection from the pool gives up rather than holding up the join.
	stmtCtx, stmtDone := context.WithCancel(ctx)
	defer stmtDone()
	started := time.Now()
	wg.Go(func() {
		attempt = killWhenWaiting(ctx, stmtCtx, connID, started, delay, waiting, kill, logger)
	})
	// A cancel ends the statement on the server (execEndingOnCancel). It also
	// ends stmtCtx, so the kill worker stops looking for blockers.
	interrupt, err := execEndingOnCancel(ctx, db, conn, target, stmt, logger)
	stmtDone()
	if afterExec != nil {
		afterExec(err)
	}
	// Wait for the kill worker to finish. This prevents a race where it kills
	// connections that are now being used for subsequent operations.
	wg.Wait()
	attempt.err = err
	attempt.interrupt = interrupt
	return attempt
}

// killWhenWaiting checks, every poll interval until stmtCtx ends, whether the
// statement on connID is waiting for a metadata lock, and kills its blockers
// once it has waited at least delay. The wait is measured from the end of the
// last check that did not see the statement waiting (or from started), to the
// start of the check that sees it waiting. A check is also scheduled for the
// moment the delay would be reached, or at once when a check that saw the
// statement waiting ends past it, so the blockers get between the delay less
// one poll interval and the delay, plus the time a check takes. A check that
// fails does not kill, because it cannot tell blockers from concurrent traffic.
// A single failed check leaves a wait the last successful check saw in
// progress, so one slow check cannot push the kill past the lock wait timeout.
// A second failure in a row restarts the wait: over a longer stretch the
// statement could have got its lock and started a new wait, and its blockers
// must get the full delay from then.
// A kill that could not list the blockers killed nothing, so the worker tries
// again at the next poll that still sees the statement waiting.
// The kill runs on ctx, so it finishes even if the statement returns while it
// runs.
func killWhenWaiting(ctx, stmtCtx context.Context, connID int, started time.Time, delay time.Duration, waiting func(context.Context, int) (bool, error), kill func(context.Context, int) ([]int, error), logger *slog.Logger) forceExecAttempt {
	var attempt forceExecAttempt
	lastNotWaiting := started
	sawWaiting := false
	lastCheckFailed := false
	lookupFailed := false
	// A statement can be queued from its start, so the first check is due by
	// the delay even before any check has seen it waiting.
	next := time.NewTimer(untilNextCheck(started, lastNotWaiting, delay, true))
	defer next.Stop()
	for {
		select {
		case <-stmtCtx.Done():
			return attempt
		case <-next.C:
		}
		checkStarted := time.Now()
		checkCtx, cancel := context.WithTimeout(stmtCtx, waitingCheckTimeout)
		isWaiting, err := waiting(checkCtx, connID)
		cancel()
		switch {
		case stmtCtx.Err() != nil:
			// The statement returned during the check, so its answer, or its
			// failure to get one, no longer matters.
			return attempt
		case err != nil:
			if attempt.checkErr == nil {
				logger.Warn("could not tell whether the statement is waiting for a metadata lock; not killing until a check succeeds", "error", err)
				attempt.checkErr = err
			}
			if !sawWaiting || lastCheckFailed {
				sawWaiting = false
				lastNotWaiting = time.Now()
			}
		case !isWaiting:
			sawWaiting = false
			lastNotWaiting = time.Now()
		case checkStarted.Sub(lastNotWaiting) >= delay:
			attempt.killAttempted = true
			attempt.killed, attempt.killErr = kill(ctx, connID)
			if !errors.Is(attempt.killErr, errBlockerLookupFailed) {
				return attempt
			}
			// The kill could not list the blockers, so it killed nothing.
			// Look again once a poll interval has passed, and only if the
			// statement is still waiting then. This check succeeded and saw
			// the wait, so a single failed check after it keeps the wait.
			if !lookupFailed {
				logger.Warn("could not list the sessions blocking the statement; looking again while it waits", "error", attempt.killErr)
				lookupFailed = true
			}
			sawWaiting = true
			lastCheckFailed = false
			next.Reset(killPollInterval)
			continue
		default:
			sawWaiting = true
		}
		lastCheckFailed = err != nil
		next.Reset(untilNextCheck(time.Now(), lastNotWaiting, delay, sawWaiting))
	}
}

// untilNextCheck is how long the kill worker waits before its next check: one
// poll interval, or less when the statement is waiting and would reach the
// delay sooner, and no time at all when it has already reached it, so the kill
// lands at the delay rather than on the next poll.
// Without that, a delay just under the lock wait timeout could fall between two
// polls, and the statement would time out before any kill. A statement last
// seen running keeps the poll interval, so a short delay never turns the polls
// into a busy loop.
func untilNextCheck(now, lastNotWaiting time.Time, delay time.Duration, waiting bool) time.Duration {
	untilDelay := lastNotWaiting.Add(delay).Sub(now)
	if waiting && untilDelay < killPollInterval {
		return max(untilDelay, 0)
	}
	return killPollInterval
}

// blockerSurvivesKill reports whether the attempt's kill left a blocker that
// no kill ends, and why. It does not cover a kill that found nothing to end:
// that blocker may have finished on its own, or a new one taken its place,
// and the next attempt's kill handles either.
func blockerSurvivesKill(a forceExecAttempt) (reason string, survives bool) {
	switch {
	case errors.Is(a.killErr, ErrTableLockFound):
		return "an explicit table lock blocks it, and force-kill does not end LOCK TABLES sessions", true
	case errors.Is(a.killErr, errHeavyTransactionSkipped):
		return "a blocking transaction is too heavy to roll back safely, and force-kill does not end it", true
	case errors.Is(a.killErr, &mysql.MySQLError{Number: parsermysql.ErrKillDenied}):
		return "the user may not kill a blocking session: it needs CONNECTION_ADMIN or SUPER (or, on RDS and Aurora, EXECUTE on mysql.rds_kill), and SYSTEM_USER if the session belongs to a SYSTEM_USER account", true
	}
	return "", false
}

func shouldRetryForceExecAfterKill(err error, killAttempted bool) bool {
	return killAttempted && isLockWaitTimeout(err)
}

func isLockWaitTimeout(err error) bool {
	val, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && val.Number == parsermysql.ErrLockWaitTimeout
}

// Exec is like db.Exec but only returns an error.
// This makes it a little bit easier to use in error handling.
// It accepts args which are escaped client side using the sqlescape library.
// i.e. %n is an identifier, %? is automatic type conversion on a variable,
// and %r splices a sqlescape.RawSQL argument in verbatim (for raw user SQL
// such as an ALTER clause, which must never be concatenated into the format
// string).
func Exec(ctx context.Context, db *sql.DB, stmt string, args ...any) error {
	stmt, err := sqlescape.EscapeSQL(stmt, args...)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, stmt)
	return err
}

// ExecKillOnCancel is like Exec, for a statement that must not take effect
// after the caller has given up on it, such as DDL that can wait for a
// metadata lock. It runs the statement on a session of its own, and when the
// caller cancels it, ends the statement on the server before returning, as
// ForceExec does: with KILL QUERY, waiting for the statement's reply, and if
// that fails by killing the session and waiting for it to exit (see
// execEndingOnCancel). Unlike ForceExec it never kills the sessions blocking
// the statement. A cancelled statement that the server reports succeeded
// returns nil: it took effect before the kill. When the cancelled
// statement's end cannot be confirmed, the error is a
// *CancelledStatementError.
func ExecKillOnCancel(ctx context.Context, db *sql.DB, logger *slog.Logger, stmt string, args ...any) error {
	stmt, err := sqlescape.EscapeSQL(stmt, args...)
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	target, err := readKillTarget(ctx, conn)
	if err != nil {
		return errors.Join(err, conn.Close())
	}
	interrupt, err := execEndingOnCancel(ctx, db, conn, target, stmt, logger)
	if ctx.Err() != nil {
		discarded, err := endCancelled(ctx, db, conn, int(target.ThreadID), err, interrupt, logger)
		if discarded {
			return err
		}
		return errors.Join(err, conn.Close())
	}
	return errors.Join(err, conn.Close())
}

// analyzeAttempts is how many times AnalyzeTable runs ANALYZE TABLE before
// it gives up on an Error row, and analyzeRetryDelay the pause between them.
var (
	analyzeAttempts   = 3
	analyzeRetryDelay = time.Second
)

// analyzeErrorRow is an ANALYZE TABLE result row with Msg_type="Error".
type analyzeErrorRow struct {
	name, msgType, msgText string
}

func (e *analyzeErrorRow) Error() string {
	return fmt.Sprintf("ANALYZE TABLE %s failed: %s: %s", e.name, e.msgType, e.msgText)
}

// AnalyzeTable runs ANALYZE TABLE for schemaName.tableName on db. An empty
// schemaName leaves the table unqualified, so it resolves against db's default
// database (required through a Vitess vtgate, where qualifying is wrong). It
// reads the result set rather than using Exec because ANALYZE reports a
// failure such as a missing table as a Msg_type="Error" row (not a statement
// error), which would otherwise be a silent no-op.
//
// ANALYZE also reports a lock wait timeout as an Error row, with no error code
// to tell it apart from a permanent failure. A run calls this after its whole
// copy, so a transient lock should not end it: an Error row is retried up to
// analyzeAttempts times, and only the last one is returned. A statement error
// is returned at once.
func AnalyzeTable(ctx context.Context, db *sql.DB, logger *slog.Logger, schemaName, tableName string) error {
	var stmt, name string
	var err error
	if schemaName == "" {
		stmt, err = sqlescape.EscapeSQL("ANALYZE TABLE %n", tableName)
		name = tableName
	} else {
		stmt, err = sqlescape.EscapeSQL("ANALYZE TABLE %n.%n", schemaName, tableName)
		name = schemaName + "." + tableName
	}
	if err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		err = analyzeOnce(ctx, db, logger, stmt, name)
		var errRow *analyzeErrorRow
		if err == nil || !errors.As(err, &errRow) || attempt >= analyzeAttempts {
			return err
		}
		if logger != nil {
			logger.Warn("ANALYZE TABLE failed; retrying", "table", name, "attempt", attempt, "error", err)
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, context.Cause(ctx))
		case <-time.After(analyzeRetryDelay):
		}
	}
}

// analyzeOnce runs stmt once and checks its result rows. An Error row is
// returned as an *analyzeErrorRow.
func analyzeOnce(ctx context.Context, db *sql.DB, logger *slog.Logger, stmt, name string) error {
	rows, err := db.QueryContext(ctx, stmt)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(rows)
	for rows.Next() {
		// ANALYZE TABLE returns: Table, Op, Msg_type, Msg_text.
		var tbl, op, msgType, msgText string
		if err := rows.Scan(&tbl, &op, &msgType, &msgText); err != nil {
			return err
		}
		// Only Msg_type = "Error" indicates the statistics were not refreshed.
		// Other rows ("status", "note", "warning") are not failures even when
		// Msg_text is not "OK" (e.g. "Table is already up to date"); accept
		// them, logging anything non-OK as a warning for visibility.
		if strings.EqualFold(msgType, "error") {
			return &analyzeErrorRow{name: name, msgType: msgType, msgText: msgText}
		}
		if !strings.EqualFold(msgText, "OK") && logger != nil {
			logger.Warn("ANALYZE TABLE reported a non-OK message",
				"table", name,
				"msg_type", msgType,
				"msg_text", msgText,
			)
		}
	}
	return rows.Err()
}
