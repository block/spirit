package dbconn

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// Shorten the pooled-connection lifetime for the whole dbconn test binary.
	// TestAdvisoryLockSurvivesConnMaxLifetime must observe a connection
	// outliving its ConnMaxLifetime; with the 3-minute default that test would
	// take minutes, and mutating this global from within the test would race
	// with other tests calling New(). Setting it once here, before any test
	// runs, is race-free and bounds that test to a few seconds (it uses
	// t.Parallel() so the wait overlaps the rest of the suite).
	maxConnLifetime = 5 * time.Second
	goleak.VerifyTestMain(m)
}

func TestBackoffDuration(t *testing.T) {
	// Every retry — including the first (attempt 0) — must back off for a
	// non-zero duration. The previous formula slept 0ns on attempt 0 and
	// whenever the jitter rolled 0, so the retry-storm protection silently did
	// not apply. We take multiple samples per attempt to cover a variety of
	// jitter values without sleeping.
	for attempt := range 6 {
		upper := time.Duration((attempt+1)*10) * time.Millisecond
		for range 200 {
			d := backoffDuration(attempt)
			require.Positivef(t, d, "attempt %d backed off for 0ns", attempt)
			require.LessOrEqualf(t, d, upper, "attempt %d exceeded its max of %s", attempt, upper)
		}
	}
}

func getVariable(trx *sql.Tx, name string, sessionScope bool) (string, error) {
	var value string
	scope := "GLOBAL"
	if sessionScope {
		scope = "SESSION"
	}
	err := trx.QueryRowContext(context.Background(), "SELECT @@"+scope+"."+name).Scan(&value)
	return value, err
}

func TestLockWaitTimeouts(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	trx, err := db.BeginTx(context.Background(), nil) // not strictly required.
	require.NoError(t, err)

	lockWaitTimeout, err := getVariable(trx, "lock_wait_timeout", true)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(config.LockWaitTimeout), lockWaitTimeout)

	innodbLockWaitTimeout, err := getVariable(trx, "innodb_lock_wait_timeout", true)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(config.InnodbLockWaitTimeout), innodbLockWaitTimeout)

	waitTimeout, err := getVariable(trx, "wait_timeout", true)
	require.NoError(t, err)
	require.Equal(t, "600", waitTimeout)
	require.NoError(t, trx.Rollback())
}

func TestRetryableTrx(t *testing.T) {
	t.Parallel()
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	err = Exec(t.Context(), db, "DROP TABLE IF EXISTS test.dbexec")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "CREATE TABLE test.dbexec (id INT NOT NULL PRIMARY KEY, colb int)")
	require.NoError(t, err)

	stmts := []string{
		"INSERT INTO test.dbexec (id, colb) VALUES (1, 1)",
		"", // test empty
		"INSERT INTO test.dbexec (id, colb) VALUES (2, 2)",
	}
	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, NewDBConfig(), stmts...)
	require.NoError(t, err)

	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, NewDBConfig(), "INSERT INTO test.dbexec (id, colb) VALUES (2, 2)") // duplicate
	require.Error(t, err)

	// duplicate, but creates a warning; IgnoreDupKeyWarnings tolerates the dup-key warning.
	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, NewDBConfig(), "INSERT IGNORE INTO test.dbexec (id, colb) VALUES (2, 2)")
	require.NoError(t, err)

	// duplicate, but warning not ignored
	_, err = RetryableTransaction(t.Context(), db, ErrorOnDupKey, NewDBConfig(), "INSERT IGNORE INTO test.dbexec (id, colb) VALUES (2, 2)")
	require.Error(t, err)

	// start a transaction, acquire a lock for long enough that the first attempt times out
	// but a retry is successful.
	config.InnodbLockWaitTimeout = 1
	db, err = New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	trx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = trx.ExecContext(t.Context(), "SELECT * FROM test.dbexec WHERE id = 1 FOR UPDATE")
	require.NoError(t, err)
	// require.* must run on the test goroutine (testifylint go-require): the
	// rollback releases the FOR UPDATE lock so RetryableTransaction's retry
	// succeeds, so do it concurrently and check its error back on the main
	// goroutine.
	rollbackErr := make(chan error, 1)
	go func() {
		time.Sleep(2 * time.Second)
		rollbackErr <- trx.Rollback()
	}()
	rowsAffected, err := RetryableTransaction(
		t.Context(),
		db,
		ErrorOnDupKey,
		config,
		"UPDATE test.dbexec SET colb=colb+1 WHERE id = 2",
		"UPDATE test.dbexec SET colb=123 WHERE id = 1",
	)
	require.NoError(t, err)
	require.EqualValues(t, 2, rowsAffected, "rolled-back attempts must not contribute affected rows")
	require.NoError(t, <-rollbackErr)
	require.NoError(t, db.Close())

	// Same again, but make the retry unsuccessful
	config.InnodbLockWaitTimeout = 1
	config.MaxRetries = 2
	db, err = New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	trx, err = db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = trx.ExecContext(t.Context(), "SELECT * FROM test.dbexec WHERE id = 2 FOR UPDATE")
	require.NoError(t, err)
	rowsAffected, err = RetryableTransaction(
		t.Context(),
		db,
		ErrorOnDupKey,
		config,
		"UPDATE test.dbexec SET colb=colb+1 WHERE id = 1",
		"UPDATE test.dbexec SET colb=123 WHERE id = 2",
	) // this will fail, since it times out and exhausts retries.
	require.Error(t, err)
	require.Zero(t, rowsAffected, "rolled-back attempts must not report affected rows")
	err = trx.Rollback() // now we can rollback.
	require.NoError(t, err)
}

func TestCanRetryError(t *testing.T) {
	// Server-side errors that are retryable.
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1205})) // lock wait timeout
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1213})) // deadlock
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1317})) // query interrupted (killed query)
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1290})) // read only (only seen if RejectReadOnly is disabled)
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1792})) // can't execute in read-only transaction (only seen if RejectReadOnly is disabled)
	require.True(t, canRetryError(&mysql.MySQLError{Number: 1836})) // read only mode (only seen if RejectReadOnly is disabled)

	// Connection-level failures from go-sql-driver are plain errors, not
	// *mysql.MySQLError, and must be classified as retryable: this is how a
	// lost connection, killed connection, or Aurora failover (with
	// RejectReadOnly enabled) surfaces to spirit.
	require.True(t, canRetryError(driver.ErrBadConn))
	require.True(t, canRetryError(mysql.ErrInvalidConn))

	// Wrapped variants must also be detected.
	require.True(t, canRetryError(fmt.Errorf("exec failed: %w", &mysql.MySQLError{Number: 1213})))
	require.True(t, canRetryError(fmt.Errorf("exec failed: %w", driver.ErrBadConn)))
	require.True(t, canRetryError(fmt.Errorf("exec failed: %w", mysql.ErrInvalidConn)))

	// Fatal errors must not be retried.
	require.False(t, canRetryError(nil))
	require.False(t, canRetryError(errors.New("not a mysql error")))
	require.False(t, canRetryError(&mysql.MySQLError{Number: 1064})) // syntax error
	require.False(t, canRetryError(&mysql.MySQLError{Number: 1062})) // duplicate key
}

func TestIsConnectionLossError(t *testing.T) {
	// Connection-loss errors: the client cannot know whether the statement
	// it sent was executed by the server.
	require.True(t, IsConnectionLossError(driver.ErrBadConn))
	require.True(t, IsConnectionLossError(mysql.ErrInvalidConn))
	require.True(t, IsConnectionLossError(io.EOF))
	require.True(t, IsConnectionLossError(&mysql.MySQLError{Number: 2003}))                                    // CR_CONN_HOST_ERROR relayed by a proxy
	require.True(t, IsConnectionLossError(&mysql.MySQLError{Number: 2013}))                                    // CR_SERVER_LOST relayed by a proxy
	require.True(t, IsConnectionLossError(&mysql.MySQLError{Number: parsermysql.ErrClientInteractionTimeout})) // killed by wait_timeout

	// Wrapped variants must also be detected.
	require.True(t, IsConnectionLossError(fmt.Errorf("rename failed: %w", driver.ErrBadConn)))
	require.True(t, IsConnectionLossError(fmt.Errorf("rename failed: %w", mysql.ErrInvalidConn)))
	require.True(t, IsConnectionLossError(fmt.Errorf("rename failed: %w", io.EOF)))

	// Deterministic SQL errors are not connection loss: the server has
	// positively reported that the statement failed.
	require.False(t, IsConnectionLossError(nil))
	require.False(t, IsConnectionLossError(errors.New("not a mysql error")))
	require.False(t, IsConnectionLossError(&mysql.MySQLError{Number: 1205})) // lock wait timeout
	require.False(t, IsConnectionLossError(&mysql.MySQLError{Number: 1213})) // deadlock
	require.False(t, IsConnectionLossError(&mysql.MySQLError{Number: 1146})) // no such table
	require.False(t, IsConnectionLossError(context.DeadlineExceeded))
	require.False(t, IsConnectionLossError(context.Canceled))
}

func TestIsLockContentionError(t *testing.T) {
	// InnoDB lock contention: the two codes a writer can provoke in itself, and
	// therefore the two that respond to lowering write concurrency.
	require.True(t, IsLockContentionError(&mysql.MySQLError{Number: 1205})) // lock wait timeout
	require.True(t, IsLockContentionError(&mysql.MySQLError{Number: 1213})) // deadlock

	// Wrapped variants must also be detected. This is the shape the real caller
	// sees: flushBatch wraps mysql_applier.go's upsert, which wraps the error
	// RetryableTransaction returned bare after exhausting MaxRetries. If any
	// link in that chain is ever changed to %v, the contention path goes
	// silently inert, so pin the depth the production chain actually has.
	require.True(t, IsLockContentionError(fmt.Errorf("failed to upsert rows: %w",
		fmt.Errorf("failed to execute upsert: %w", &mysql.MySQLError{Number: 1205}))))

	// Everything else must be excluded. Not because these are unretryable —
	// 1317 and the read-only codes are all retryable, and 2013/4031 are
	// connection loss — but because none of them are contention, so none of
	// them get quieter when the flush narrows itself. Misclassifying one would
	// burn the serial retry pass on a permanent failure, ratchet the AIMD
	// controller down to concurrency 1, and log "reducing flush concurrency
	// after lock contention" at an operator who is looking at something else.
	require.False(t, IsLockContentionError(nil))
	require.False(t, IsLockContentionError(errors.New("not a mysql error")))
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1062}))                                    // duplicate key
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1064}))                                    // syntax error
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1146}))                                    // no such table
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1317}))                                    // query interrupted: retryable, not contention
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1406}))                                    // data too long
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 1836}))                                    // read only mode: retryable, not contention
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: 2013}))                                    // CR_SERVER_LOST: connection loss, not contention
	require.False(t, IsLockContentionError(&mysql.MySQLError{Number: parsermysql.ErrClientInteractionTimeout})) // killed by wait_timeout: connection loss
	require.False(t, IsLockContentionError(driver.ErrBadConn))
	require.False(t, IsLockContentionError(mysql.ErrInvalidConn))
	require.False(t, IsLockContentionError(context.DeadlineExceeded))
	require.False(t, IsLockContentionError(context.Canceled))
}

func TestIsDeadlockError(t *testing.T) {
	require.True(t, IsDeadlockError(&mysql.MySQLError{Number: 1213}))
	// The shape the copy path sees: writeChunklet wraps the error
	// RetryableTransaction returned bare.
	require.True(t, IsDeadlockError(fmt.Errorf("failed to execute chunklet insert on shard 0: %w", &mysql.MySQLError{Number: 1213})))

	// A lock wait timeout is contention but not a deadlock: the copy path
	// keeps failing it after MaxRetries rather than splitting around it.
	require.False(t, IsDeadlockError(&mysql.MySQLError{Number: 1205}))
	require.False(t, IsDeadlockError(nil))
	require.False(t, IsDeadlockError(errors.New("not a mysql error")))
	require.False(t, IsDeadlockError(&mysql.MySQLError{Number: 1062}))
	require.False(t, IsDeadlockError(driver.ErrBadConn))
	require.False(t, IsDeadlockError(context.DeadlineExceeded))
}

// testRetryableTrxSurvivesKill blocks an UPDATE behind a row lock, kills it
// with killStmtFmt ("KILL QUERY %d" or "KILL %d"), releases the lock, and
// asserts that RetryableTransaction retries and ultimately succeeds.
func testRetryableTrxSurvivesKill(t *testing.T, tableName, killStmtFmt string) {
	config := NewDBConfig()
	// Give plenty of headroom so the first attempt fails because it is
	// killed (the behavior under test) rather than hitting a (similarly
	// retryable) innodb lock wait timeout first.
	config.InnodbLockWaitTimeout = 15
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS %n", tableName))
	require.NoError(t, Exec(t.Context(), db, "CREATE TABLE %n (id INT NOT NULL PRIMARY KEY, colb INT)", tableName))
	require.NoError(t, Exec(t.Context(), db, "INSERT INTO %n (id, colb) VALUES (1, 0)", tableName))

	// Hold a row lock so the UPDATE below blocks, giving us time to find it
	// in the processlist and kill it.
	blocker, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = blocker.ExecContext(t.Context(), fmt.Sprintf("SELECT * FROM `%s` WHERE id = 1 FOR UPDATE", tableName))
	require.NoError(t, err)

	updateStmt := fmt.Sprintf("UPDATE `%s` SET colb = 99 WHERE id = 1", tableName)
	killDone := make(chan struct{})
	go func() {
		defer close(killDone)
		// Find the blocked UPDATE in the processlist.
		var pid int
		for range 200 {
			err := db.QueryRowContext(t.Context(),
				"SELECT processlist_id FROM performance_schema.threads WHERE processlist_info = ?",
				updateStmt).Scan(&pid)
			if err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if pid == 0 {
			t.Error("timed out waiting for the UPDATE to appear in the processlist")
			_ = blocker.Rollback()
			return
		}
		_, err := db.ExecContext(t.Context(), fmt.Sprintf(killStmtFmt, pid))
		assert.NoError(t, err)
		// Release the row lock so the retry can succeed.
		assert.NoError(t, blocker.Rollback())
	}()

	// The first attempt is killed mid-statement. RetryableTransaction must
	// classify the failure as retryable and succeed on a later attempt.
	_, err = RetryableTransaction(t.Context(), db, ErrorOnDupKey, config, updateStmt)
	<-killDone
	require.NoError(t, err)

	var colb int
	require.NoError(t, db.QueryRowContext(t.Context(), fmt.Sprintf("SELECT colb FROM `%s` WHERE id = 1", tableName)).Scan(&colb))
	require.Equal(t, 99, colb)
	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS %n", tableName))
}

// TestRetryableTrxRetriesKilledQuery covers ER_QUERY_INTERRUPTED (1317):
// KILL QUERY aborts the statement but leaves the connection intact. This is
// what spirit's own force-kill machinery and DBA-issued KILL QUERY produce.
func TestRetryableTrxRetriesKilledQuery(t *testing.T) {
	testRetryableTrxSurvivesKill(t, "retry_kill_query", "KILL QUERY %d")
}

// TestRetryableTrxRetriesKilledConnection covers a connection that dies
// mid-statement. The driver reports this as mysql.ErrInvalidConn (or
// driver.ErrBadConn), not as a *mysql.MySQLError — the same shape as a
// network blip or an Aurora failover. The retry begins a fresh transaction,
// for which database/sql transparently provides a new connection.
func TestRetryableTrxRetriesKilledConnection(t *testing.T) {
	testRetryableTrxSurvivesKill(t, "retry_kill_conn", "KILL %d")
}

func TestShouldRetryForceExecAfterKill(t *testing.T) {
	require.False(t, shouldRetryForceExecAfterKill(nil, true))
	require.False(t, shouldRetryForceExecAfterKill(&mysql.MySQLError{Number: parsermysql.ErrLockWaitTimeout}, false))
	require.False(t, shouldRetryForceExecAfterKill(&mysql.MySQLError{Number: parsermysql.ErrLockDeadlock}, true))
	require.False(t, shouldRetryForceExecAfterKill(errors.New("not a mysql error"), true))
	require.True(t, shouldRetryForceExecAfterKill(&mysql.MySQLError{Number: parsermysql.ErrLockWaitTimeout}, true))
	require.True(t, shouldRetryForceExecAfterKill(fmt.Errorf("force exec failed: %w",
		&mysql.MySQLError{Number: parsermysql.ErrLockWaitTimeout}), true))
}

// killedSessionLingersReason is why tests that KILL an idle session holding a
// metadata lock skip before MySQL 8.0.29: on 8.0.28 the KILLed session
// intermittently never exits and keeps its metadata lock GRANTED, so every
// ForceExec attempt ends in a lock wait timeout, and a KILLed LOCK TABLES
// session keeps blocking writers to its table (block/spirit#1303). The cause
// is not confirmed: these are also the real-kill tests whose killed session
// runs on a dbconn.New pool, which defaults to TLS PREFERRED, so TLS is an
// alternative explanation.
const killedSessionLingersReason = "a KILLed idle session can keep its metadata lock indefinitely"

func TestForceExec(t *testing.T) {
	testutils.SkipFromMySQLVersion(t, "9.7.0", blockerLookupFailsReason)
	testutils.SkipBeforeMySQLVersion(t, "8.0.29", killedSessionLingersReason)
	config := NewDBConfig()
	config.LockWaitTimeout = 1 // as short as possible.
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	err = Exec(t.Context(), db, "DROP TABLE IF EXISTS requires_mdl")
	require.NoError(t, err)

	err = Exec(t.Context(), db, "CREATE TABLE requires_mdl (id INT NOT NULL PRIMARY KEY, colb int)")
	require.NoError(t, err)

	ti := table.NewTableInfo(db, "test", "requires_mdl")
	err = ti.SetInfo(t.Context())
	require.NoError(t, err)

	trx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer trx.Rollback()                                                //nolint: errcheck
	_, err = trx.ExecContext(t.Context(), "SELECT * FROM requires_mdl") // just a select, nothing else.
	require.NoError(t, err)

	// Under a normal exec applying an instant change will fail due to MDL timeout
	err = Exec(t.Context(), db, "ALTER TABLE requires_mdl ALGORITHM=INSTANT, ADD COLUMN colc INT")
	require.Error(t, err)

	// But change it to forceexec and it will work!
	err = ForceExec(t.Context(), db, []*table.TableInfo{ti}, config, slog.Default(), "ALTER TABLE requires_mdl ALGORITHM=INSTANT, ADD COLUMN colc INT")
	require.NoError(t, err)
}

// TestExecRawVerb tests that the %r verb splices user SQL verbatim, with no
// format interpretation. Sequences like %n, %? and %% appear legitimately
// inside string literals of user-provided DDL, and must reach the server
// exactly as written.
func TestExecRawVerb(t *testing.T) {
	db, err := New(testutils.DSN(), NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	err = Exec(t.Context(), db, "DROP TABLE IF EXISTS execraw_percent, execraw_percent2")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "CREATE TABLE %n (id INT NOT NULL PRIMARY KEY, %r)",
		"execraw_percent",
		sqlescape.RawSQL("b VARCHAR(20) NOT NULL DEFAULT '50%% off' COMMENT '100%new, a%?b'"))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, Exec(context.Background(), db, "DROP TABLE IF EXISTS execraw_percent"))
	}()

	// The literals must land exactly as written: %% is two percent signs to
	// MySQL (not an escape), and %n / %? are plain text.
	var tbl, createStmt string
	require.NoError(t, db.QueryRowContext(t.Context(), "SHOW CREATE TABLE execraw_percent").Scan(&tbl, &createStmt))
	require.Contains(t, createStmt, "DEFAULT '50%% off'")
	require.Contains(t, createStmt, "COMMENT '100%new, a%?b'")

	// The same text placed in the format string itself is misinterpreted:
	// %n and %? try to consume arguments that don't exist. Pin the message so
	// a leftover execraw_percent2 ("table already exists") can never satisfy
	// this assertion for the wrong reason.
	err = Exec(t.Context(), db,
		"CREATE TABLE execraw_percent2 (id INT NOT NULL PRIMARY KEY, b VARCHAR(20) NOT NULL COMMENT '100%new')")
	require.ErrorContains(t, err, "missing arguments")

	// A plain string is not accepted for %r: the sqlescape.RawSQL conversion
	// is the explicit assertion that the text is safe to splice.
	err = Exec(t.Context(), db, "ALTER TABLE %n %r", "execraw_percent", "ADD COLUMN c INT")
	require.ErrorContains(t, err, "expect sqlescape.RawSQL")
}

// TestAnalyzeTable verifies that AnalyzeTable inspects the ANALYZE TABLE
// result set and surfaces a missing table as an error, rather than silently
// returning nil: ANALYZE reports it as a Msg_type="Error" row, not a statement
// error, so a plain Exec would succeed. Both the unqualified form (resolved
// against the connection's default database) and the qualified form are
// covered.
func TestAnalyzeTable(t *testing.T) {
	// A missing table is an Error row on every attempt; don't wait between them.
	defer func(d time.Duration) { analyzeRetryDelay = d }(analyzeRetryDelay)
	analyzeRetryDelay = time.Millisecond
	dbName, scopedDB := testutils.CreateUniqueTestDatabase(t)
	_, err := scopedDB.ExecContext(t.Context(), "CREATE TABLE present (id INT PRIMARY KEY)")
	require.NoError(t, err)

	db, err := New(testutils.DSN(), NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	logger := slog.Default()

	// Unqualified, on a connection whose default database holds the table.
	// A freshly-created table analyzes cleanly (Msg_type "status").
	require.NoError(t, AnalyzeTable(t.Context(), scopedDB, logger, "", "present"))
	// Re-analyzing succeeds too, even though it may report a non-OK status row
	// ("Table is already up to date") — only Msg_type="Error" is a failure.
	require.NoError(t, AnalyzeTable(t.Context(), scopedDB, logger, "", "present"))
	err = AnalyzeTable(t.Context(), scopedDB, logger, "", "does_not_exist")
	require.ErrorContains(t, err, "ANALYZE TABLE does_not_exist failed: Error")

	// Qualified, on a connection whose default database is a different one.
	require.NoError(t, AnalyzeTable(t.Context(), db, logger, dbName, "present"))
	err = AnalyzeTable(t.Context(), db, logger, dbName, "does_not_exist")
	require.ErrorContains(t, err, "ANALYZE TABLE "+dbName+".does_not_exist failed: Error")

	// A nil logger is accepted (the non-OK warning is skipped).
	require.NoError(t, AnalyzeTable(t.Context(), db, nil, dbName, "present"))
}

// TestAnalyzeTableOutlastsTransientLock: a lock that outlives one
// lock_wait_timeout makes ANALYZE return an Error row. That is transient,
// not a reason to abandon a finished copy, so AnalyzeTable retries it.
func TestAnalyzeTableOutlastsTransientLock(t *testing.T) {
	t.Parallel()
	dbName, scopedDB := testutils.CreateUniqueTestDatabase(t)
	_, err := scopedDB.ExecContext(t.Context(), "CREATE TABLE t (id INT PRIMARY KEY)")
	require.NoError(t, err)

	cfg := NewDBConfig()
	cfg.LockWaitTimeout = 1
	db, err := New(testutils.DSN(), cfg)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	holder, err := scopedDB.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	_, err = holder.ExecContext(t.Context(), "LOCK TABLES t WRITE")
	require.NoError(t, err)
	unlocked := make(chan struct{})
	go func() {
		defer close(unlocked)
		time.Sleep(1500 * time.Millisecond)
		if _, err := holder.ExecContext(context.Background(), "UNLOCK TABLES"); err != nil {
			t.Log(err)
		}
	}()
	defer func() { <-unlocked }()

	require.NoError(t, AnalyzeTable(t.Context(), db, nil, dbName, "t"))
}

// TestForceExecRawVerb tests that ForceExec supports the %r verb, while
// preserving its kill-timer behavior: a connection holding a metadata lock
// on the table is force-killed so the DDL succeeds.
func TestForceExecRawVerb(t *testing.T) {
	testutils.SkipFromMySQLVersion(t, "9.7.0", blockerLookupFailsReason)
	testutils.SkipBeforeMySQLVersion(t, "8.0.29", killedSessionLingersReason)
	config := NewDBConfig()
	config.LockWaitTimeout = 1 // as short as possible.
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	err = Exec(t.Context(), db, "DROP TABLE IF EXISTS forceexecraw_percent")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "CREATE TABLE forceexecraw_percent (id INT NOT NULL PRIMARY KEY, colb int)")
	require.NoError(t, err)
	defer func() {
		require.NoError(t, Exec(context.Background(), db, "DROP TABLE IF EXISTS forceexecraw_percent"))
	}()

	ti := table.NewTableInfo(db, "test", "forceexecraw_percent")
	err = ti.SetInfo(t.Context())
	require.NoError(t, err)

	// Hold a metadata lock on the table with an open transaction.
	trx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer trx.Rollback()                                                        //nolint: errcheck
	_, err = trx.ExecContext(t.Context(), "SELECT * FROM forceexecraw_percent") // just a select, nothing else.
	require.NoError(t, err)

	// The clause contains %% and %n inside string literals; spliced via %r
	// they must not be interpreted, and the MDL blocker must still be
	// force-killed.
	err = ForceExec(t.Context(), db, []*table.TableInfo{ti}, config, slog.Default(),
		"ALTER TABLE %n ALGORITHM=INSTANT, %r", ti.TableName,
		sqlescape.RawSQL("ADD COLUMN colc VARCHAR(20) NOT NULL DEFAULT '50%% off' COMMENT '100%new'"))
	require.NoError(t, err)

	var tbl, createStmt string
	require.NoError(t, db.QueryRowContext(t.Context(), "SHOW CREATE TABLE forceexecraw_percent").Scan(&tbl, &createStmt))
	require.Contains(t, createStmt, "DEFAULT '50%% off'")
	require.Contains(t, createStmt, "COMMENT '100%new'")
}

// TestForceExecBadFormatString tests that ForceExec returns an error (rather
// than panicking mid-flight) when the format string cannot be escaped, e.g. a
// %? specifier with no matching argument. The escape now happens before the
// kill worker starts, so a bad format string can never fire the killer.
func TestForceExecBadFormatString(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	err = ForceExec(t.Context(), db, nil, config, slog.Default(), "SELECT %?")
	require.Error(t, err)
	require.ErrorContains(t, err, "missing arguments")
}

// TestRangeOptimizerRefusal covers the ER_CAPACITY_EXCEEDED (3170) branch of
// the warning inspection: when range_optimizer_max_mem_size is too low MySQL
// silently falls back to a table scan, so RetryableTransaction refuses the
// statement instead of letting a chunk-ranged query scan the whole table.
// (Previously exercised through the legacy unbuffered copier's
// INSERT ... SELECT; the copier no longer issues ranged writes itself.)
func TestRangeOptimizerRefusal(t *testing.T) {
	config := NewDBConfig()
	config.RangeOptimizerMaxMemSize = 1024 // 1KB: low enough that a many-range scan trips it
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	err = Exec(t.Context(), db, "DROP TABLE IF EXISTS test.rangeopt1, test.rangeopt2")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "CREATE TABLE test.rangeopt1 (a INT NOT NULL, b INT NOT NULL, c INT, PRIMARY KEY (a, b))")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "CREATE TABLE test.rangeopt2 (a INT NOT NULL, b INT NOT NULL, c INT, PRIMARY KEY (a, b))")
	require.NoError(t, err)
	err = Exec(t.Context(), db, "INSERT INTO test.rangeopt1 VALUES (1,1,1),(2,2,2),(3,3,3)")
	require.NoError(t, err)

	// A predicate with many ranges over the composite PK (the shape the
	// chunker generates) exceeds the 1KB budget and raises warning 3170.
	preds := make([]string, 0, 200)
	for i := range 200 {
		preds = append(preds, fmt.Sprintf("(a = %d AND b >= %d)", i, i))
	}
	query := "INSERT INTO test.rangeopt2 SELECT * FROM test.rangeopt1 WHERE " + strings.Join(preds, " OR ")
	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, config, query)
	require.ErrorContains(t, err, "Please decrease the target-chunk-size")
}

// An unsafe warning reads as one sentence naming its code, and stays
// classifiable by that code through errors.As.
func TestUnsafeWarningError(t *testing.T) {
	err := &UnsafeWarningError{Warning: &mysql.MySQLError{
		Number:  1364,
		Message: "Field 'name' doesn't have a default value",
	}}

	assert.Equal(t, "unsafe warning 1364: Field 'name' doesn't have a default value", err.Error())

	wrapped := fmt.Errorf("failed to execute upsert: %w", err)
	warning, ok := errors.AsType[*mysql.MySQLError](wrapped)
	require.True(t, ok, "the warning code is not recoverable from the error chain")
	assert.Equal(t, uint16(1364), warning.Number)
}

// The type is exported, so a caller can hold one carrying no warning. Reading
// its text or unwrapping it must not panic, and the empty chain must not
// present a typed nil as a non-nil error.
func TestUnsafeWarningErrorWithoutWarning(t *testing.T) {
	err := &UnsafeWarningError{}

	assert.Equal(t, "unsafe warning", err.Error())
	require.NoError(t, errors.Unwrap(err))

	_, ok := errors.AsType[*mysql.MySQLError](err)
	assert.False(t, ok, "an absent warning must not match as a MySQL error")
}

// A warning MySQL raises on a statement that itself returned no error still
// stops the transaction, and carries the code that says why.
func TestRetryableTransactionUnsafeWarningCarriesCode(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS test.unsafewarn1"))
	require.NoError(t, Exec(t.Context(), db,
		"CREATE TABLE test.unsafewarn1 (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a))"))

	// INSERT IGNORE succeeds while discarding the row, so the warning is the
	// only signal that the write did not land as asked.
	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, config,
		"INSERT IGNORE INTO test.unsafewarn1 (a, b) VALUES (1, NULL)")
	require.Error(t, err)

	warning, ok := errors.AsType[*UnsafeWarningError](err)
	require.True(t, ok, "transaction error does not carry the warning: %v", err)
	assert.Equal(t, uint16(1048), warning.Warning.Number)
	assert.Contains(t, err.Error(), "unsafe warning 1048:")
}

// A value out of range for its column is clipped under Spirit's non-strict
// sql_mode, and the warning that reports the clip stops the transaction: the
// row would otherwise land holding a different value than it was written with.
func TestRetryableTransactionOutOfRangeWarningIsUnsafe(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS test.outofrangewarn1"))
	require.NoError(t, Exec(t.Context(), db,
		"CREATE TABLE test.outofrangewarn1 (a INT NOT NULL, b TINYINT NOT NULL, PRIMARY KEY (a))"))

	_, err = RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, config,
		"INSERT IGNORE INTO test.outofrangewarn1 (a, b) VALUES (1, 1000)")
	require.Error(t, err)

	warning, ok := errors.AsType[*UnsafeWarningError](err)
	require.True(t, ok, "transaction error does not carry the warning: %v", err)
	assert.Equal(t, uint16(1264), warning.Warning.Number)
	assert.Contains(t, err.Error(), "unsafe warning 1264:")
}

// A zero date is a historical value a table may hold, and Spirit's non-strict
// sql_mode copies it without a warning, so the transaction succeeds and the
// value lands as written.
func TestRetryableTransactionCopiesZeroDate(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS test.zerodate1"))
	require.NoError(t, Exec(t.Context(), db,
		"CREATE TABLE test.zerodate1 (a INT NOT NULL, b DATETIME NOT NULL, PRIMARY KEY (a))"))

	affected, err := RetryableTransaction(t.Context(), db, IgnoreDupKeyWarnings, config,
		"INSERT IGNORE INTO test.zerodate1 (a, b) VALUES (1, '0000-00-00 00:00:00')")
	require.NoError(t, err)
	assert.Equal(t, int64(1), affected)
	var got string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT CAST(b AS CHAR) FROM test.zerodate1 WHERE a = 1").Scan(&got))
	assert.Equal(t, "0000-00-00 00:00:00", got)
}

// A deprecation warning (1287) is not about the rows written, so it does not
// stop the transaction. The binlog applier raises one whenever it writes a
// value of a column in a charset MySQL has deprecated, such as ucs2, because
// it labels the value with the column's charset introducer.
func TestRetryableTransactionAllowsDeprecationWarning(t *testing.T) {
	config := NewDBConfig()
	db, err := New(testutils.DSN(), config)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS test.deprecatedwarn1"))
	require.NoError(t, Exec(t.Context(), db,
		"CREATE TABLE test.deprecatedwarn1 (a INT NOT NULL PRIMARY KEY, b VARCHAR(10) CHARACTER SET ucs2 NOT NULL)"))

	affected, err := RetryableTransaction(t.Context(), db, ErrorOnDupKey, config,
		"REPLACE INTO test.deprecatedwarn1 (a, b) VALUES (1, _ucs2 0x004D)")
	require.NoError(t, err)
	assert.Equal(t, int64(1), affected)
	var got string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT HEX(b) FROM test.deprecatedwarn1 WHERE a = 1").Scan(&got))
	assert.Equal(t, "004D", got)
}

// A session opened with StrictSQLMode runs native DDL that would rewrite a
// row as an error rather than a warning: narrowing a column over a value that
// no longer fits, and NOT NULL over a NULL, both fail and leave the table as
// it was. DDL that keeps every row as written still runs, including a full
// rebuild of a table that holds and defaults to a zero date. Spirit's default
// session, by contrast, truncates the value with only a warning.
func TestLossyNativeDDLFailsWhenSessionRefusesDataLoss(t *testing.T) {
	strict := NewDBConfig()
	strict.StrictSQLMode = true
	db, err := New(testutils.DSN(), strict)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	var mode string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT @@SESSION.sql_mode").Scan(&mode))
	require.Equal(t, "NO_AUTO_VALUE_ON_ZERO,STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION", mode)

	require.NoError(t, Exec(t.Context(), db, "DROP TABLE IF EXISTS test.strictddl1"))
	require.NoError(t, Exec(t.Context(), db,
		"CREATE TABLE test.strictddl1 (a INT NOT NULL PRIMARY KEY, "+
			"created DATETIME NOT NULL DEFAULT '0000-00-00 00:00:00', v VARCHAR(20), n VARCHAR(10) NULL)"))
	require.NoError(t, Exec(t.Context(), db,
		"INSERT INTO test.strictddl1 (a, created, v, n) VALUES (1, '0000-00-00 00:00:00', 'hello world', NULL)"))
	tbl := table.NewTableInfo(db, "test", "strictddl1")
	forceExec := func(alter string) error {
		return ForceExec(t.Context(), db, []*table.TableInfo{tbl}, strict, slog.Default(), "ALTER TABLE test.strictddl1 %r", sqlescape.RawSQL(alter))
	}

	require.NoError(t, forceExec("ADD COLUMN extra INT"))
	require.NoError(t, forceExec("ENGINE=InnoDB"))
	require.NoError(t, forceExec("ADD INDEX v_idx (v)"))

	err = forceExec("MODIFY v VARCHAR(5)")
	mysqlErr, ok := errors.AsType[*mysql.MySQLError](err)
	require.True(t, ok, "narrowing over a value that does not fit is not a MySQL error: %v", err)
	assert.Equal(t, uint16(1265), mysqlErr.Number)

	err = forceExec("MODIFY n VARCHAR(10) NOT NULL")
	mysqlErr, ok = errors.AsType[*mysql.MySQLError](err)
	require.True(t, ok, "NOT NULL over a NULL is not a MySQL error: %v", err)
	assert.Equal(t, uint16(1138), mysqlErr.Number)

	var created, v string
	var n sql.NullString
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT CAST(created AS CHAR), v, n FROM test.strictddl1 WHERE a = 1").Scan(&created, &v, &n))
	assert.Equal(t, "0000-00-00 00:00:00", created)
	assert.Equal(t, "hello world", v)
	assert.False(t, n.Valid)

	lax, err := New(testutils.DSN(), NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(lax)
	require.NoError(t, Exec(t.Context(), lax, "ALTER TABLE test.strictddl1 MODIFY v VARCHAR(5)"))
	require.NoError(t, lax.QueryRowContext(t.Context(), "SELECT v FROM test.strictddl1 WHERE a = 1").Scan(&v))
	assert.Equal(t, "hello", v)
}
