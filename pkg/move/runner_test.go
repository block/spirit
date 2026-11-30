package move

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/metrics"
	"github.com/block/spirit/pkg/sentinel"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestMoveTargetChunkSizeDefault verifies that a zero TargetChunkSize (callers
// that construct Move programmatically, bypassing the Kong default) is filled
// in by NewRunner with the buffered-copier byte budget, so the copy chunker is
// never accidentally left on the time signal.
func TestMoveTargetChunkSizeDefault(t *testing.T) {
	t.Parallel()
	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	require.Equal(t, uint64(table.DefaultTargetChunkBytes), r.move.TargetChunkSize)
}

// TestMoveWithConcurrentWrites verifies move behavior under lots of concurrent
// writes, exercising both deferred and non-deferred secondary indexes and
// reproducing the "not all changes flushed" error seen during cutover.
func TestMoveWithConcurrentWrites(t *testing.T) {
	t.Parallel()
	for _, newHosts := range []bool{false, true} {
		t.Run(fmt.Sprintf("newHosts=%t", newHosts), func(t *testing.T) {
			t.Parallel()
			testMoveWithConcurrentWrites(t, newHosts)
		})
	}
}

func testMoveWithConcurrentWrites(t *testing.T, newHosts bool) {
	// Unique (per-process) database names: the move treats any DDL in its
	// source schema as a schema change and cancels itself, so a fixed name
	// lets a concurrent `go test` against the same server kill this run by
	// dropping and recreating the schema. Fresh databases per call also give
	// the second call the empty target that targetStateCheck requires.
	sourceName, sourceDB := testutils.CreateUniqueTestDatabase(t)
	targetName, targetDB := testutils.CreateUniqueTestDatabase(t)
	sourceDSN := testutils.DSNForDatabase(sourceName)
	targetDSN := testutils.DSNForDatabase(targetName)

	// Setup source database with a table similar to the load test
	t.Logf("Creating source table for newHosts=%v", newHosts)
	testutils.RunSQLInDatabase(t, sourceName, `CREATE TABLE xfers (
		id INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
		x_token VARCHAR(36) NOT NULL,
		cents INT NOT NULL,
		currency VARCHAR(3) NOT NULL,
		s_token VARCHAR(36) NOT NULL,
		r_token VARCHAR(36) NOT NULL,
		version INT NOT NULL DEFAULT 1,
		c1 VARCHAR(20),
		c2 VARCHAR(200),
		c3 VARCHAR(10),
		t1 DATETIME,
		t2 DATETIME,
		t3 DATETIME,
		b1 TINYINT,
		b2 TINYINT,
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		UNIQUE KEY idx_x_token (x_token),
		KEY idx_s_token (s_token),
		KEY idx_r_token (r_token)
	)`)

	// Insert some initial data
	testutils.RunSQLInDatabase(t, sourceName, `INSERT INTO xfers (x_token, cents, currency, s_token, r_token, version, created_at, updated_at)
		VALUES ('initial-1', 100, 'USD', 'sender-1', 'receiver-1', 1, NOW(), NOW())`)

	// Start concurrent write load
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var wg sync.WaitGroup
	var writeCount atomic.Int64
	var errorCount atomic.Int64
	numThreads := 4

	// Start write threads
	for range numThreads {
		wg.Go(func() {
			concurrentWriteThread(ctx, sourceDB, &writeCount, &errorCount)
		})
	}

	// Give the writers a moment to start
	time.Sleep(100 * time.Millisecond)

	// Run the move operation
	move := &Move{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 2, WriteThreads: 2},
		userDataBytes: fixedServerData(newHosts),
	}

	// Run move - this should succeed even with concurrent writes
	err := move.Run()

	// Stop the write threads
	// They will start failing as soon as move.Run() finishes successfully,
	// which is fine!
	cancel()
	wg.Wait()

	// Report statistics
	t.Logf("Completed %d writes with %d errors during move operation",
		writeCount.Load(), errorCount.Load())

	// The move should succeed
	require.NoError(t, err, "Move should succeed even with concurrent writes") // not all changes flushed!!

	// Verify data was moved correctly
	var sourceCount, targetCount int
	err = sourceDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM xfers_old").Scan(&sourceCount)
	require.NoError(t, err)

	err = targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM xfers").Scan(&targetCount)
	require.NoError(t, err)

	t.Logf("Source count: %d, Target count: %d", sourceCount, targetCount)
	require.Equal(t, sourceCount, targetCount, "Source and target should have same row count")
}

// concurrentWriteThread simulates the load pattern from the load test
func concurrentWriteThread(ctx context.Context, db *sql.DB, writeCount, errorCount *atomic.Int64) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if err := doOneWriteLoop(ctx, db); err != nil {
				errorCount.Add(1)
				// Continue on error - some errors are expected during cutover
			} else {
				writeCount.Add(1)
			}
		}
	}
}

// doOneWriteLoop performs one iteration of insert + update + reads
func doOneWriteLoop(ctx context.Context, db *sql.DB) error {
	trx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = trx.Rollback()
		}
	}()

	xtoken := uuid.New().String()
	stoken := uuid.New().String()
	rtoken := uuid.New().String()

	//nolint: dupword
	_, err = trx.ExecContext(ctx, `INSERT INTO xfers (x_token, cents, currency, s_token, r_token, version, c1, c2, c3, t1, t2, t3, b1, b2, created_at, updated_at)
		VALUES (?, 100, 'USD', ?, ?, 1, HEX(RANDOM_BYTES(10)), HEX(RANDOM_BYTES(100)), HEX(RANDOM_BYTES(5)), NOW(), NOW(), NOW(), 1, 2, NOW(), NOW())`,
		xtoken, stoken, rtoken)
	if err != nil {
		return err
	}

	// Update
	_, err = trx.ExecContext(ctx, `UPDATE xfers SET version = 2, updated_at = NOW() WHERE x_token = ?`, xtoken)
	if err != nil {
		return err
	}

	// Do some cached reads
	var rows *sql.Rows
	for range 10 {
		rows, err = trx.QueryContext(ctx, `SELECT id, x_token, cents, currency, s_token, r_token, version, c1, c2, c3, t1, t2, t3, b1, b2, created_at, updated_at FROM xfers WHERE x_token = ?`, xtoken)
		if err != nil {
			return err
		}
		if rows.Err() != nil {
			return rows.Err()
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}

	return trx.Commit()
}

// TestMoveWithNewTableCreation verifies that creating a new table in the source
// database during a move cancels the move through the change feed's DDL
// notification.
//
// The CREATE TABLE is issued only once the move is parked at the sentinel
// (DeferCutOver), so the change feed is already streaming and must read it.
// Issued earlier, it can land before the feed's start position and never be
// seen; the move then ends on the sentinel wait limit, which the assertions
// below reject.
func TestMoveWithNewTableCreation(t *testing.T) {
	t.Parallel()

	sourceDSN := testutils.DSNForDatabase("source_newtable")
	targetDSN := testutils.DSNForDatabase("dest_newtable")

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS source_newtable`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS dest_newtable`)

	testutils.RunSQL(t, `CREATE DATABASE source_newtable`)
	testutils.RunSQL(t, `CREATE TABLE source_newtable.xfers (
		id INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
		x_token VARCHAR(36) NOT NULL,
		cents INT NOT NULL,
		currency VARCHAR(3) NOT NULL,
		s_token VARCHAR(36) NOT NULL,
		r_token VARCHAR(36) NOT NULL,
		version INT NOT NULL DEFAULT 1,
		c1 VARCHAR(20),
		c2 VARCHAR(200),
		c3 VARCHAR(10),
		t1 DATETIME,
		t2 DATETIME,
		t3 DATETIME,
		b1 TINYINT,
		b2 TINYINT,
		created_at DATETIME NOT NULL,
		updated_at DATETIME NOT NULL,
		UNIQUE KEY idx_x_token (x_token),
		KEY idx_s_token (s_token),
		KEY idx_r_token (r_token)
	)`)
	testutils.RunSQL(t, `INSERT INTO source_newtable.xfers (x_token, cents, currency, s_token, r_token, version, created_at, updated_at)
		VALUES (UUID(), 100, 'USD', UUID(), UUID(), 1, NOW(), NOW())`)
	for range 5 {
		testutils.RunSQL(t, `INSERT INTO source_newtable.xfers (x_token, cents, currency, s_token, r_token, version, created_at, updated_at)
			SELECT UUID(), cents, currency, UUID(), UUID(), version, NOW(), NOW() FROM source_newtable.xfers`)
	}

	testutils.RunSQL(t, `CREATE DATABASE dest_newtable`)

	// Keep DML flowing on the source, so the DDL arrives in a stream of row
	// events rather than an idle one.
	sourceDB, err := sql.Open("block-mysql", sourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(sourceDB)
	writeCtx, stopWrites := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		stopWrites()
		wg.Wait()
	}()
	var writeCount, errorCount atomic.Int64
	for range 2 {
		wg.Go(func() {
			concurrentWriteThread(writeCtx, sourceDB, &writeCount, &errorCount)
		})
	}

	runner, err := NewRunner(&Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
		Cutover:   flags.Cutover{DeferCutOver: true},
	})
	require.NoError(t, err)
	defer utils.CloseAndLog(runner)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	waitForMoveStatus(t, runner, status.WaitingOnSentinelTable, done)

	// The change feed is streaming, so it must read this DDL and abort the move.
	testutils.RunSQL(t, `CREATE TABLE source_newtable.new_table (
		id INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
		data VARCHAR(255)
	)`)

	// The sentinel wait limit bounds Run, so this timeout is only a backstop.
	// When it fires, give Run a bounded time to honour the cancel before
	// failing, so the deferred Close does not race a still-running Run.
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(2 * time.Minute):
		cancel()
		select {
		case err := <-done:
			t.Fatalf("move did not return after a new table was created in the source schema; it returned %v only once cancelled", err)
		case <-time.After(30 * time.Second):
			t.Fatal("move did not return after a new table was created in the source schema, nor within 30s of being cancelled")
		}
	}

	// Only the DDL notification raises the schema-change reason, so requiring
	// it rejects every other way the move can end (sentinel timeout, cancel).
	require.Error(t, runErr)
	require.NotErrorIs(t, runErr, context.Canceled)
	require.ErrorContains(t, runErr, "fatal change feed condition ("+contract.FatalReasonSchemaChange.String()+")")
}

// TestMoveFailsGracefullyWithMinimalRBR verifies that a move operation fails
// gracefully when it receives minimal RBR events. The move always uses a buffered
// applier which requires full row images. We simulate a rogue session that has
// SET binlog_row_image = 'minimal' at the session level, which causes its DML
// to produce minimal row images in the binlog even though the global setting is FULL.
//
// The minimal-image UPDATE is committed only once the move is parked at the
// sentinel (DeferCutOver), so the change feed is already streaming and the
// move cannot cut over before the event reaches it. The move then ends either
// through the UPDATE or through the sentinel wait limit, and the assertions
// below reject the latter. See https://github.com/block/spirit/issues/1344.
func TestMoveFailsGracefullyWithMinimalRBR(t *testing.T) {
	t.Parallel()

	sourceDSN := testutils.DSNForDatabase("source_minrbr")
	targetDSN := testutils.DSNForDatabase("dest_minrbr")

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS source_minrbr`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS dest_minrbr`)

	testutils.RunSQL(t, `CREATE DATABASE source_minrbr`)
	testutils.RunSQL(t, `CREATE TABLE source_minrbr.t1 (
		id INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
		name VARCHAR(255) NOT NULL,
		val INT NOT NULL DEFAULT 0
	)`)
	testutils.RunSQL(t, `INSERT INTO source_minrbr.t1 (name, val) VALUES ('seed', 1)`)
	for range 5 {
		testutils.RunSQL(t, `INSERT INTO source_minrbr.t1 (name, val) SELECT CONCAT(name, '-', id), val FROM source_minrbr.t1`)
	}

	testutils.RunSQL(t, `CREATE DATABASE dest_minrbr`)

	// Pin one session with session-level minimal RBR. A *sql.Conn guarantees
	// the UPDATE below runs on the session that has the variable set.
	minimalDB, err := sql.Open("block-mysql", sourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(minimalDB)
	minimalConn, err := minimalDB.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(minimalConn)
	_, err = minimalConn.ExecContext(t.Context(), "SET binlog_row_image = 'MINIMAL'")
	require.NoError(t, err)
	var rowImage string
	require.NoError(t, minimalConn.QueryRowContext(t.Context(), "SELECT @@SESSION.binlog_row_image").Scan(&rowImage))
	require.Equal(t, "MINIMAL", rowImage)

	runner, err := NewRunner(&Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
		Cutover:   flags.Cutover{DeferCutOver: true},
	})
	require.NoError(t, err)
	defer utils.CloseAndLog(runner)
	errLog := &errorLogState{}
	runner.SetLogger(slog.New(&errorLogRecorder{Handler: slog.Default().Handler(), state: errLog}))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	waitForMoveStatus(t, runner, status.WaitingOnSentinelTable, done)

	// Commit one minimal-image UPDATE. The change feed is streaming, so it
	// must read this event and abort the move.
	res, err := minimalConn.ExecContext(t.Context(), `UPDATE source_minrbr.t1 SET val = val + 1 WHERE id = 1`)
	require.NoError(t, err)
	affected, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected, "the minimal-image UPDATE must change a row to produce a rows event")

	// The sentinel wait limit bounds Run, so this timeout is only a backstop.
	// When it fires, give Run a bounded time to honour the cancel before
	// failing, so the deferred Close does not race a still-running Run and
	// goleak does not bury this failure under a leak report.
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(2 * time.Minute):
		cancel()
		select {
		case err := <-done:
			t.Fatalf("move did not return after a minimal RBR event was committed; it returned %v only once cancelled", err)
		case <-time.After(30 * time.Second):
			t.Fatal("move did not return after a minimal RBR event was committed, nor within 30s of being cancelled")
		}
	}

	// The runtime check detects the minimal row image while a buffered
	// applier is in use and aborts the move through the change feed's fatal
	// path. Require that specific cause so an unrelated error (for example a
	// sentinel timeout) cannot pass the test.
	require.Error(t, runErr)
	require.NotErrorIs(t, runErr, context.Canceled)
	require.ErrorContains(t, runErr, "fatal change feed condition ("+contract.FatalReasonStreamError.String()+")")
	// The stream-error reason is shared with other rows-event failures: with
	// the minimal-image check removed, the event still aborts the move because
	// its after-image has no primary key. The returned error does not carry
	// the underlying cause, so check the logged one.
	require.True(t, slices.ContainsFunc(errLog.snapshot(), func(e string) bool {
		return strings.Contains(e, "received a minimal RBR event for table source_minrbr.t1")
	}), "the move must be aborted by the minimal RBR check, got errors: %v", errLog.snapshot())
}

// errorLogRecorder records the "error" attribute of every ERROR record and
// passes all records on to the wrapped handler.
type errorLogRecorder struct {
	slog.Handler
	state *errorLogState
}

type errorLogState struct {
	mu     sync.Mutex
	errors []string
}

func (h *errorLogRecorder) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Level >= slog.LevelError {
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == "error" {
				h.state.mu.Lock()
				h.state.errors = append(h.state.errors, a.Value.String())
				h.state.mu.Unlock()
			}
			return true
		})
	}
	return h.Handler.Handle(ctx, rec)
}

func (h *errorLogRecorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &errorLogRecorder{Handler: h.Handler.WithAttrs(attrs), state: h.state}
}

func (h *errorLogRecorder) WithGroup(name string) slog.Handler {
	return &errorLogRecorder{Handler: h.Handler.WithGroup(name), state: h.state}
}

func (s *errorLogState) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.errors...)
}

// TestMoveResumeDeletesRecopyRange verifies that when a move operation
// resumes from a checkpoint, the target tables are pruned of every row at or
// above the watermark chunk's LOWER bound — the copier's resume position —
// not just of rows above the chunk's upper bound. The delete range must
// coincide with the recopy range: a row inside the watermark chunk that was
// copied before the crash but whose source DELETE committed in the unflushed
// window would otherwise survive on the target (the recopy reads the current
// source snapshot, which no longer has it, and the keyAboveWatermark
// optimization can discard its replayed binlog DELETE because the key is
// above the post-crash source max) and be resurrected at cutover.
func TestMoveResumeDeletesRecopyRange(t *testing.T) {
	t.Parallel()
	srcDB := "source_resume_wm"
	dstDB := "dest_resume_wm"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// Enough rows for several chunks so the checkpointed watermark chunk has
	// a lower bound above the table minimum. Same shape/size as
	// TestResumeFromCheckpointTooOld's t1 (~1010 rows).
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64)")
	for range 3 { // 1 -> 2 -> 10 -> 1010 rows
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}

	// Batched INSERT..SELECT can leave auto-increment gaps, so read the
	// actual max id and row count instead of assuming they are equal.
	sourceDB, err := sql.Open("block-mysql", sourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(sourceDB)
	var srcMaxID, srcCount int
	require.NoError(t, sourceDB.QueryRowContext(t.Context(),
		"SELECT MAX(id), COUNT(*) FROM t1").Scan(&srcMaxID, &srcCount))

	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Read back the copier watermark the checkpoint recorded. A single-table
	// auto-inc move uses the optimistic chunker, whose watermark carries the
	// last contiguously-completed bounded chunk beside the settled row count.
	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	var watermark string
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT copier_watermark FROM "+checkpointTableName+" ORDER BY id DESC LIMIT 1").Scan(&watermark))
	var chunk table.JSONChunk
	require.NoError(t, json.Unmarshal([]byte(watermark), &chunk))
	require.Len(t, chunk.LowerBound.Value, 1)
	lower, err := strconv.Atoi(chunk.LowerBound.Value[0])
	require.NoError(t, err)
	upper, err := strconv.Atoi(chunk.UpperBound.Value[0])
	require.NoError(t, err)
	// The resume position must be meaningful for the assertions below: not
	// the whole table, with previously-copied rows at/above it, and with the
	// chunk extending past the source max so the in-chunk marker row cannot
	// exist on the source. All hold for this seed: the first chunk is
	// StartingChunkSize=1000 rows, so the watermark chunk is ~[1001, 2000+).
	require.Greater(t, lower, 1)
	require.LessOrEqual(t, lower, srcMaxID)
	require.Greater(t, upper, srcMaxID+1)
	var belowResumeCount int
	require.NoError(t, sourceDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM t1 WHERE id < ?", lower).Scan(&belowResumeCount))

	// Plant two marker rows on the TARGET only, simulating rows that were
	// copied before the crash and then deleted on the source in the
	// unflushed window: one INSIDE the watermark chunk [lower, upper) — the
	// resurrection candidate that a delete of only `id > upper bound` leaves
	// behind — and one above the chunk (the classic phantom, deleted by both
	// old and new behavior).
	inChunkID := srcMaxID + 1 // > source max, < upper: inside the watermark chunk
	aboveChunkID := upper + 1000
	testutils.RunSQL(t, fmt.Sprintf("INSERT INTO %s.t1 (id, val) VALUES (%d, 'in-chunk'), (%d, 'above-chunk')",
		dstDB, inChunkID, aboveChunkID))

	// Resume. setup() finds the checkpoint and takes the resume path, which
	// runs deleteRecopyRange before opening the chunker at the watermark.
	// Defer the teardown immediately so a failing assertion below cannot
	// leak the runner's repl clients and DB connections into later tests.
	r, ctx := buildTestRunner(t, move)
	defer closeTestRunner(t, r)
	require.NoError(t, r.setupDiscovery(ctx))
	require.NoError(t, r.setupUnderLocks(ctx))
	require.True(t, r.usedResumeFromCheckpoint.Load())

	// The target must hold no rows at/above the copier's resume position:
	// both markers AND the previously-copied rows in [lower, srcMaxID] are
	// gone, because the copier is about to re-copy exactly that range.
	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM t1 WHERE id >= ?", lower).Scan(&count))
	require.Zero(t, count, "no target rows may survive at/above the watermark chunk's lower bound")
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, belowResumeCount, count, "rows below the resume position must be untouched")

	// Let the resumed copier re-copy [lower, ∞) from the current source
	// snapshot: rows that still exist on the source come back; the marker
	// rows do not — they no longer exist on the source, so nothing
	// re-creates them.
	require.NoError(t, r.copier.Run(ctx))
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, srcCount, count, "recopy must restore exactly the source rows")
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM t1 WHERE id IN (?, ?)", inChunkID, aboveChunkID).Scan(&count))
	require.Zero(t, count, "rows deleted on the source must not be resurrected by the resume")
}

// TestMoveForceWipesUnresumableTarget verifies --force recovery: when the target
// is non-empty but cannot be resumed (here a checkpoint table from an
// incompatible spirit version — the old binlog_positions column), a normal run
// fails and points at --force, and --force wipes the target tables + checkpoint
// and copies fresh.
func TestMoveForceWipesUnresumableTarget(t *testing.T) {
	t.Parallel()
	srcDB := "source_force_wipe"
	dstDB := "dest_force_wipe"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (name) VALUES ('a'),('b'),('c'),('d'),('e')")

	// Target already holds the table with stale data (a prior partial run) plus a
	// checkpoint table from an incompatible version (old binlog_positions column,
	// which this version's read can't find).
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	// id 999 is outside the source's 1..5: a mere overlay (upsert) of the source
	// rows would leave this row behind, so its absence after --force proves the
	// table was actually dropped and recreated.
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, name) VALUES (999, 'stale')")
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+"._spirit_move_checkpoint (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, copier_watermark TEXT, checksum_watermark TEXT, binlog_positions TEXT, statement TEXT, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+"._spirit_move_checkpoint (copier_watermark, binlog_positions) VALUES ('stale-wm', '{}')")

	newMove := func(force bool) *Move {
		return &Move{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
			Force:     force,
		}
	}

	// Without --force: an unresumable non-empty target is a hard error that
	// points the operator at --force.
	err := newMove(false).Run()
	require.Error(t, err)
	require.Contains(t, err.Error(), "--force")

	// With --force: wipe the stale target + checkpoint and copy the source fresh.
	require.NoError(t, newMove(true).Run())

	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 5, count, "force must wipe the stale data and re-copy the source")
	// The out-of-range stale row must be gone — proving a drop+recreate, not an
	// overlay of the source onto the existing table.
	var stale int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id = 999 OR name = 'stale'").Scan(&stale))
	require.Zero(t, stale, "force must drop+recreate the target, not overlay the source onto stale rows")
}

// TestMoveRetryBeforeFirstCheckpointStartsFresh verifies automatic recovery
// from the state a move leaves when it is stopped before writing its first
// checkpoint row: the target holds a partial copy and the move's
// _spirit_move_checkpoint table exists but is empty. Because that table name is
// unique to move, an empty one is provably the dead attempt's leavings, so a
// bare re-run — no --force — wipes the partial copy and completes a fresh move.
//
// It also pins the safety boundary: an empty _spirit_checkpoint (the name a
// killed atomic multi-table MIGRATION leaves behind, NOT a move) is not proof
// of a dead move, so a bare run against a non-empty target that carries only
// that table must refuse and demand --force rather than silently wiping
// unrelated data. (This is the case that regressed when move keyed ownership on
// the shared _spirit_checkpoint name.)
func TestMoveRetryBeforeFirstCheckpointStartsFresh(t *testing.T) {
	t.Parallel()
	srcDB := "source_empty_ckpt_retry"
	dstDB := "dest_empty_ckpt_retry"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (name) VALUES ('a'),('b'),('c'),('d'),('e')")

	// A non-empty target, plus a row outside the source's id range: a mere
	// overlay (upsert) of the source rows would leave it behind, so its survival
	// proves the target was left untouched and its absence proves a real wipe.
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, name) VALUES (1, 'a'), (999, 'stale')")

	newMove := func() *Move {
		return &Move{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
		}
	}

	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)

	// Safety boundary: an empty _spirit_checkpoint is what a killed atomic
	// multi-table migration leaves — its current schema makes it a readable,
	// empty table, exactly what would have tricked the old code into wiping.
	// Move must ignore it (different name), refuse without --force, and leave the
	// target untouched.
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+"._spirit_checkpoint (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, copier_watermark TEXT, checksum_watermark TEXT, binlog_position TEXT, statement TEXT, original_table_name VARCHAR(64) NOT NULL DEFAULT '', created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)")
	err = newMove().Run()
	require.Error(t, err)
	require.Contains(t, err.Error(), "--force")
	var survived int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id = 999 AND name = 'stale'").Scan(&survived))
	require.Equal(t, 1, survived, "a foreign migration checkpoint must not cause move to wipe the target")
	testutils.RunSQL(t, "DROP TABLE "+dstDB+"._spirit_checkpoint")

	// The fix: an empty _spirit_move_checkpoint with the current schema is what a
	// move canceled before its first checkpoint dump leaves. Create() (Transient)
	// is the same DROP+CREATE the dead attempt would have executed.
	require.NoError(t, checkpoint.NewTable(targetDB, checkpointTableName, checkpoint.Transient).Create(t.Context()))

	// The bare retry (no --force) must wipe the partial copy and complete.
	require.NoError(t, newMove().Run())

	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 5, count, "retry must wipe the partial copy and re-copy the source")
	var stale int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id = 999 OR name = 'stale'").Scan(&stale))
	require.Zero(t, stale, "the dead attempt's partial rows must not survive the fresh copy")
}

// TestConcurrentMoveDoesNotWipeTarget is a regression test for the ordering of
// Run(): the per-source advisory locks must be acquired before any setup step
// that can modify the target. A second spirit invocation against the same
// source (orchestrator retry, operator error) has to die on the lock while the
// first run's target is still untouched. Before the reorder, the second run
// executed all of setup first — under --force that wiped the first run's
// target tables (and on the resume path deleted rows above the checkpointed
// watermark) — and only then failed on the lock.
func TestConcurrentMoveDoesNotWipeTarget(t *testing.T) {
	t.Parallel()
	srcDB := "source_concurrent_lock"
	dstDB := "dest_concurrent_lock"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (name) VALUES ('a'),('b'),('c')")

	// The target already holds rows — conceptually the data a still-running
	// move (run A) has copied so far. id 999 is outside the source's range so
	// its survival proves the table was neither wiped nor overlaid.
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, name) VALUES (999, 'precious')")

	// Simulate run A holding the source advisory lock: acquire the same lock
	// name Run() derives (schema + table) via dbconn.NewAdvisoryLock directly.
	// This stands in for a real in-flight move without needing to pause one.
	lockTables := []*table.TableInfo{{SchemaName: srcDB, TableName: "t1"}}
	lock, err := dbconn.NewAdvisoryLock(t.Context(), sourceDSN, lockTables, dbconn.NewDBConfig(), slog.Default())
	require.NoError(t, err)
	defer func() {
		require.NoError(t, lock.Close())
	}()

	// Run B: --force against the same source. The non-empty, unresumable
	// target is exactly the state --force wipes — but B must fail on the
	// advisory lock before it gets the chance.
	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
		Force:     true,
	}
	err = move.Run()
	require.Error(t, err)
	require.ErrorContains(t, err, "failed to acquire advisory lock")

	// The target must be untouched: the pre-existing row is intact and run B
	// left no artifacts of a restarted copy (no checkpoint table).
	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	var name string
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT name FROM t1 WHERE id = 999").Scan(&name))
	require.Equal(t, "precious", name, "a concurrent run must not modify the target before acquiring the lock")
	var artifacts int
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		dstDB, checkpointTableName).Scan(&artifacts))
	require.Zero(t, artifacts, "a concurrent run must not create a checkpoint table before acquiring the lock")
}

// TestMoveWithVarcharPK verifies FIFO replay after copying a table with a
// non-memory-comparable VARCHAR primary key (issue #607). Concurrent writes
// run while the sentinel holds cutover, after the switch from LWW map dedup
// to FIFO. This test does not exercise concurrent writes during map-mode copy;
// the move checksum is the correctness gate for divergence in that phase.
// FIFO preserves event order when Go key equality differs from MySQL's CI
// collation ("A" and "a" identify the same row in MySQL).
//
// It is also the end-to-end test that, with --defer-cutover, dropping the
// sentinel releases the cutover rather than cancelling the move: the sentinel
// lives on targets[0], so the drop is a target-side DDL the source feed must
// ignore, and this is a move-all move (no table list), whose source feed
// cancels on any source DDL.
func TestMoveWithVarcharPK(t *testing.T) {
	t.Parallel()
	srcDB := "source_varcharpk"
	dstDB := "dest_varcharpk"

	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// VARCHAR PK with utf8mb4_0900_ai_ci — case-insensitive, accent-insensitive.
	// "A" and "a" hash to different map slots but resolve to the same MySQL
	// row identity, which is exactly the property the FIFO queue exists to
	// handle.
	testutils.RunSQL(t, `CREATE TABLE `+srcDB+`.items (
		id VARCHAR(64) NOT NULL COLLATE utf8mb4_0900_ai_ci PRIMARY KEY,
		val VARCHAR(255) NOT NULL,
		updated_at DATETIME NOT NULL
	) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`)

	// Seed existing rows for the initial copy. The concurrent write workload
	// runs later, once the sentinel holds the move in FIFO replay mode.
	for range 50 {
		testutils.RunSQL(t, `INSERT INTO `+srcDB+`.items (id, val, updated_at)
			VALUES (UUID(), HEX(RANDOM_BYTES(20)), NOW())`)
	}

	sourceDB, err := sql.Open("block-mysql", sourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(sourceDB)

	// Hold cutover at the sentinel so the finite workload definitely runs
	// after copy, when VARCHAR primary keys use FIFO replay. The old writers
	// ran until move.Run returned, so a slow reader could chase them forever.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runner, err := NewRunner(&Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
		Cutover:   flags.Cutover{DeferCutOver: true},
	})
	require.NoError(t, err)
	done := make(chan struct{})
	errCh := make(chan error, 1)
	var runErr error
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		select {
		case <-done:
			if err := runner.Close(); err != nil {
				t.Errorf("closing move runner: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("move runner did not stop during cleanup")
		}
	})
	go func() { runErr = runner.Run(ctx); errCh <- runErr; close(done) }()

	waitForMoveStatus(t, runner, status.WaitingOnSentinelTable, errCh)

	var writeCount, errorCount atomic.Int64
	// Four finite writers keep concurrent FIFO apply coverage while guaranteeing
	// a quiet source for the final drain (#834). Unbounded writers can produce
	// binlog faster than a slow CI reader drains it, preventing catch-up forever.
	// The finite count guarantees convergence; pacing also limits peak pressure.
	writeCtx, cancelWrites := context.WithTimeout(ctx, 3*time.Minute)
	defer cancelWrites()
	const writers, iterations = 4, 25
	for range writers {
		wg.Go(func() {
			pace := time.NewTicker(10 * time.Millisecond)
			defer pace.Stop()
			for range iterations {
				select {
				case <-writeCtx.Done():
					return
				case <-pace.C:
				}
				if err := varcharPKWriteOne(writeCtx, sourceDB, srcDB); err != nil {
					errorCount.Add(1)
				} else {
					writeCount.Add(1)
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, int64(0), errorCount.Load())
	require.Equal(t, int64(writers*iterations), writeCount.Load(), "the test must execute its concurrent write workload")
	drainCtx, cancelDrain := context.WithTimeout(ctx, 3*time.Minute)
	defer cancelDrain()
	testutils.RunSQL(t, "DROP TABLE "+dstDB+"."+sentinel.TableName)
	select {
	case <-done:
		require.NoError(t, runErr, "move on VARCHAR PK table must succeed (issue #607)")
	case <-drainCtx.Done():
		t.Fatalf("move did not finish within the final drain budget (state %s): %v", runner.status.Get(), drainCtx.Err())
	}

	// Source/target row counts must match. The internal checksum step inside
	// runner.Run() already proves content equivalence; this is a belt-and-braces
	// check on top of that.
	var sourceCount, targetCount int
	require.NoError(t, sourceDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+srcDB+".items_old").Scan(&sourceCount))

	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+dstDB+".items").Scan(&targetCount))

	require.Equal(t, sourceCount, targetCount,
		"source/target row counts must match after move with VARCHAR PK")
}

// buildTestRunner constructs a Runner with sources and targets wired the same
// way Runner.Run does (including source ordering), but stops short of calling
// setup(). Tests use it to drive the setup/copy phases individually. Callers
// own the teardown (see closeTestRunner). It supports both single-source
// moves (SourceDSN) and multi-source moves (SourceDSNs).
func buildTestRunner(t *testing.T, move *Move) (*Runner, context.Context) {
	r, err := NewRunner(move)
	require.NoError(t, err)

	ctx, cancel := context.WithCancelCause(t.Context())
	r.lifecycle.SetCancel(cancel)
	r.dbConfig = dbconn.NewDBConfig()
	sourceDSNs := move.SourceDSNs
	if len(sourceDSNs) == 0 {
		sourceDSNs = []string{move.SourceDSN}
	}
	r.sources = make([]sourceInfo, len(sourceDSNs))
	for i, dsn := range sourceDSNs {
		srcDB, err := dbconn.New(dsn, r.dbConfig)
		require.NoError(t, err)
		srcConfig, err := mysql.ParseDSN(dsn)
		require.NoError(t, err)
		r.sources[i] = sourceInfo{db: srcDB, config: srcConfig, dsn: dsn}
	}
	// Sort sources by sourceKey like Runner.Run does, so the checkpoint's
	// per-source binlog positions are keyed consistently with a later resume.
	slices.SortFunc(r.sources, func(a, b sourceInfo) int {
		return strings.Compare(a.sourceKey(), b.sourceKey())
	})
	targetDB, err := dbconn.New(r.move.TargetDSN, r.dbConfig)
	require.NoError(t, err)
	targetConfig, err := mysql.ParseDSN(r.move.TargetDSN)
	require.NoError(t, err)
	r.targets = []applier.Target{{
		KeyRange: "0",
		DB:       targetDB,
		Config:   targetConfig,
	}}
	return r, ctx
}

// closeTestRunner tears down a runner built by buildTestRunner without
// cutover. Callers must `defer` it immediately after buildTestRunner returns,
// so that a failing require mid-test (FailNow -> Goexit) still releases the
// runner's repl clients and DB connections instead of leaking them into later
// tests; the defer is the only close on every path, so it runs exactly once
// per runner. Runner.Close() cancels the context (idempotent), shuts down
// repl clients/chunkers and closes the targets — it is nil-guarded, so it is
// safe even when setup() failed partway. It does not close the sources, so
// close the source DBs afterwards.
func closeTestRunner(t *testing.T, r *Runner) {
	require.NoError(t, r.Close())
	for i := range r.sources {
		require.NoError(t, r.sources[i].db.Close())
	}
}

// checkpointAndStop drives a move through setup, the full row copy and a
// checkpoint dump, then tears everything down without cutover — simulating a
// move that was interrupted after writing a checkpoint. The checkpoint table
// is left behind on the first target (targets[0]) for a subsequent resume.
// This mirrors the first phase of TestResumeFromCheckpointE2E.
func checkpointAndStop(t *testing.T, move *Move) {
	r, ctx := buildTestRunner(t, move)
	defer closeTestRunner(t, r)
	require.NoError(t, r.setupDiscovery(ctx))
	require.NoError(t, r.setupUnderLocks(ctx))

	// Copy all rows, then write a checkpoint.
	require.NoError(t, r.copier.Run(ctx))
	require.NoError(t, r.DumpCheckpoint(ctx))
}

// TestResumeFromCheckpointMultiTableE2E covers resume-from-checkpoint for a
// move with more than one table (the default TestBasicMove shape). With two
// or more (source, table) chunkers, the checkpoint's copier watermark is the
// multi-chunker's JSON map keyed by table.QualifiedName(), not raw chunk
// JSON. Before the fix, the resume delete (now deleteRecopyRange) fed the
// whole map to the watermark clause parser (now WatermarkRecopyClause), which
// decoded it as a zero-value chunk and produced
// "DELETE FROM t WHERE ()" — MySQL syntax error 1064 — so every resume
// attempt failed with "resume validation passed but checkpoint resume
// failed" and the move could never recover from its checkpoint.
func TestResumeFromCheckpointMultiTableE2E(t *testing.T) {
	t.Parallel()
	srcDB := "source_resume_multi"
	dstDB := "dest_resume_multi"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// t1: auto-increment PK with enough rows for several chunks, so its
	// per-table watermark is present in the checkpoint map.
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64)")
	for range 3 { // 1 -> 2 -> 10 -> 1010 rows
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}
	// t2: tiny non-auto-inc PK table (composite chunker) that fits in a
	// single chunk, so its watermark is never ready and it has NO entry in
	// the checkpoint map. On resume it must be wiped from the target and
	// recopied from scratch (multiChunker.OpenAtWatermark calls Open()).
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t2 (id VARCHAR(36) NOT NULL PRIMARY KEY, val VARCHAR(255))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t2 VALUES ('a','1'), ('b','2'), ('c','3'), ('d','4'), ('e','5')")

	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Write to the source after the "crash" so the resumed copy has new
	// work to pick up in both tables.
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 LIMIT 500")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t2 VALUES ('f','6'), ('g','7')")

	// Resume. Before the fix this failed with:
	//   resume validation passed but checkpoint resume failed: ... Error 1064
	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	// The same fact must reach API callers, who cannot infer recovery from
	// CurrentState — a resumed run walks the same states as a fresh one
	// (issue #844).
	require.True(t, r.Progress().Resume)
	require.NoError(t, r.Close())

	// After cutover the source tables are renamed *_old. The target must
	// contain every row.
	db, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var srcCount, dstCount int
	for _, tbl := range []string{"t1", "t2"} {
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM "+srcDB+"."+tbl+"_old").Scan(&srcCount))
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM "+dstDB+"."+tbl).Scan(&dstCount))
		require.Equal(t, srcCount, dstCount, "row count mismatch for table %s", tbl)
		require.Positive(t, dstCount)
	}
}

// TestResumeFromCheckpointCompositePKE2E covers resume-from-checkpoint for a
// single-table move whose PK is not auto-increment (here: VARCHAR), which
// selects the composite chunker. The composite chunker's watermark is an
// envelope {"ChunkJSON": "...", "RowsCopied": N}, not raw chunk JSON. Before
// the fix, the resume delete (now deleteRecopyRange) fed the envelope to the
// watermark clause parser (now WatermarkRecopyClause), which decoded it as a
// zero-value chunk and produced "DELETE FROM t WHERE ()" (MySQL error 1064)
// on every resume attempt.
func TestResumeFromCheckpointCompositePKE2E(t *testing.T) {
	t.Parallel()
	srcDB := "source_resume_comp"
	dstDB := "dest_resume_comp"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// The composite chunker's watermark only becomes ready after the second
	// bounded chunk, so seed comfortably more than two chunks' worth of
	// rows (chunks start at 1000 rows).
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id VARCHAR(36) NOT NULL PRIMARY KEY, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 SELECT UUID(), RANDOM_BYTES(64)")
	for range 4 { // 1 -> 2 -> 10 -> 1010 -> 6010 rows
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 SELECT UUID(), RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}

	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Write to the source after the "crash".
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 SELECT UUID(), RANDOM_BYTES(64) FROM "+srcDB+".t1 LIMIT 100")

	// Resume. Before the fix this failed with error 1064.
	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.NoError(t, r.Close())

	db, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var srcCount, dstCount int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+srcDB+".t1_old").Scan(&srcCount))
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+dstDB+".t1").Scan(&dstCount))
	require.Equal(t, srcCount, dstCount)
	require.Positive(t, dstCount)
}

// seedUsersRange inserts rows with ids start, start+2, ..., up to max into
// dbName.users in a single multi-row INSERT. The stride of 2 lets two sources
// hold interleaved (odd/even) key ranges of the same logical table.
func seedUsersRange(t *testing.T, dbName string, start, maxID int) {
	var sb strings.Builder
	sb.WriteString("INSERT INTO users (id, name) VALUES ")
	for i := start; i <= maxID; i += 2 {
		if i > start {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d,'user_%d')", i, i)
	}
	testutils.RunSQLInDatabase(t, dbName, sb.String())
}

// watermarkChunkJSON returns a raw chunk-JSON watermark for an integer `id`
// PK with the given bounds — the format the optimistic chunker persists and
// accepts in OpenAtWatermark.
func watermarkChunkJSON(lower, upper int) string {
	return fmt.Sprintf(`{"Key":["id"],"ChunkSize":1000,"LowerBound":{"Value":["%d"],"Inclusive":true},"UpperBound":{"Value":["%d"],"Inclusive":false}}`, lower, upper)
}

// TestMultiSourceResumeFromCheckpointE2E covers resume-from-checkpoint for a
// multi-source (N:1) move where both sources share the same table name and
// their primary keys interleave in the target table. On resume,
// deleteRecopyRange runs every (source, table) pair's DELETE against every
// target, so one source's DELETE can remove the other source's already-copied
// rows below its own watermark; the full initial checksum pass must repair
// them before cutover. That pass runs from the beginning because a checkpoint
// with a checksum watermark skips the delete altogether
// (TestMultiSourceResumeAfterCopySkipsRecopyDelete). This test
// asserts the end state: after a stop + resume, every row from both sources
// is present on the target.
func TestMultiSourceResumeFromCheckpointE2E(t *testing.T) {
	t.Parallel()
	srcAName, srcADB := testutils.CreateUniqueTestDatabase(t)
	srcBName, srcBDB := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)

	for _, dbName := range []string{srcAName, srcBName} {
		testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(255) NOT NULL
		)`)
	}
	// Interleaved keys: source A holds odd ids, source B holds even ids.
	// Seed enough rows that both (source, table) chunkers have a ready
	// watermark when the checkpoint is dumped.
	seedUsersRange(t, srcAName, 1, 2399) // 1200 odd rows
	seedUsersRange(t, srcBName, 2, 2400) // 1200 even rows

	move := &Move{
		SourceDSNs:   []string{testutils.DSNForDatabase(srcAName), testutils.DSNForDatabase(srcBName)},
		TargetDSN:    testutils.DSNForDatabase(tgtName),
		Common:       flags.Common{Threads: 1, WriteThreads: 1},
		SourceTables: []string{"users"},
	}
	checkpointAndStop(t, move)

	// Write to both sources after the "crash" so the resumed copy has new
	// work to pick up from each source.
	seedUsersRange(t, srcAName, 2401, 2409)
	seedUsersRange(t, srcBName, 2402, 2410)

	// Resume.
	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.NoError(t, r.Close())

	// After cutover the source tables are renamed users_old on each source.
	// Every row from both sources must be present on the target.
	var srcACount, srcBCount, tgtOdd, tgtEven int
	require.NoError(t, srcADB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users_old").Scan(&srcACount))
	require.NoError(t, srcBDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users_old").Scan(&srcBCount))
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users WHERE id % 2 = 1").Scan(&tgtOdd))
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users WHERE id % 2 = 0").Scan(&tgtEven))
	require.Positive(t, srcACount)
	require.Positive(t, srcBCount)
	require.Equal(t, srcACount, tgtOdd, "all of source A's (odd) rows must be on the target")
	require.Equal(t, srcBCount, tgtEven, "all of source B's (even) rows must be on the target")
}

// TestMultiSourceResumeAfterCopySkipsRecopyDelete: a checkpoint with a
// checksum watermark was written after the copy, so the resume neither
// deletes nor recopies, and the checkpoint keeps the checksum watermark as
// proof that the copy finished. That the initial checksum still runs a full
// pass with several sources is TestMultiSourceResumeAfterCopyRunsFullChecksum.
//
// The checkpoint is crafted into the case that once lost data: skewed copier
// watermarks (source A at id 100, source B at id 31), whose per-source
// DELETEs would remove each other's interleaved rows, and a checksum
// watermark above every row. With the delete skipped the hole never opens:
// the checksum finds no difference.
func TestMultiSourceResumeAfterCopySkipsRecopyDelete(t *testing.T) {
	t.Parallel()
	srcAName, _ := testutils.CreateUniqueTestDatabase(t)
	srcBName, _ := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)

	for _, dbName := range []string{srcAName, srcBName} {
		testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(255) NOT NULL
		)`)
	}
	// Interleaved keys: source A holds odd ids 1..199, source B holds even
	// ids 2..200 (100 rows each — small on purpose; the hole is crafted via
	// the checkpoint watermarks below, not via timing).
	seedUsersRange(t, srcAName, 1, 199)
	seedUsersRange(t, srcBName, 2, 200)

	move := &Move{
		SourceDSNs:   []string{testutils.DSNForDatabase(srcAName), testutils.DSNForDatabase(srcBName)},
		TargetDSN:    testutils.DSNForDatabase(tgtName),
		Common:       flags.Common{Threads: 1, WriteThreads: 1},
		SourceTables: []string{"users"},
	}
	checkpointAndStop(t, move)

	// Craft the checkpoint row (binlog positions are kept from the real
	// dump). The watermark maps are keyed by TableInfo.QualifiedName(),
	// which is host.schema.table in the move path.
	srcACfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcAName))
	require.NoError(t, err)
	srcBCfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcBName))
	require.NoError(t, err)
	qnA := srcACfg.Addr + "." + srcAName + ".users"
	qnB := srcBCfg.Addr + "." + srcBName + ".users"
	copierWM, err := json.Marshal(map[string]string{
		qnA: watermarkChunkJSON(100, 151),
		qnB: watermarkChunkJSON(31, 51),
	})
	require.NoError(t, err)
	// A checksum watermark above every row (max id is 200): a resumed
	// checksum opened at this watermark would verify nothing at all.
	checksumWM, err := json.Marshal(map[string]string{
		qnA: watermarkChunkJSON(290, 300),
		qnB: watermarkChunkJSON(290, 300),
	})
	require.NoError(t, err)
	res, err := tgtDB.ExecContext(t.Context(),
		"UPDATE _spirit_move_checkpoint SET copier_watermark = ?, checksum_watermark = ?",
		string(copierWM), string(checksumWM))
	require.NoError(t, err)
	rowsAffected, err := res.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, rowsAffected, "exactly one checkpoint row should have been crafted")

	// Resume.
	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.True(t, r.copyComplete.Load(), "a checksum watermark must mark the copy complete")
	require.Equal(t, string(checksumWM), r.checksumWatermark,
		"the checkpoint's checksum watermark is kept as proof that the copy finished")
	require.Equal(t, r.copyRowsAtResume, r.copyChunker.RowsCopied(), "the resumed move must not copy any rows")
	require.Zero(t, r.checker.DifferencesFound(),
		"nothing was deleted, so the full pass must find no difference to repair")
	for _, tbl := range r.Progress().Tables {
		require.True(t, tbl.IsComplete, "a resume after the copy reports %s as copied", tbl.TableName)
	}
	require.NoError(t, r.Close())

	// All 200 rows must be present. Had the delete run, source B's DELETE
	// (id >= 31) would have removed source A's odd ids 31..99; the full pass
	// would have repaired them, which the zero-difference check above rules
	// out.
	var tgtOdd, tgtEven int
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users WHERE id % 2 = 1").Scan(&tgtOdd))
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users WHERE id % 2 = 0").Scan(&tgtEven))
	require.Equal(t, 100, tgtOdd, "all of source A's odd rows must be on the target after resume")
	require.Equal(t, 100, tgtEven, "all of source B's even rows must be on the target after resume")
}

// TestSingleSourceResumeKeepsChecksumWatermark pins the other half of the
// multi-source discard fix: a SINGLE-source resume must keep the persisted
// checksum watermark. Resuming the checksum mid-way is safe there because
// deletes are per-table and each table's delete range coincides exactly with
// the range its own chunker recopies (both start at the watermark chunk's
// lower bound) — no other source's DELETE can remove rows below this
// source's watermark.
func TestSingleSourceResumeKeepsChecksumWatermark(t *testing.T) {
	t.Parallel()
	srcName, srcDB := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)

	testutils.RunSQLInDatabase(t, srcName, `CREATE TABLE users (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		name VARCHAR(255) NOT NULL
	)`)
	// Seed enough rows that the copier watermark is ready when the
	// checkpoint is dumped (the optimistic chunker needs a few chunks).
	seedUsersRange(t, srcName, 1, 2399) // 1200 rows

	move := &Move{
		SourceDSN: testutils.DSNForDatabase(srcName),
		TargetDSN: testutils.DSNForDatabase(tgtName),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Craft a non-empty checksum watermark, simulating a crash during the
	// sentinel wait after a clean initial checksum pass. With a single
	// (source, table) pair the checksum chunker is the optimistic chunker
	// itself, so the watermark is raw chunk JSON, not the multi-chunker map.
	craftedChecksumWM := watermarkChunkJSON(1, 51)
	res, err := tgtDB.ExecContext(t.Context(),
		"UPDATE _spirit_move_checkpoint SET checksum_watermark = ?", craftedChecksumWM)
	require.NoError(t, err)
	rowsAffected, err := res.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, rowsAffected, "exactly one checkpoint row should have been crafted")

	// Resume.
	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.Equal(t, craftedChecksumWM, r.checksumWatermark,
		"a single-source resume must preserve the persisted checksum watermark (resume-at-watermark optimization)")
	require.NoError(t, r.Close())

	var srcCount, tgtCount int
	require.NoError(t, srcDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users_old").Scan(&srcCount))
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM users").Scan(&tgtCount))
	require.Positive(t, srcCount)
	require.Equal(t, srcCount, tgtCount)
}

// TestMultiSourceResumeAfterCopyRunsFullChecksum: with several sources, a
// resume after the copy still skips the copy but runs the initial checksum
// from the beginning, ignoring the checkpoint's checksum watermark (see
// checksumResumeWatermark). A target row changed while the move was stopped,
// with no change event to correct it, stands in for a row removed by another
// source's replay; it sits below the checksum watermark, so only a full pass
// repairs it.
func TestMultiSourceResumeAfterCopyRunsFullChecksum(t *testing.T) {
	t.Parallel()
	srcAName, _ := testutils.CreateUniqueTestDatabase(t)
	srcBName, srcBDB := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)
	for _, dbName := range []string{srcAName, srcBName} {
		testutils.RunSQLInDatabase(t, dbName, `CREATE TABLE users (
			id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			name VARCHAR(255) NOT NULL
		)`)
	}
	seedUsersRange(t, srcAName, 1, 199)
	seedUsersRange(t, srcBName, 2, 200)

	move := &Move{
		SourceDSNs:   []string{testutils.DSNForDatabase(srcAName), testutils.DSNForDatabase(srcBName)},
		TargetDSN:    testutils.DSNForDatabase(tgtName),
		Common:       flags.Common{Threads: 1, WriteThreads: 1},
		SourceTables: []string{"users"},
	}
	checkpointAndStop(t, move)

	srcACfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcAName))
	require.NoError(t, err)
	srcBCfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcBName))
	require.NoError(t, err)
	qnA := srcACfg.Addr + "." + srcAName + ".users"
	qnB := srcBCfg.Addr + "." + srcBName + ".users"
	// A checksum watermark above every row (max id is 200).
	checksumWM, err := json.Marshal(map[string]string{
		qnA: watermarkChunkJSON(290, 300),
		qnB: watermarkChunkJSON(290, 300),
	})
	require.NoError(t, err)
	_, err = tgtDB.ExecContext(t.Context(),
		"UPDATE _spirit_move_checkpoint SET checksum_watermark = ?", string(checksumWM))
	require.NoError(t, err)
	// Source B's row 2, removed from the target behind the feed's back.
	_, err = tgtDB.ExecContext(t.Context(), "DELETE FROM users WHERE id = 2")
	require.NoError(t, err)

	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.True(t, r.copyComplete.Load(), "a checksum watermark must mark the copy complete")
	require.Equal(t, r.copyRowsAtResume, r.copyChunker.RowsCopied(), "the resumed move must not copy any rows")
	require.NoError(t, r.Close())

	var name string
	require.NoError(t, tgtDB.QueryRowContext(t.Context(), "SELECT name FROM users WHERE id = 2").Scan(&name),
		"only a full checksum pass restores a row below the checksum watermark")
	var srcName string
	require.NoError(t, srcBDB.QueryRowContext(t.Context(), "SELECT name FROM users_old WHERE id = 2").Scan(&srcName))
	require.Equal(t, srcName, name)
}

// TestResumeAfterCopyAppliesChangesWithoutRecopy: a move stopped after its
// copy, with a checksum watermark in its checkpoint, resumes without
// deleting or recopying, and the change feed alone carries every source
// change made while it was stopped onto the target. The changes include
// deleting rows inside the range a recopy would have covered, which is what
// deleteRecopyRange exists for: with the watermark optimization never turned
// on, those deletes are applied rather than discarded.
//
// The checksum watermark sits above every changed key, so the initial
// checksum verifies none of them and cannot repair a change the feed failed
// to apply: the end state is the feed's work alone.
func TestResumeAfterCopyAppliesChangesWithoutRecopy(t *testing.T) {
	t.Parallel()
	srcName, srcDB := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)

	testutils.RunSQLInDatabase(t, srcName, `CREATE TABLE users (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		name VARCHAR(255) NOT NULL
	)`)
	// Enough rows that the copier watermark is ready when the checkpoint is
	// dumped (the optimistic chunker needs a few chunks).
	seedUsersRange(t, srcName, 1, 2399) // 1200 rows

	move := &Move{
		SourceDSN: testutils.DSNForDatabase(srcName),
		TargetDSN: testutils.DSNForDatabase(tgtName),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// A checksum watermark above every key: a move stopped at the end of its
	// initial checksum. With one (source, table) pair the checksum chunker is
	// the optimistic chunker itself, so the watermark is raw chunk JSON.
	res, err := tgtDB.ExecContext(t.Context(),
		"UPDATE _spirit_move_checkpoint SET checksum_watermark = ?", watermarkChunkJSON(3101, 3151))
	require.NoError(t, err)
	rowsAffected, err := res.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, rowsAffected, "exactly one checkpoint row should have been crafted")
	var copierWM string
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT copier_watermark FROM _spirit_move_checkpoint").Scan(&copierWM))

	// Change the source while the move is stopped: delete rows at the end of
	// the table (inside the recopy range), update and delete rows below it,
	// and insert new rows.
	testutils.RunSQLInDatabase(t, srcName, "DELETE FROM users WHERE id >= 2301")
	testutils.RunSQLInDatabase(t, srcName, "DELETE FROM users WHERE id BETWEEN 101 AND 199")
	testutils.RunSQLInDatabase(t, srcName, "UPDATE users SET name = 'changed' WHERE id <= 99")
	seedUsersRange(t, srcName, 3001, 3099)

	move.Threads = 4
	r, err := NewRunner(move)
	require.NoError(t, err)
	logs := &lockedBuffer{}
	r.SetLogger(slog.New(slog.NewTextHandler(logs, nil)))
	require.NoError(t, r.Run(t.Context()))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint, not start over")
	require.True(t, r.copyComplete.Load(), "a checksum watermark must mark the copy complete")
	require.Equal(t, r.copyRowsAtResume, r.copyChunker.RowsCopied(), "the resumed move must not copy any rows")
	// The copy chunker is marked read before the feed starts, so the
	// replayed inserts above the copier watermark are not reported as keys
	// the copier has not reached.
	require.Contains(t, logs.String(), "resuming after the copy finished")
	require.NotContains(t, logs.String(), "change stream admitted a key the copier has not reached")
	wm, err := r.copyChunker.GetLowWatermark()
	require.NoError(t, err)
	require.Equal(t, copierWM, wm, "the copier watermark must be written back unchanged, so checkpoints keep being written")
	require.NoError(t, r.Close())

	// The move cut over, so the source table is now users_old.
	checksumRows := func(db *sql.DB, tbl string) (int, string) {
		var count int
		var sum string
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT COUNT(*), COALESCE(BIT_XOR(CRC32(CONCAT(id, ':', name))), 0) FROM "+tbl).Scan(&count, &sum))
		return count, sum
	}
	srcCount, srcSum := checksumRows(srcDB, "users_old")
	tgtCount, tgtSum := checksumRows(tgtDB, "users")
	require.Equal(t, 1200-50-50+50, srcCount)
	require.Equal(t, srcCount, tgtCount, "the target must have exactly the source's rows")
	require.Equal(t, srcSum, tgtSum, "the target rows must match the source's")
}

// TestResumeAfterCopyKeepsChecksumWatermark: a move that resumed after its
// copy writes the checksum watermark it resumed from back into every
// checkpoint until its own checksum starts, so being stopped again during
// the index restore or ANALYZE TABLE still skips the delete and recopy.
func TestResumeAfterCopyKeepsChecksumWatermark(t *testing.T) {
	t.Parallel()
	srcName, _ := testutils.CreateUniqueTestDatabase(t)
	tgtName, tgtDB := testutils.CreateUniqueTestDatabase(t)

	testutils.RunSQLInDatabase(t, srcName, `CREATE TABLE users (
		id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		name VARCHAR(255) NOT NULL
	)`)
	seedUsersRange(t, srcName, 1, 2399)

	move := &Move{
		SourceDSN: testutils.DSNForDatabase(srcName),
		TargetDSN: testutils.DSNForDatabase(tgtName),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)
	checksumWM := watermarkChunkJSON(1001, 1051)
	_, err := tgtDB.ExecContext(t.Context(),
		"UPDATE _spirit_move_checkpoint SET checksum_watermark = ?", checksumWM)
	require.NoError(t, err)

	r, ctx := buildTestRunner(t, move)
	defer closeTestRunner(t, r)
	require.NoError(t, r.setupDiscovery(ctx))
	require.NoError(t, r.setupUnderLocks(ctx))
	require.True(t, r.usedResumeFromCheckpoint.Load(), "the move must resume from the checkpoint")
	require.True(t, r.copyComplete.Load(), "a checksum watermark must mark the copy complete")
	require.Less(t, r.status.Get(), status.Checksum, "the checkpoint must be dumped before the checksum phase")
	require.NoError(t, r.DumpCheckpoint(ctx))

	var written string
	require.NoError(t, tgtDB.QueryRowContext(t.Context(),
		"SELECT checksum_watermark FROM _spirit_move_checkpoint").Scan(&written))
	require.Equal(t, checksumWM, written, "the resumed checksum watermark must be written back before the checksum phase")
}

// TestDeleteRecopyRangeFormats exercises deleteRecopyRange directly
// against real target tables, with each watermark format a checkpoint can
// contain: the multi-chunker map (including a table with no entry), the
// composite chunker envelope, and the raw single-chunk JSON written by
// checkpoints from before this change (resume compatibility). In every
// format the delete must start at the watermark chunk's LOWER bound
// (inclusive) — the copier's resume position — so that the deleted range
// coincides with the range the resumed copy re-copies.
func TestDeleteRecopyRangeFormats(t *testing.T) {
	t.Parallel()
	srcDB := "source_delwm"
	dstDB := "dest_delwm"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// Schemas exist on both sides; rows only matter on the target, which is
	// what deleteRecopyRange prunes.
	for _, db := range []string{srcDB, dstDB} {
		testutils.RunSQL(t, "CREATE TABLE "+db+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64))")
		testutils.RunSQL(t, "CREATE TABLE "+db+".t2 (id VARCHAR(36) NOT NULL PRIMARY KEY, val VARCHAR(64))")
	}
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, val) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j')")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t2 (id, val) VALUES ('a','1'),('b','2'),('c','3'),('d','4'),('m','5'),('z','6')")

	ctx := t.Context()
	dbConfig := dbconn.NewDBConfig()
	srcConn, err := dbconn.New(sourceDSN, dbConfig)
	require.NoError(t, err)
	defer utils.CloseAndLog(srcConn)
	srcCfg, err := mysql.ParseDSN(sourceDSN)
	require.NoError(t, err)
	dstConn, err := dbconn.New(targetDSN, dbConfig)
	require.NoError(t, err)
	defer utils.CloseAndLog(dstConn)
	dstCfg, err := mysql.ParseDSN(targetDSN)
	require.NoError(t, err)

	t1 := table.NewTableInfo(srcConn, srcDB, "t1")
	t1.Host = srcCfg.Addr // matches what Runner.getTables sets
	require.NoError(t, t1.SetInfo(ctx))
	t2 := table.NewTableInfo(srcConn, srcDB, "t2")
	t2.Host = srcCfg.Addr
	require.NoError(t, t2.SetInfo(ctx))

	newRunner := func(tables ...*table.TableInfo) *Runner {
		r, err := NewRunner(&Move{})
		require.NoError(t, err)
		r.sources = []sourceInfo{{db: srcConn, config: srcCfg, dsn: sourceDSN, tables: tables}}
		r.sourceTables = tables
		r.targets = []applier.Target{{KeyRange: "0", DB: dstConn, Config: dstCfg}}
		return r
	}

	rawChunkLower3 := `{"Key":["id"],"ChunkSize":1000,"LowerBound":{"Value":["3"],"Inclusive":true},"UpperBound":{"Value":["5"],"Inclusive":false}}`

	// Multi-chunker map format: t1 has a watermark chunk [3, 5); t2 has no
	// entry (its chunker wasn't ready at checkpoint time). Rows at/above the
	// lower bound id=3 must be deleted from t1 — the resumed copy re-copies
	// from id=3, not from above the chunk — and t2 must be emptied entirely
	// because it restarts from scratch on resume.
	multiWatermark, err := json.Marshal(map[string]string{t1.QualifiedName(): rawChunkLower3})
	require.NoError(t, err)
	require.NoError(t, newRunner(t1, t2).deleteRecopyRange(ctx, string(multiWatermark)))

	var count int
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 2, count, "t1 must keep only ids 1..2 (below the watermark lower bound)")
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t2").Scan(&count))
	require.Zero(t, count, "t2 has no watermark and must be emptied")

	// Composite chunker envelope format (single-table move): the ChunkJSON
	// inside the envelope carries the bounds [c, m). Rows at/above id='c'
	// must go.
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t2 (id, val) VALUES ('a','1'),('b','2'),('m','5'),('p','6'),('z','7')")
	envelope := `{"ChunkJSON":"{\"Key\":[\"id\"],\"ChunkSize\":1000,\"LowerBound\":{\"Value\":[\"c\"],\"Inclusive\":true},\"UpperBound\":{\"Value\":[\"m\"],\"Inclusive\":false}}","RowsCopied":3}`
	require.NoError(t, newRunner(t2).deleteRecopyRange(ctx, envelope))
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t2").Scan(&count))
	require.Equal(t, 2, count, "t2 must keep only ids below 'c'")

	// Raw single-chunk format (single-table auto-inc move): compatibility
	// with checkpoints written by the optimistic chunker.
	testutils.RunSQL(t, "DELETE FROM "+dstDB+".t1")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, val) VALUES (1,'a'),(4,'b'),(5,'c'),(6,'d'),(9,'e')")
	require.NoError(t, newRunner(t1).deleteRecopyRange(ctx, rawChunkLower3))
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 1, count, "t1 must keep only id 1")
}

// TestDeleteRecopyRangeRemovesRowsDeletedOnSource is a regression test for
// resume resurrecting rows that were deleted on the source. Scenario: a row k
// inside the watermark chunk [L, U) was copied to the target before the
// crash, and its source DELETE committed in the unflushed window just before
// the crash. On resume, k no longer exists on the source, so the recopy
// (which reads the current source snapshot) never touches it, and the
// keyAboveWatermark optimization can discard its replayed binlog DELETE (k
// can be above the post-crash source max that seeds checkpointHighPtr).
// The only thing that removes k is deleteRecopyRange — which therefore
// must delete from the watermark chunk's LOWER bound, not from above its
// upper bound. Before the fix, k survived the delete and was resurrected.
func TestDeleteRecopyRangeRemovesRowsDeletedOnSource(t *testing.T) {
	t.Parallel()
	srcDB := "source_delwm_rez"
	dstDB := "dest_delwm_rez"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	for _, db := range []string{srcDB, dstDB} {
		testutils.RunSQL(t, "CREATE TABLE "+db+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64))")
	}
	// The target holds everything that was copied before the crash: ids
	// 1..10, including k=4. The source no longer has k=4 — its DELETE
	// committed pre-crash, after the rows were copied.
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, val) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'deleted-on-source'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j')")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (id, val) VALUES (1,'a'),(2,'b'),(3,'c'),(5,'e'),(6,'f'),(7,'g'),(8,'h'),(9,'i'),(10,'j')")

	ctx := t.Context()
	dbConfig := dbconn.NewDBConfig()
	srcConn, err := dbconn.New(sourceDSN, dbConfig)
	require.NoError(t, err)
	defer utils.CloseAndLog(srcConn)
	srcCfg, err := mysql.ParseDSN(sourceDSN)
	require.NoError(t, err)
	dstConn, err := dbconn.New(targetDSN, dbConfig)
	require.NoError(t, err)
	defer utils.CloseAndLog(dstConn)
	dstCfg, err := mysql.ParseDSN(targetDSN)
	require.NoError(t, err)

	t1 := table.NewTableInfo(srcConn, srcDB, "t1")
	t1.Host = srcCfg.Addr // matches what Runner.getTables sets
	require.NoError(t, t1.SetInfo(ctx))

	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	r.sources = []sourceInfo{{db: srcConn, config: srcCfg, dsn: sourceDSN, tables: []*table.TableInfo{t1}}}
	r.sourceTables = []*table.TableInfo{t1}
	r.targets = []applier.Target{{KeyRange: "0", DB: dstConn, Config: dstCfg}}

	// Watermark chunk [3, 7): k=4 is strictly inside it. A delete of only
	// `id > 7` (the old behavior) does not touch k.
	watermark := `{"Key":["id"],"ChunkSize":1000,"LowerBound":{"Value":["3"],"Inclusive":true},"UpperBound":{"Value":["7"],"Inclusive":false}}`
	require.NoError(t, r.deleteRecopyRange(ctx, watermark))

	// k must be gone: it is inside the recopy range, so it must have been
	// deleted along with everything else the copier is about to re-copy.
	var count int
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1 WHERE id = 4").Scan(&count))
	require.Zero(t, count, "a row deleted on the source must not survive the resume delete")
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 2, count, "only rows below the resume position (ids 1..2) may remain")

	// Emulate the recopy the resumed chunker performs: re-copy `id >= 3`
	// from the current source snapshot (in tests source and target live on
	// the same MySQL instance, so a cross-database INSERT..SELECT is
	// equivalent). After delete+recopy the target must equal the source —
	// k stays gone because nothing re-creates it.
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 SELECT * FROM "+srcDB+".t1 WHERE id >= 3")
	var srcRows, dstRows string
	require.NoError(t, srcConn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM t1").Scan(&srcRows))
	require.NoError(t, dstConn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM t1").Scan(&dstRows))
	require.Equal(t, srcRows, dstRows, "target must equal source after delete+recopy")
}

// TestDeleteRecopyRangeDeletesFromServersConcurrently: a resume deletes the
// recopy range from every target server at the same time, so a slow server
// does not hold up the others. Target 0's table is locked, which blocks its
// DELETE; target 1, on another server, must still be pruned while it waits.
// Both targets live on the test MySQL, so their configs name two servers.
func TestDeleteRecopyRangeDeletesFromServersConcurrently(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	srcDB, _ := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, srcDB, "CREATE TABLE t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64))")
	srcConn, err := dbconn.New(testutils.DSNForDatabase(srcDB), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(srcConn)
	srcCfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcDB))
	require.NoError(t, err)
	t1 := table.NewTableInfo(srcConn, srcDB, "t1")
	t1.Host = srcCfg.Addr // matches what Runner.getTables sets
	require.NoError(t, t1.SetInfo(ctx))

	var targets []applier.Target
	for i, server := range []string{"server-a:3306", "server-b:3306"} {
		dbName, _ := testutils.CreateUniqueTestDatabase(t)
		testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64))")
		testutils.RunSQLInDatabase(t, dbName, "INSERT INTO t1 (id, val) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')")
		conn, err := dbconn.New(testutils.DSNForDatabase(dbName), dbconn.NewDBConfig())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		cfg, err := mysql.ParseDSN(testutils.DSNForDatabase(dbName))
		require.NoError(t, err)
		cfg.Addr = server
		targets = append(targets, applier.Target{KeyRange: strconv.Itoa(i), DB: conn, Config: cfg})
	}

	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	r.sources = []sourceInfo{{db: srcConn, config: srcCfg, dsn: testutils.DSNForDatabase(srcDB), tables: []*table.TableInfo{t1}}}
	r.sourceTables = []*table.TableInfo{t1}
	r.targets = targets
	require.Len(t, r.targetHosts(), 2)

	holder, err := targets[0].DB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	_, err = holder.ExecContext(ctx, "LOCK TABLES t1 WRITE")
	require.NoError(t, err)

	watermark := `{"Key":["id"],"ChunkSize":1000,"LowerBound":{"Value":["3"],"Inclusive":true},"UpperBound":{"Value":["5"],"Inclusive":false}}`
	done := make(chan error, 1)
	go func() { done <- r.deleteRecopyRange(ctx, watermark) }()

	countRows := func(db *sql.DB) (int, error) {
		var count int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&count)
		return count, err
	}
	require.Eventually(t, func() bool {
		count, err := countRows(targets[1].DB)
		return err == nil && count == 2
	}, 10*time.Second, 10*time.Millisecond, "target 1 must be pruned while target 0's DELETE waits for its lock")
	select {
	case err := <-done:
		t.Fatalf("deleteRecopyRange returned while target 0 was locked: %v", err)
	default:
	}

	_, err = holder.ExecContext(ctx, "UNLOCK TABLES")
	require.NoError(t, err)
	require.NoError(t, <-done)
	count, err := countRows(targets[0].DB)
	require.NoError(t, err)
	require.Equal(t, 2, count, "only rows below the resume position (ids 1..2) may remain")
}

// TestAnalyzeTargetTablesAnalyzesServersConcurrently: ANALYZE TABLE runs on
// every target server at the same time, so the phase does not scale with the
// shard count. Target 0's table is locked, which blocks its ANALYZE; target 1,
// on another server, must still be analyzed while it waits. Both targets live
// on the test MySQL, so their configs name two servers. STATS_AUTO_RECALC=0
// keeps the index cardinality at its value from CREATE TABLE until ANALYZE
// recomputes it, which is how the test sees that ANALYZE ran.
func TestAnalyzeTargetTablesAnalyzesServersConcurrently(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const createTable = "CREATE TABLE t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64)) STATS_PERSISTENT=1 STATS_AUTO_RECALC=0"
	var targets []applier.Target
	for i, server := range []string{"server-a:3306", "server-b:3306"} {
		dbName, _ := testutils.CreateUniqueTestDatabase(t)
		testutils.RunSQLInDatabase(t, dbName, createTable)
		testutils.RunSQLInDatabase(t, dbName, "INSERT INTO t1 (val) WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 100) SELECT 'a' FROM seq")
		conn, err := dbconn.New(testutils.DSNForDatabase(dbName), dbconn.NewDBConfig())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		cfg, err := mysql.ParseDSN(testutils.DSNForDatabase(dbName))
		require.NoError(t, err)
		cfg.Addr = server
		targets = append(targets, applier.Target{KeyRange: strconv.Itoa(i), DB: conn, Config: cfg})
	}

	r, err := NewRunner(&Move{})
	require.NoError(t, err)
	r.sourceTables = []*table.TableInfo{{TableName: "t1"}}
	r.targets = targets
	require.Len(t, r.targetHosts(), 2)

	// cardinality reads the PRIMARY index's cardinality from the server's
	// statistics, not from the information_schema cache.
	cardinality := func(db *sql.DB) (int64, error) {
		conn, err := db.Conn(ctx)
		if err != nil {
			return 0, err
		}
		defer utils.CloseAndLog(conn)
		if _, err := conn.ExecContext(ctx, "SET SESSION information_schema_stats_expiry = 0"); err != nil {
			return 0, err
		}
		var n sql.NullInt64
		err = conn.QueryRowContext(ctx, "SELECT CARDINALITY FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 't1' AND index_name = 'PRIMARY'").Scan(&n)
		return n.Int64, err
	}
	for i := range targets {
		n, err := cardinality(targets[i].DB)
		require.NoError(t, err)
		require.NotEqual(t, int64(100), n, "target %d must not be analyzed before analyzeTargetTables runs", i)
	}

	holder, err := targets[0].DB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	_, err = holder.ExecContext(ctx, "LOCK TABLES t1 WRITE")
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- r.analyzeTargetTables(ctx) }()

	require.Eventually(t, func() bool {
		n, err := cardinality(targets[1].DB)
		return err == nil && n == 100
	}, 10*time.Second, 10*time.Millisecond, "target 1 must be analyzed while target 0's ANALYZE waits for its lock")
	select {
	case err := <-done:
		t.Fatalf("analyzeTargetTables returned while target 0 was locked: %v", err)
	default:
	}

	_, err = holder.ExecContext(ctx, "UNLOCK TABLES")
	require.NoError(t, err)
	require.NoError(t, <-done)
	n, err := cardinality(targets[0].DB)
	require.NoError(t, err)
	require.Equal(t, int64(100), n, "target 0 must be analyzed once its lock is released")
}

func varcharPKWriteOne(ctx context.Context, db *sql.DB, srcDB string) error {
	id := uuid.New().String()

	if _, err := db.ExecContext(ctx,
		"INSERT INTO "+srcDB+".items (id, val, updated_at) VALUES (?, HEX(RANDOM_BYTES(20)), NOW())",
		id); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx,
		"UPDATE "+srcDB+".items SET val = HEX(RANDOM_BYTES(20)), updated_at = NOW() WHERE id = ?",
		id); err != nil {
		return err
	}
	// Delete ~half the time so we exercise both delete and upsert in the queue.
	if id[0] < '8' {
		if _, err := db.ExecContext(ctx,
			"DELETE FROM "+srcDB+".items WHERE id = ?", id); err != nil {
			return err
		}
	}
	return nil
}

// TestResumeFromCheckpointTooOld verifies that resume refuses a checkpoint
// whose created_at exceeds CheckpointMaxAge. Unlike the migrate equivalent
// (TestResumeFromCheckpointTooOld in pkg/migration), the move cannot fall
// back to a fresh copy — the target tables already contain rows, which is
// the very reason setupUnderLocks() chose the resume path — so the move must fail
// loudly with status.ErrCheckpointTooOld and leave the next step to the
// operator (raise --checkpoint-max-age, or wipe the targets and restart).
func TestResumeFromCheckpointTooOld(t *testing.T) {
	t.Parallel()
	srcDB := "source_chkpt_age"
	dstDB := "dest_chkpt_age"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)

	// Enough rows for several chunks so the copier watermark is ready when
	// checkpointAndStop dumps the checkpoint. Same shape/size as
	// TestResumeFromCheckpointMultiTableE2E's t1 (~1010 rows).
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64)")
	for range 3 { // 1 -> 2 -> 10 -> 1010 rows
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}

	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Backdate the checkpoint's created_at to simulate a checkpoint older
	// than the 7-day default (8 days ago).
	testutils.RunSQL(t, "UPDATE "+dstDB+"."+checkpointTableName+" SET created_at = DATE_SUB(NOW(), INTERVAL 8 DAY)")

	// Resume must refuse with the sentinel error and not touch the targets.
	r, err := NewRunner(move)
	require.NoError(t, err)
	err = r.Run(t.Context())
	require.Error(t, err)
	require.ErrorIs(t, err, status.ErrCheckpointTooOld)
	require.ErrorContains(t, err, "wipe the target tables")
	require.False(t, r.usedResumeFromCheckpoint.Load())
	require.NoError(t, r.Close())
}

// TestResumeFromCheckpointRefusesSourceTrigger checks that a trigger created
// in the source schema after a checkpoint was written blocks the resume
// before any further copy or cutover, without and with --force, and that the
// partial copy and its checkpoint survive.
func TestResumeFromCheckpointRefusesSourceTrigger(t *testing.T) {
	t.Parallel()
	const (
		srcDB = "source_chkpt_trg"
		dstDB = "dest_chkpt_trg"
	)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)
	t.Cleanup(func() {
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	})

	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64)")
	for range 3 { // 1 -> 2 -> 10 -> 1010 rows
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}

	move := &Move{
		SourceDSN: testutils.DSNForDatabase(srcDB),
		TargetDSN: testutils.DSNForDatabase(dstDB),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	ctl, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(ctl)
	// Create the trigger without writing it to the binary log. A logged
	// CREATE TRIGGER would also be caught when the resumed change feed replays
	// past it, after the resume has started; unlogged, only the check can
	// refuse it.
	execUnlogged(t, ctl, "CREATE TRIGGER "+srcDB+".t1_bu BEFORE UPDATE ON "+srcDB+".t1 FOR EACH ROW SET NEW.val = UPPER(NEW.val)")
	const want = "cannot move: move does not copy triggers, views, stored procedures, stored functions or events, and they must be dropped before the move can continue: source 0 (" +
		srcDB + "): trigger 't1_bu' on table 't1'"

	r, err := NewRunner(move)
	require.NoError(t, err)
	err = r.Run(t.Context())
	require.ErrorContains(t, err, want)
	require.NotContains(t, err.Error(), "--force", "wiping the target cannot remove a source trigger")
	require.False(t, r.usedResumeFromCheckpoint.Load())
	require.NoError(t, r.Close())
	require.True(t, tableExists(t, ctl, dstDB, checkpointTableName), "the checkpoint must survive the refusal")

	// --force must not wipe the target over a failure that wiping cannot fix.
	// The preflight registration refuses before the resume decision is made,
	// so --force never gets as far as the wipe. (Without it, the resume
	// registration makes decideResume refuse to wipe the target.)
	forced := *move
	forced.Force = true
	r, err = NewRunner(&forced)
	require.NoError(t, err)
	err = r.Run(t.Context())
	require.ErrorContains(t, err, want)
	require.NotContains(t, err.Error(), "--force")
	require.NoError(t, r.Close())
	require.True(t, tableExists(t, ctl, dstDB, checkpointTableName), "--force must not wipe the target")
	require.True(t, tableExists(t, ctl, dstDB, "t1"), "--force must not wipe the target")
	require.True(t, tableExists(t, ctl, srcDB, "t1"), "the source table must not be retired")
}

// TestCreateSentinelTableIdempotent verifies that sentinel.Create
// adopts an existing sentinel rather than DROP+CREATE-ing it. The sentinel
// name is shared with concurrent spirit processes polling it every
// sentinelCheckInterval, so a DROP+CREATE pair opens a window in which a
// concurrent --defer-cutover migration observes the sentinel as missing and
// cuts over without operator approval. We prove no DROP happens by seeding
// a marker row and asserting it survives both calls.
func TestCreateSentinelTableIdempotent(t *testing.T) {
	t.Parallel()
	srcDB := "source_sentinel_idem"
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)

	db, err := dbconn.New(testutils.DSNForDatabase(srcDB), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	cfg, err := mysql.ParseDSN(testutils.DSNForDatabase(srcDB))
	require.NoError(t, err)

	r := &Runner{
		logger:  slog.Default(),
		sources: []sourceInfo{{db: db, config: cfg}},
	}

	// Pre-create the sentinel with a marker row, as if another spirit
	// process (or an earlier run) had already created it.
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+"."+sentinel.TableName+" (id int NOT NULL PRIMARY KEY)")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+"."+sentinel.TableName+" VALUES (1)")

	// Both calls must succeed and adopt the existing table.
	require.NoError(t, sentinel.Create(t.Context(), r.sources[0].db))
	require.NoError(t, sentinel.Create(t.Context(), r.sources[0].db))

	exists, err := sentinel.Exists(t.Context(), r.sources[0].db)
	require.NoError(t, err)
	require.True(t, exists, "sentinel must exist after sentinel.Create")

	var markerCount int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM "+srcDB+"."+sentinel.TableName).Scan(&markerCount))
	require.Equal(t, 1, markerCount, "the pre-existing sentinel must be adopted, not dropped and recreated")
}

func TestMoveForcePreservesTargetOnSourceSideFailure(t *testing.T) {
	t.Parallel()
	srcDB := "source_force_srcside"
	dstDB := "dest_force_srcside"
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+srcDB)
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dstDB)
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	testutils.RunSQL(t, "CREATE DATABASE "+dstDB)
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (name) VALUES ('a'),('b'),('c'),('d'),('e')")
	// The source-side problem: a leftover t1_old from a previous move. The
	// cutover renames t1 to t1_old, so rename_safety fails while it exists —
	// and no amount of wiping the TARGET can fix it.
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1_old (id INT NOT NULL PRIMARY KEY)")

	// Target: a partial copy from a prior run (the id-999 row marks it) plus a
	// checkpoint from an incompatible spirit version, so resume is impossible —
	// the same unresumable-target shape as TestMoveForceWipesUnresumableTarget.
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, name VARCHAR(50) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+".t1 (id, name) VALUES (999, 'precious')")
	testutils.RunSQL(t, "CREATE TABLE "+dstDB+"."+checkpointTableName+" (id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, copier_watermark TEXT, checksum_watermark TEXT, binlog_positions TEXT, statement TEXT, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)")
	testutils.RunSQL(t, "INSERT INTO "+dstDB+"."+checkpointTableName+" (copier_watermark, binlog_positions) VALUES ('stale-wm', '{}')")

	newMove := func() *Move {
		return &Move{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,

			Common: flags.Common{Threads: 2, WriteThreads: 2},
			Force:  true,
		}
	}

	// --force with the source-side failure: the run must fail on rename_safety
	// and must NOT have wiped the target.
	err := newMove().Run()
	require.Error(t, err)
	require.ErrorContains(t, err, "refusing to wipe")
	require.ErrorContains(t, err, "t1_old")

	targetDB, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id = 999").Scan(&count))
	require.Equal(t, 1, count, "a source-side failure must not wipe the partial copy on the target")
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+checkpointTableName).Scan(&count))
	require.Equal(t, 1, count, "a source-side failure must not drop the checkpoint on the target")

	// The automatic empty-checkpoint recovery must apply the same gate,
	// even without --force: source failures cannot be cured by a target wipe.
	require.NoError(t, checkpoint.NewTable(targetDB, checkpointTableName, checkpoint.Transient).Create(t.Context()))
	autoRetry := newMove()
	autoRetry.Force = false
	require.ErrorContains(t, autoRetry.Run(), "refusing to wipe")
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id=999").Scan(&count))
	require.Equal(t, 1, count)

	// Clear the source-side problem: --force can now cure what is left (the
	// unresumable target) by wiping, and the move completes.
	testutils.RunSQL(t, "DROP TABLE "+srcDB+".t1_old")
	require.NoError(t, newMove().Run())
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, 5, count, "after the source-side failure is fixed, force must wipe and re-copy")
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1 WHERE id = 999").Scan(&count))
	require.Zero(t, count, "the stale partial-copy row must be gone after the wipe")
}

// TestMoveForceRecoversUnresumableCheckpoint: a checkpoint that reads fine
// with move's schema but is definitively unresumable (unparseable or missing
// binlog positions, or older than --checkpoint-max-age) is a hard error
// without --force that leaves the target and the checkpoint alone, and with
// --force falls through to wipe-and-restart. Before the fix the --force run
// hard-failed with "resume validation passed but checkpoint resume failed",
// leaving the operator to DROP the target tables by hand.
//
// All three states reach --force through one predicate
// (isDefinitivelyUnresumable), so they share one checkpoint: each is planted in
// turn and refused without --force, which changes nothing. Each refusal is
// asserted to satisfy the predicate, and one --force run recovers from a
// too-old checkpoint.
func TestMoveForceRecoversUnresumableCheckpoint(t *testing.T) {
	t.Parallel()
	srcDB, sourceDB := testutils.CreateUniqueTestDatabase(t)
	dstDB, targetDB := testutils.CreateUniqueTestDatabase(t)
	sourceDSN := testutils.DSNForDatabase(srcDB)
	targetDSN := testutils.DSNForDatabase(dstDB)

	// Same seeding as TestResumeFromCheckpointTooOld: enough rows for several
	// chunks so the copier watermark is ready when checkpointAndStop dumps the
	// checkpoint (1 -> 2 -> 10 -> 1010 rows).
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, val VARBINARY(64))")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64)")
	for range 3 {
		testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 (val) SELECT RANDOM_BYTES(64) FROM "+srcDB+".t1 a JOIN "+srcDB+".t1 b JOIN "+srcDB+".t1 c LIMIT 5000")
	}

	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	}
	checkpointAndStop(t, move)

	// Capture the expected row count now: the successful --force run below
	// ends with a cutover that renames the source t1 away.
	var srcCount int
	require.NoError(t, sourceDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&srcCount))
	var position string
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT binlog_position FROM "+checkpointTableName).Scan(&position))

	for _, tc := range []struct {
		name            string
		corrupt         string // planted in the checkpoint before the run
		restorePosition bool   // undoes corrupt after the run
		wantSentinel    error
		wantErrContains string
	}{
		{
			name:            "unparseable binlog positions",
			corrupt:         "SET binlog_position = 'mysql-bin.000123:4567'",
			restorePosition: true,
			wantSentinel:    errCheckpointUnresumable,
			wantErrContains: "could not parse binlog positions",
		},
		{
			name:            "missing binlog position for the source",
			corrupt:         "SET binlog_position = '{}'",
			restorePosition: true,
			wantSentinel:    errCheckpointUnresumable,
			wantErrContains: "checkpoint missing binlog position for source",
		},
		{
			// Last: the --force run below recovers from this state.
			name:            "checkpoint older than --checkpoint-max-age",
			corrupt:         "SET created_at = DATE_SUB(NOW(), INTERVAL 8 DAY)",
			wantSentinel:    status.ErrCheckpointTooOld,
			wantErrContains: "re-run with a larger --checkpoint-max-age",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testutils.RunSQL(t, "UPDATE "+dstDB+"."+checkpointTableName+" "+tc.corrupt)
			// The resume probe passes (the checkpoint row reads fine with
			// move's schema) but the deeper validation fails; without --force
			// this must stay a hard error and must not touch the target.
			r, err := NewRunner(move)
			require.NoError(t, err)
			err = r.Run(t.Context())
			require.Error(t, err)
			require.ErrorIs(t, err, tc.wantSentinel)
			require.ErrorContains(t, err, tc.wantErrContains)
			// The --force run below recovers from the last state only, so
			// assert here that --force would recover from each of them.
			require.True(t, isDefinitivelyUnresumable(err), "--force must wipe and restart from this state")
			require.False(t, r.usedResumeFromCheckpoint.Load())
			require.NoError(t, r.Close())

			var count int
			require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&count))
			require.Equal(t, srcCount, count, "without --force the target's copied rows must be left untouched")
			require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+checkpointTableName).Scan(&count))
			require.Equal(t, 1, count, "without --force the checkpoint must be left untouched")
			if tc.restorePosition {
				_, err := targetDB.ExecContext(t.Context(), "UPDATE "+checkpointTableName+" SET binlog_position = ?", position)
				require.NoError(t, err)
			}
		})
	}

	// With --force: the definitive unresumable state falls through to
	// wipe-and-restart. Plant the too-old state again so this does not depend
	// on which subtests -run selected (a valid checkpoint resumes even under
	// --force).
	testutils.RunSQL(t, "UPDATE "+dstDB+"."+checkpointTableName+" SET created_at = DATE_SUB(NOW(), INTERVAL 8 DAY)")
	move.Force = true
	r, err := NewRunner(move)
	require.NoError(t, err)
	require.NoError(t, r.Run(t.Context()))
	require.False(t, r.usedResumeFromCheckpoint.Load(), "--force must wipe and start fresh, not resume")
	require.NoError(t, r.Close())
	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&count))
	require.Equal(t, srcCount, count, "the fresh copy must move all source rows")
}

func TestMoveForceSourceAlias(t *testing.T) {
	t.Parallel()
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE precious (id INT PRIMARY KEY, val INT)")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO precious VALUES (1,42)")
	for _, force := range []bool{false, true} {
		r, err := NewRunner(&Move{SourceDSN: testutils.DSNForDatabase(dbName), TargetDSN: testutils.DSNForDatabase(dbName), Force: force})
		require.NoError(t, err)
		require.ErrorContains(t, r.Run(t.Context()), "same database")
		require.NoError(t, r.Close())
		var val int
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT val FROM precious WHERE id=1").Scan(&val))
		require.Equal(t, 42, val)
	}
}

// applierStatsSink records whether an applier pipeline gauge was sent.
type applierStatsSink struct{ seen atomic.Bool }

func (s *applierStatsSink) Send(_ context.Context, m *metrics.Metrics) error {
	for _, v := range m.Values {
		if v.Name == metrics.ApplierQueueDepthMetricName {
			s.seen.Store(true)
		}
	}
	return nil
}

// TestCreateApplierReportsStatsToMetricsSink checks that the applier a move
// builds reports its pipeline stats to the sink installed with SetMetricsSink.
// Without the sink in its config the applier starts no stats emitter, so a
// move's applier gauges were never reported. The emitter ticks every
// autoscale.Tick, so the first send arrives one tick after Start.
//
// Not parallel: applier.SetStatsEmitTickForTest sets a pkg/applier package
// variable that every running move's applier reads when it starts.
func TestCreateApplierReportsStatsToMetricsSink(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	srcName, _ := testutils.CreateUniqueTestDatabase(t)
	dstName, dstDB := testutils.CreateUniqueTestDatabase(t)
	src := cfg.Clone()
	src.DBName = srcName
	dst := cfg.Clone()
	dst.DBName = dstName

	r, err := NewRunner(&Move{
		SourceDSN: src.FormatDSN(),
		TargetDSN: dst.FormatDSN(),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	})
	require.NoError(t, err)
	sink := &applierStatsSink{}
	r.SetMetricsSink(sink)
	r.dbConfig = dbconn.NewDBConfig()
	r.targets = []applier.Target{{DB: dstDB, Config: dst, KeyRange: "0"}}

	applier.SetStatsEmitTickForTest(t, 10*time.Millisecond)
	appl, err := r.createApplier()
	require.NoError(t, err)
	require.NoError(t, appl.Start(t.Context()))
	defer func() { require.NoError(t, appl.Stop()) }()

	require.Eventually(t, sink.seen.Load, 5*time.Second, 10*time.Millisecond,
		"the move's applier never reported its stats to the metrics sink")
}
