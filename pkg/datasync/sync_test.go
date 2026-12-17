package datasync

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/checksum"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/metrics"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// Tick the status logger fast. Continuous-replication latency is set
	// per-test via Sync.FlushInterval.
	status.StatusInterval = 100 * time.Millisecond
	// Run lockless-checksum passes back-to-back in tests so FirstCleanPass /
	// convergence assertions don't wait on the 1h production pacing.
	checksum.LocklessMinPassInterval = 0
	// A mismatched chunk is re-read after DefaultLocklessRetryDelay (5s in
	// production), so every test that plants a divergence would wait it out
	// at least once. Set once here, as the migration and move packages do,
	// so no parallel test mutates it.
	checksum.DefaultLocklessRetryDelay = 1 * time.Second
	goleak.VerifyTestMain(m)
}

// runUntilCopied drives a continuous sync until the initial copy has completed
// (status advances to ApplyChangeset) and then cancels it, so Run performs its
// final flush + checkpoint and returns. This is the test affordance for
// exercising the copy + checkpoint/resume path without waiting on any streamed
// change. If Run returns before the continuous phase is reached (e.g. a
// setup-time error such as the fresh-target-empty guard), that error is
// returned directly.
func runUntilCopied(t *testing.T, runner *Runner) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			// Run returned before the continuous phase (error or early exit).
			return err
		case <-tick.C:
			if runner.Progress().CurrentState == status.ApplyChangeset {
				cancel()
				return <-done
			}
		}
	}
}

// runHandle drives a Runner from a test that has to wait on one of the
// runner's signal channels (ChecksumReady, FirstCleanPass) rather than on Run
// itself.
//
// Waiting on a signal channel and a timer alone makes every setup-time failure
// look identical: Run returns an error, nothing ever closes the signal, and the
// test reports a bare "did not fire within Ns" with no error text. That is what
// issue #1260 cost us — a CI failure whose actual cause is unrecoverable from
// the logs. Every wait here also selects on the run result, and a failed test
// still tears the runner down instead of leaking its binlog syncer and
// connection pools into the rest of the package.
type runHandle struct {
	t        *testing.T
	runner   *Runner
	cancel   context.CancelFunc
	done     chan error
	returned bool  // Run has returned and its result is in runErr
	reported bool  // a wait already failed the test with runErr
	runErr   error // valid once returned
	stopped  bool
}

// startRunner starts runner.Run on its own goroutine. The run is always
// cancelled and closed by the end of the test; call stop to do it earlier and
// assert that Run returned cleanly.
func startRunner(t *testing.T, runner *Runner) *runHandle {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	h := &runHandle{t: t, runner: runner, cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- runner.Run(ctx) }()
	t.Cleanup(h.close)
	return h
}

// await blocks until signal fires. If Run returns first the test fails with
// that error; if neither happens within timeout it fails with the checksum
// stats. what names the signal, for the failure message.
func (h *runHandle) await(signal <-chan struct{}, timeout time.Duration, what string) {
	h.t.Helper()
	select {
	case <-signal:
	case err := <-h.done:
		h.returned, h.runErr, h.reported = true, err, true
		h.t.Fatalf("Run returned before %s fired: err=%v; checksum stats=%+v", what, err, h.runner.ChecksumStats())
	case <-time.After(timeout):
		h.t.Fatalf("%s did not fire within %s; checksum stats=%+v", what, timeout, h.runner.ChecksumStats())
	}
}

// eventually is require.Eventually under the same guard as await: a Run that
// returns while the condition is still false fails with that error rather than
// spending the whole window polling for something nothing will satisfy. what
// names the expectation, for the failure message.
//
// cond runs on the test goroutine, unlike require.Eventually's, so it may use
// t and require freely — but it owes the deadline a return: a cond that blocks
// blocks this helper, and go test's whole-package timeout is a far worse
// report than the named failure below. Anything it queries therefore needs a
// bounded context, because these conditions read pools the runner holds
// (TestSyncE2E shares a two-connection target pool with the applier) and an
// exhausted pool is one of the failures they exist to catch.
func (h *runHandle) eventually(cond func() bool, timeout time.Duration, what string) {
	h.t.Helper()
	deadline := time.After(timeout)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if cond() {
			return
		}
		select {
		case err := <-h.done:
			h.returned, h.runErr, h.reported = true, err, true
			h.t.Fatalf("Run returned before %s: err=%v", what, err)
		case <-deadline:
			h.t.Fatalf("%s: not true within %s", what, timeout)
		case <-tick.C:
		}
	}
}

// awaitContinuous blocks until Run has entered the continuous phase. The
// periodic flush starts before the initial copy, so target row counts can
// reach their expected values while Run is still copying or restoring
// deferred indexes. Only the continuous phase turns a cancellation into a nil
// return, so a test that calls stop must wait here first (issue #1380).
func (h *runHandle) awaitContinuous(timeout time.Duration) {
	h.t.Helper()
	h.eventually(func() bool { return h.runner.Progress().CurrentState == status.ApplyChangeset },
		timeout, "Run enters the continuous phase")
}

// awaitInitialVerification waits for the initial verification to return clean
// and returns its statistics. Read them here rather than from ChecksumStats
// after FirstCleanPass: continuous verification starts right after and resets
// the counters, so a read there can see zeros.
func (h *runHandle) awaitInitialVerification(timeout time.Duration) checksum.LocklessCheckerStats {
	h.t.Helper()
	h.eventually(func() bool { _, ok := h.runner.InitialChecksumStats(); return ok },
		timeout, "the initial verification completes")
	stats, _ := h.runner.InitialChecksumStats()
	return stats
}

// stop cancels the run, waits for it to drain, closes the runner, and asserts
// Run returned no error. A wait that already failed the test with that error
// does not get to report it a second time: stop runs from a defer in tests
// whose teardown has to land before their own post-run assertions, and
// testify's second report arrives with a runtime panic frame on top of it,
// because the goroutine is unwinding from the first.
func (h *runHandle) stop() {
	h.t.Helper()
	h.close()
	if h.reported {
		return
	}
	require.NoError(h.t, h.runErr)
}

// close is the teardown half of stop, without the assertion on the run result:
// it also runs as a t.Cleanup, where a test that has already failed must not be
// told a second time. Idempotent.
func (h *runHandle) close() {
	if h.stopped {
		return
	}
	h.stopped = true
	h.cancel()
	if !h.returned {
		select {
		case err := <-h.done:
			h.returned, h.runErr = true, err
		case <-time.After(60 * time.Second):
			// Close is documented safe only once Run has returned, so a run
			// that will not stop is left open: closing its pools and change
			// source underneath it would trade this diagnosis for a race or a
			// panic somewhere further out. The t.Error is the whole signal —
			// goleak does not add one here, since VerifyTestMain only looks
			// for leaks when the suite exited zero.
			h.t.Error("sync did not stop within 60s of cancellation; leaving the runner open")
			return
		}
	}
	if err := h.runner.Close(); err != nil {
		h.t.Errorf("runner.Close: %v", err)
	}
}

func TestNewRunnerValidation(t *testing.T) {
	// Defaults are applied for zero-valued knobs.
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	require.Equal(t, 4, r.sync.Threads)
	require.Equal(t, 4, r.sync.WriteThreads)
	require.Equal(t, uint64(table.DefaultTargetChunkBytes), r.sync.TargetChunkSize)
	require.Positive(t, r.sync.FlushInterval)
}

// TestSyncE2E drives the full sync lifecycle against a local MySQL using
// the built-in binlog change source: initial copy, then continuous
// replication of an INSERT, an UPDATE and a DELETE, then a clean
// cancellation.
func TestSyncE2E(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_src"
	dest := cfg.Clone()
	dest.DBName = "sync_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_dest`)
	testutils.RunSQL(t, `CREATE DATABASE sync_dest`)

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)

	// Both read the pool this test hands the runner as its target, capped to
	// MaxConnections below and shared with 16 applier write threads. A bounded
	// context is what keeps an exhausted pool a failed assertion instead of a
	// wait with no end: these run inside h.eventually, on the test goroutine.
	query := func(f func(ctx context.Context) error) error {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return f(ctx)
	}
	countRows := func() int {
		var n int
		if err := query(func(ctx context.Context) error {
			return tgt.QueryRowContext(ctx, `SELECT COUNT(*) FROM t1`).Scan(&n)
		}); err != nil {
			return -1 // table may not exist yet
		}
		return n
	}
	valOf := func(id int) string {
		var v string
		if err := query(func(ctx context.Context) error {
			return tgt.QueryRowContext(ctx, `SELECT val FROM t1 WHERE id = ?`, id).Scan(&v)
		}); err != nil {
			return ""
		}
		return v
	}

	s := &Sync{
		SourceDSN:     sourceDSN,
		TargetDSN:     targetDSN,
		Common:        flags.Common{Threads: 2, WriteThreads: 16, MaxConnections: 2},
		Target:        &applier.Target{DB: tgt, Config: dest},
		FlushInterval: 100 * time.Millisecond,
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)

	h := startRunner(t, runner)

	// Initial copy lands all three rows.
	h.eventually(func() bool { return countRows() == 3 },
		30*time.Second, "initial copy should replicate 3 rows")
	h.awaitContinuous(30 * time.Second)

	// Continuous: an INSERT replicates.
	testutils.RunSQL(t, `INSERT INTO sync_src.t1 VALUES (4,'four')`)
	h.eventually(func() bool { return countRows() == 4 },
		30*time.Second, "continuous sync should replicate the INSERT")

	// Continuous: an UPDATE and a DELETE replicate.
	testutils.RunSQL(t, `UPDATE sync_src.t1 SET val='ONE' WHERE id=1`)
	testutils.RunSQL(t, `DELETE FROM sync_src.t1 WHERE id=2`)
	h.eventually(func() bool { return countRows() == 3 && valOf(1) == "ONE" },
		30*time.Second, "continuous sync should replicate the UPDATE + DELETE")

	// The pool budget is a configured limit, so it reads the same live as it
	// would after the drain.
	require.Equal(t, 2, runner.source.db.Stats().MaxOpenConnections)
	require.Equal(t, 2, runner.target.DB.Stats().MaxOpenConnections)
	require.Equal(t, 2, runner.sourceDBConfig.MaxOpenConnections)
	require.Equal(t, 2, runner.targetDBConfig.MaxOpenConnections)

	// Cancellation drains and returns cleanly. The drain is bounded by the
	// runner's short shutdown budgets, so this wait only needs enough margin to
	// absorb CI scheduling jitter on a busy server.
	h.stop()
}

// TestSyncInitialCopy verifies the initial copy: the snapshot is copied to the
// target (auto-creating the target database) before the continuous phase
// begins.
func TestSyncInitialCopy(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_initialcopy_src"
	dest := cfg.Clone()
	dest.DBName = "sync_initialcopy_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_initialcopy_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_initialcopy_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_initialcopy_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_initialcopy_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	// Leave the target database absent — the sync must auto-create it.
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_initialcopy_dest`)

	s := &Sync{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)
	sink := &copyAggregateSink{}
	runner.SetMetricsSink(sink)

	require.NoError(t, runUntilCopied(t, runner))
	require.NoError(t, runner.Close())

	// The copy aggregate is reported once, when the copy ends, and counts the
	// rows the chunker settled.
	rows, chunks := sink.aggregates()
	require.Equal(t, []uint64{3}, rows)
	require.Len(t, chunks, 1)
	require.Positive(t, chunks[0])

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
	var v string
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT val FROM t1 WHERE id = 2").Scan(&v))
	require.Equal(t, "two", v)
}

// copyAggregateSink records the copy aggregate the runner reports when the copy
// ends.
type copyAggregateSink struct {
	mu     sync.Mutex
	rows   []uint64
	chunks []uint64
}

func (s *copyAggregateSink) Send(context.Context, *metrics.Metrics) error { return nil }
func (s *copyAggregateSink) RecordWorkflowPhaseStarted(status.State)      {}
func (s *copyAggregateSink) RecordWorkflowPhaseFinished(status.State, status.WorkflowPhaseOutcome) {
}

func (s *copyAggregateSink) RecordWorkflowCopyCompleted(rows, chunks uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = append(s.rows, rows)
	s.chunks = append(s.chunks, chunks)
}

func (s *copyAggregateSink) aggregates() (rows, chunks []uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.rows...), append([]uint64(nil), s.chunks...)
}

// TestRunnerStatusTask exercises the status.Task surface (Progress, Status,
// DumpCheckpoint, Cancel) concurrently with Run, validating both the values
// reported and the locking around the progress fields (run with -race).
func TestRunnerStatusTask(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_statustask_src"
	dest := cfg.Clone()
	dest.DBName = "sync_statustask_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_statustask_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_statustask_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_statustask_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_statustask_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_statustask_dest`)

	s := &Sync{
		SourceDSN: src.FormatDSN(),
		TargetDSN: dest.FormatDSN(),
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)

	// Safe to poll before Run starts: reports the Initial state, no panic, and
	// the pre-Run checkpoint is a no-op.
	require.Equal(t, status.Initial, runner.Progress().CurrentState)
	require.NotEmpty(t, runner.Status())
	require.NoError(t, runner.DumpCheckpoint(context.Background()))

	// Hammer the status.Task accessors from another goroutine while Run runs,
	// so the race detector covers the locking around copier/copyChunker/etc.
	done := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			select {
			case <-done:
				return
			default:
				_ = runner.Progress()
				_ = runner.Status()
				_ = runner.DumpCheckpoint(context.Background())
			}
		}
	}()

	runErr := runUntilCopied(t, runner)
	close(done)
	<-pollDone
	require.NoError(t, runErr)
	runner.Cancel() // post-run cancel must be harmless
	require.NoError(t, runner.Close())

	// After a completed copy, Progress reports the table as fully copied.
	p := runner.Progress()
	require.Len(t, p.Tables, 1)
	require.Equal(t, "t1", p.Tables[0].TableName)
	require.True(t, p.Tables[0].IsComplete)
	require.Equal(t, uint64(3), p.Tables[0].RowsCopied)
}

// TestFatalErrorConcurrentWithRunSetup exercises the seam between Run (which
// publishes its cancel function during setup) and the change client's
// stream goroutine invoking fatalError. Under -race this fails if fatalError
// reads the cancel function unsynchronized. It also gates
// the sync.Once semantics: the record-and-cancel side effects happen at most
// once across repeated invocations.
func TestFatalErrorConcurrentWithRunSetup(t *testing.T) {
	runner, err := NewRunner(&Sync{})
	require.NoError(t, err)

	var cancelCalls atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		// Simulate Run's setup assignment (see Runner.Run).
		runner.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })
	})
	wg.Go(func() {
		require.True(t, runner.fatalError(contract.FatalReasonStreamError))
	})
	wg.Wait()

	// The fatal condition is recorded regardless of which goroutine won,
	// and the recorded error names the reason class.
	require.Error(t, runner.fatal())
	require.ErrorContains(t, runner.fatal(), contract.FatalReasonStreamError.String())

	// Repeated invocations still report "acted upon" but never
	// double-cancel or re-record (fatalOnce).
	require.True(t, runner.fatalError(contract.FatalReasonSchemaChange))
	require.LessOrEqual(t, cancelCalls.Load(), int64(1))
}

func TestFatalErrorUnsupportedXAReason(t *testing.T) {
	runner, err := NewRunner(&Sync{})
	require.NoError(t, err)
	require.True(t, runner.fatalError(contract.FatalReasonUnsupportedXA))
	require.ErrorContains(t, runner.fatal(), "unsupported-xa")
}

// TestSyncResume verifies that the initial copy writes a copier-watermark
// checkpoint and that a second run against the same (non-empty) target detects
// it and resumes — opening the chunker at the saved watermark instead of
// tripping the fresh-sync target-empty check — leaving the data intact. Uses
// two tables so the copier is a multi-chunker (as a real per-shard keyspace
// import is), which always records a checkpoint.
func TestSyncResume(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_resume_src"
	dest := cfg.Clone()
	dest.DBName = "sync_resume_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_resume_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_resume_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_resume_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_resume_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_resume_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_resume_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_resume_dest`)

	newSync := func() *Sync {
		return &Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
		}
	}

	// First run: copies both tables and records a checkpoint.
	r1, err := NewRunner(newSync())
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r1))
	require.NoError(t, r1.Close())

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)

	countRows := func(tbl string) int {
		var n int
		require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+tbl).Scan(&n))
		return n
	}
	require.Equal(t, 3, countRows("t1"))
	require.Equal(t, 2, countRows("t2"))

	// A copy must persist a checkpoint with a copier watermark. The checkpoint
	// is a single row (REPLACE on id=1).
	var wm string
	require.NoError(t, tgt.QueryRowContext(context.Background(),
		"SELECT IFNULL(copier_watermark, '') FROM _spirit_sync_checkpoint").Scan(&wm))
	require.NotEmpty(t, wm, "a copy should record a copier watermark")

	// Second run with the target left intact: it must detect the checkpoint and
	// resume (open the chunker at the watermark) rather than fail the fresh
	// target-empty check, and the data must be unchanged.
	r2, err := NewRunner(newSync())
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r2))
	// The resume must also be visible to API callers, who cannot infer it from
	// CurrentState — a resumed run walks the same states as a fresh one
	// (issue #844).
	require.True(t, r2.Progress().Resume)
	require.NoError(t, r2.Close())

	require.Equal(t, 3, countRows("t1"), "resume must not duplicate or drop rows")
	require.Equal(t, 2, countRows("t2"), "resume must not duplicate or drop rows")
}

// TestSyncResumeNoWatermarkRow simulates a prior attempt that created the
// checkpoint table and copied data but died before writing its first watermark
// row. The re-run must treat the checkpoint table's existence as "this import
// owns the target" and resume (re-copy) rather than tripping the fresh-sync
// target-empty check on the partial data.
func TestSyncResumeNoWatermarkRow(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_norow_src"
	dest := cfg.Clone()
	dest.DBName = "sync_norow_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_norow_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_norow_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_norow_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_norow_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_norow_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_norow_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_norow_dest`)

	newSync := func() *Sync {
		return &Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
		}
	}

	// First run completes: target has data + a checkpoint table with a row.
	r1, err := NewRunner(newSync())
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r1))
	require.NoError(t, r1.Close())

	// Simulate "died before first checkpoint row": keep the data + the
	// checkpoint table, but remove its row.
	testutils.RunSQL(t, "DELETE FROM sync_norow_dest._spirit_sync_checkpoint")

	// Re-run: must resume (checkpoint table exists) and re-copy, not fail the
	// target-empty check on the leftover data.
	r2, err := NewRunner(newSync())
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r2))
	require.NoError(t, r2.Close())

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t2").Scan(&n))
	require.Equal(t, 2, n)
}

// TestSyncForce verifies the Force flag: when a resumable checkpoint exists the
// target is kept and resumed (no drop); when it can't resume (no checkpoint but
// a non-empty target) the sync-owned target tables are dropped and recreated so
// the copy can proceed instead of tripping the fresh-sync target-empty guard —
// while tables that don't belong to the sync survive.
func TestSyncForce(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_force_src"
	dest := cfg.Clone()
	dest.DBName = "sync_force_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_force_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_force_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_force_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_force_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_force_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_force_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_force_dest`)

	newSync := func(force bool) *Sync {
		return &Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
			Force:     force,
		}
	}
	run := func(force bool) error {
		r, nerr := NewRunner(newSync(force))
		require.NoError(t, nerr)
		rerr := runUntilCopied(t, r)
		require.NoError(t, r.Close())
		return rerr
	}

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	tableExists := func(name string) bool {
		var n int
		require.NoError(t, tgt.QueryRowContext(context.Background(),
			"SELECT COUNT(*) FROM information_schema.TABLES WHERE table_schema='sync_force_dest' AND table_name=?", name).Scan(&n))
		return n == 1
	}

	// First copy completes and writes a checkpoint.
	require.NoError(t, run(false))

	// Sentinel table not present in the source: not owned by the sync, so it
	// survives both a resume and a per-table force wipe.
	testutils.RunSQL(t, `CREATE TABLE sync_force_dest._keep_me (id INT PRIMARY KEY)`)

	// Force with a resumable checkpoint present: must NOT drop — the sentinel
	// (and the checkpoint) survive.
	require.NoError(t, run(true))
	require.True(t, tableExists("_keep_me"), "force must not drop when a resumable checkpoint exists")
	require.True(t, tableExists("t1"))

	// Simulate "can't resume": remove the checkpoint table but leave the data,
	// so the target is non-empty with no resumable checkpoint.
	testutils.RunSQL(t, "DROP TABLE sync_force_dest._spirit_sync_checkpoint")

	// Without force this would fail the target-empty guard.
	require.Error(t, run(false), "a non-empty target with no checkpoint must fail without force")

	// With force the sync-owned tables are dropped + recreated and the data is
	// freshly re-copied; the foreign table is untouched (the wipe is per-table,
	// never DROP DATABASE).
	require.NoError(t, run(true))
	require.True(t, tableExists("_keep_me"), "force must not touch tables the sync does not own")
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM sync_force_dest.t1").Scan(&n))
	require.Equal(t, 3, n)
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM sync_force_dest.t2").Scan(&n))
	require.Equal(t, 2, n)
}

// TestSyncForcePreservesForeignTables is the safety regression test for the
// --force wipe scope: a target database shared with a table the sync never
// owned (a "foreign" table), holding a stale non-resumable checkpoint (present
// but without a copier watermark) plus leftover junk in a source-named table.
// --force must recover by wiping only the sync-owned objects: the foreign
// table and its rows survive, the source-named tables are recreated with
// exactly the source's data, and the checkpoint is recreated. Before the
// per-table wipe, --force executed DROP DATABASE and destroyed the foreign
// table.
func TestSyncForcePreservesForeignTables(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_forcewipe_src"
	dest := cfg.Clone()
	dest.DBName = "sync_forcewipe_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_forcewipe_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_forcewipe_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_forcewipe_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_forcewipe_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_forcewipe_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_forcewipe_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_forcewipe_dest`)

	newSync := func(force bool) *Sync {
		return &Sync{
			SourceDSN: src.FormatDSN(),
			TargetDSN: dest.FormatDSN(),

			Common: flags.Common{Threads: 2, WriteThreads: 2},
			Force:  force,
		}
	}
	run := func(force bool) error {
		r, nerr := NewRunner(newSync(force))
		require.NoError(t, nerr)
		rerr := runUntilCopied(t, r)
		require.NoError(t, r.Close())
		return rerr
	}

	// First run copies everything and writes a current-schema checkpoint.
	require.NoError(t, run(false))

	// An unrelated reporting table shares the target database. It must survive
	// any --force recovery.
	testutils.RunSQL(t, `CREATE TABLE sync_forcewipe_dest.reporting (id INT PRIMARY KEY, note VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_forcewipe_dest.reporting VALUES (1,'keep'),(2,'me')`)

	// Make the checkpoint stale/non-resumable (present, but no copier
	// watermark) and plant junk in a source-named table, simulating a prior
	// run that died before its first watermark write.
	testutils.RunSQL(t, `UPDATE sync_forcewipe_dest._spirit_sync_checkpoint SET copier_watermark = ''`)
	testutils.RunSQL(t, `INSERT INTO sync_forcewipe_dest.t1 VALUES (999,'junk')`)

	// --force recovers by wiping only the sync-owned tables.
	require.NoError(t, run(true))

	tgt, err := sql.Open("block-mysql", dest.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)

	// The foreign table and its rows survive.
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM reporting").Scan(&n))
	require.Equal(t, 2, n, "a table the sync never owned must survive --force")

	// The source-named tables were recreated with exactly the source's data.
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n, "t1 must be recreated with the source's rows")
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1 WHERE id = 999").Scan(&n))
	require.Zero(t, n, "junk from the prior partial run must be gone")
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t2").Scan(&n))
	require.Equal(t, 2, n)

	// The checkpoint table was recreated by the fresh run.
	require.NoError(t, tgt.QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE table_schema='sync_forcewipe_dest' AND table_name='_spirit_sync_checkpoint'").Scan(&n))
	require.Equal(t, 1, n)
}

// TestSyncResumeIncompatibleCheckpoint covers recovery when the target carries a
// checkpoint table from an incompatible spirit version (e.g. across the format
// change): the read can't resume, so a normal run fails with an actionable
// message rather than a raw "Unknown column", and --force treats it as
// not-resumable and re-copies cleanly instead of being wedged.
func TestSyncResumeIncompatibleCheckpoint(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_incompat_src"
	dest := cfg.Clone()
	dest.DBName = "sync_incompat_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_incompat_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_incompat_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_incompat_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_incompat_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_incompat_dest`)

	newSync := func(force bool) *Sync {
		return &Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
			Force:     force,
		}
	}

	// First run completes: target has data + a current-schema checkpoint.
	r1, err := NewRunner(newSync(false))
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r1))
	require.NoError(t, r1.Close())

	// Simulate an upgrade across the checkpoint-format change: replace the
	// checkpoint table with an old-version layout (source_position, no
	// binlog_position) carrying a watermark, leaving the copied data in place.
	testutils.RunSQL(t, "DROP TABLE sync_incompat_dest._spirit_sync_checkpoint")
	testutils.RunSQL(t, `CREATE TABLE sync_incompat_dest._spirit_sync_checkpoint (
		id INT NOT NULL PRIMARY KEY,
		copier_watermark TEXT,
		source_position TEXT,
		updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
	)`)
	testutils.RunSQL(t, `INSERT INTO sync_incompat_dest._spirit_sync_checkpoint (id, copier_watermark, source_position) VALUES (1, 'stale-wm', 'stale-pos')`)

	// Without --force: can't read the checkpoint and can't safely re-copy onto a
	// non-empty target → fail with a message that points at the remedy.
	r2, err := NewRunner(newSync(false))
	require.NoError(t, err)
	runErr := runUntilCopied(t, r2)
	require.NoError(t, r2.Close())
	require.Error(t, runErr, "an incompatible checkpoint must not silently resume or re-copy")
	require.Contains(t, runErr.Error(), "--force", "the error should point the operator at --force")

	// With --force: the incompatible checkpoint is treated as not-resumable, so
	// the target is dropped and re-copied cleanly.
	r3, err := NewRunner(newSync(true))
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r3))
	require.NoError(t, r3.Close())

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n, "force must re-copy the source data")
	// The fresh copy recreated the checkpoint table with the current schema, so
	// it is readable again (the binlog_position column the old layout lacked).
	var n2 int
	require.NoError(t, tgt.QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE table_schema='sync_incompat_dest' AND table_name='_spirit_sync_checkpoint' AND column_name='binlog_position'").Scan(&n2))
	require.Equal(t, 1, n2, "force must recreate the checkpoint table with the current schema")
}

// TestSyncResumeCheckpointTooOld verifies --checkpoint-max-age on sync: a
// checkpoint last written longer ago than the limit is refused with
// status.ErrCheckpointTooOld (the target is not empty, so like move there is
// no silent fresh copy), a larger limit resumes from it, and --force treats it
// as unresumable and re-copies.
func TestSyncResumeCheckpointTooOld(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_chkpt_age_src"
	dest := cfg.Clone()
	dest.DBName = "sync_chkpt_age_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_chkpt_age_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_chkpt_age_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_chkpt_age_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_chkpt_age_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_chkpt_age_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_chkpt_age_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_chkpt_age_dest`)

	run := func(force bool, maxAge time.Duration) error {
		r, nerr := NewRunner(&Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2, CheckpointMaxAge: maxAge},
			Force:     force,
		})
		require.NoError(t, nerr)
		rerr := runUntilCopied(t, r)
		require.NoError(t, r.Close())
		return rerr
	}
	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	// Simulate a sync that has been stopped for 8 days (the default limit is
	// 7). The row must carry a watermark, or there is nothing to resume from.
	backdate := func() {
		var wm string
		require.NoError(t, tgt.QueryRowContext(t.Context(),
			"SELECT IFNULL(copier_watermark, '') FROM _spirit_sync_checkpoint").Scan(&wm))
		require.NotEmpty(t, wm, "the previous run must have recorded a copier watermark")
		_, err := tgt.ExecContext(t.Context(), "UPDATE _spirit_sync_checkpoint SET created_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 8 DAY)")
		require.NoError(t, err)
	}

	require.NoError(t, run(false, 0))
	backdate()

	err = run(false, 0)
	require.ErrorIs(t, err, status.ErrCheckpointTooOld)
	require.ErrorContains(t, err, "re-run with a larger --checkpoint-max-age")

	require.NoError(t, run(false, 9*24*time.Hour), "a checkpoint within a larger limit must resume")

	backdate()
	require.NoError(t, run(true, 0), "--force must treat a too-old checkpoint as unresumable and re-copy")
	var n int
	require.NoError(t, tgt.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
}

// TestSyncPositionEncodeDecode covers the checkpoint-position payload codec:
// round-tripping preserves position + identity, and anything that is not our
// structured payload (legacy bare positions, empty strings, foreign JSON,
// wrong versions) decodes as a legacy position with no identity attached.
func TestSyncPositionEncodeDecode(t *testing.T) {
	// Round trip.
	raw, err := encodeSyncPosition("binlog.000123:456", "6d1f6f10-0000-1111-2222-333344445555", "db1:3306")
	require.NoError(t, err)
	p, ok := decodeSyncPosition(raw)
	require.True(t, ok, "an encoded payload must decode as structured")
	require.Equal(t, "binlog.000123:456", p.Position)
	require.Equal(t, "6d1f6f10-0000-1111-2222-333344445555", p.ServerUUID)
	require.Equal(t, "db1:3306", p.SourceAddr)

	// Empty identity still round-trips (injected sources record no identity).
	raw, err = encodeSyncPosition("vgtid-opaque", "", "")
	require.NoError(t, err)
	p, ok = decodeSyncPosition(raw)
	require.True(t, ok)
	require.Equal(t, "vgtid-opaque", p.Position)
	require.Empty(t, p.ServerUUID)

	// Legacy / foreign inputs: returned verbatim as the position, not ours.
	for _, legacy := range []string{
		"",                        // no saved position
		"binlog.000042:4",         // pre-identity file:pos checkpoint
		"uuid:1-100",              // pre-identity GTID checkpoint
		`{"foo":"bar"}`,           // JSON, but not our payload (unknown fields)
		`{"v":99,"position":"x"}`, // future/unknown version
		`{not json`,               // malformed
	} {
		p, ok = decodeSyncPosition(legacy)
		require.False(t, ok, "input %q must not decode as a structured payload", legacy)
		require.Equal(t, legacy, p.Position)
		require.Empty(t, p.ServerUUID)
	}
}

// TestSyncResumeSourceIdentity verifies that a file:pos resume is gated on the
// recorded source identity. Binlog file names are sequential on every server,
// so after a failover/replica promotion/source rebuild behind the same
// endpoint, a checkpointed position usually "exists" on the new server and
// would silently skip or replay the wrong events. The checkpoint therefore
// records @@server_uuid, and resume must hard-error when it doesn't match —
// while a matching identity resumes normally, and --force recovers by
// starting fresh.
func TestSyncResumeSourceIdentity(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_identity_src"
	dest := cfg.Clone()
	dest.DBName = "sync_identity_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_identity_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_identity_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_identity_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_identity_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_identity_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_identity_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_identity_dest`)

	newSync := func(force bool) *Sync {
		return &Sync{
			SourceDSN: src.FormatDSN(),
			TargetDSN: dest.FormatDSN(),

			Common: flags.Common{Threads: 2, WriteThreads: 2},
			Force:  force,
		}
	}
	run := func(force bool) error {
		r, nerr := NewRunner(newSync(force))
		require.NoError(t, nerr)
		rerr := runUntilCopied(t, r)
		require.NoError(t, r.Close())
		return rerr
	}

	// First run: copies and records a checkpoint carrying the source identity.
	require.NoError(t, run(false))

	tgt, err := sql.Open("block-mysql", dest.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)

	// The stored position is the structured payload with the real
	// @@server_uuid of the source and a non-empty inner position.
	var realUUID string
	srcDB, err := sql.Open("block-mysql", src.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(srcDB)
	require.NoError(t, srcDB.QueryRowContext(context.Background(), "SELECT @@server_uuid").Scan(&realUUID))
	var storedUUID, storedPos string
	require.NoError(t, tgt.QueryRowContext(context.Background(),
		`SELECT JSON_UNQUOTE(JSON_EXTRACT(binlog_position, '$.server_uuid')),
		        JSON_UNQUOTE(JSON_EXTRACT(binlog_position, '$.position'))
		 FROM _spirit_sync_checkpoint`).Scan(&storedUUID, &storedPos))
	require.Equal(t, realUUID, storedUUID, "the checkpoint must record the source's @@server_uuid")
	require.NotEmpty(t, storedPos, "the checkpoint must record a change-feed position")

	// Pin this checkpoint to file:position even on GTID-enabled test servers.
	// GTIDs deliberately remain portable; file coordinates require identity.
	binlog := change.NewBinlogClient(srcDB, src.Addr, src.User, src.Passwd, nil, change.NewClientDefaultConfig())
	defer binlog.Close()
	filePosition, err := binlog.CurrentPosition(t.Context())
	require.NoError(t, err)
	_, err = tgt.ExecContext(t.Context(), "UPDATE _spirit_sync_checkpoint SET binlog_position = JSON_SET(binlog_position, '$.position', ?)", filePosition)
	require.NoError(t, err)

	// Simulate a replaced source behind the same endpoint: same position, a
	// different server_uuid. The inner position still names a binlog file
	// that exists on this server, so before the identity check this resume
	// would have succeeded silently.
	testutils.RunSQL(t, `UPDATE sync_identity_dest._spirit_sync_checkpoint
		SET binlog_position = JSON_SET(binlog_position, '$.server_uuid', '00000000-dead-beef-0000-000000000000')`)
	err = run(false)
	require.Error(t, err, "a checkpoint recorded on a different source server must not resume")
	require.ErrorContains(t, err, "different source server")
	require.ErrorContains(t, err, "--force")

	// Restore the real identity: the resume proceeds normally, data intact.
	testutils.RunSQL(t, `UPDATE sync_identity_dest._spirit_sync_checkpoint
		SET binlog_position = JSON_SET(binlog_position, '$.server_uuid', '`+realUUID+`')`)
	require.NoError(t, run(false), "a matching source identity must resume normally")
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t2").Scan(&n))
	require.Equal(t, 2, n)

	// A legacy checkpoint (bare position, no identity — written by an older
	// spirit) is unverifiable and must refuse to resume, pointing at --force.
	testutils.RunSQL(t, `UPDATE sync_identity_dest._spirit_sync_checkpoint
		SET binlog_position = JSON_UNQUOTE(JSON_EXTRACT(binlog_position, '$.position'))`)
	err = run(false)
	require.Error(t, err, "an identity-less legacy checkpoint must not silently resume")
	require.ErrorContains(t, err, "no source identity")
	require.ErrorContains(t, err, "--force")

	// A checkpoint with copy progress but no stream position cannot resume a
	// continuous sync: starting the feed at "now" would miss writes committed
	// since the checkpoint. It is eligible for explicit --force recovery.
	testutils.RunSQL(t, `UPDATE sync_identity_dest._spirit_sync_checkpoint
		SET binlog_position = ''`)
	err = run(false)
	require.ErrorContains(t, err, "no saved change-feed position")
	require.ErrorContains(t, err, "--force")

	// --force recovers: the position-less checkpoint is treated as
	// non-resumable, the sync-owned tables are wiped, and a fresh copy runs.
	require.NoError(t, run(true))
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
}

// TestSyncFreshTargetSchemaMismatch verifies that a fresh sync refuses a
// pre-existing (empty) target table whose schema differs from the source,
// before any row is copied. The copy and continuous replication write with
// REPLACE/INSERT IGNORE, so a collation difference — the dangerous case being
// on a primary-key column — would silently collapse case-distinct rows and
// the lockless checksum would never converge. An identical pre-created
// table must still be accepted (the declarative pre-created-schema workflow).
func TestSyncFreshTargetSchemaMismatch(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_schemachk_src"
	dest := cfg.Clone()
	dest.DBName = "sync_schemachk_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_schemachk_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_schemachk_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_schemachk_src.t1 (
		id INT PRIMARY KEY,
		val VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
	)`)
	testutils.RunSQL(t, `INSERT INTO sync_schemachk_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_schemachk_dest`)
	testutils.RunSQL(t, `CREATE DATABASE sync_schemachk_dest`)

	newRunner := func() *Runner {
		r, nerr := NewRunner(&Sync{
			SourceDSN: src.FormatDSN(),
			TargetDSN: dest.FormatDSN(),

			Common: flags.Common{Threads: 2, WriteThreads: 2},
		})
		require.NoError(t, nerr)
		return r
	}

	tgt, err := sql.Open("block-mysql", dest.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)

	// Pre-create the target table EMPTY but with a different collation on the
	// val column. Before the schema check, this passed the fresh-sync
	// target-empty guard with zero schema comparison.
	testutils.RunSQL(t, `CREATE TABLE sync_schemachk_dest.t1 (
		id INT PRIMARY KEY,
		val VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci
	)`)

	r1 := newRunner()
	err = runUntilCopied(t, r1)
	require.NoError(t, r1.Close())
	require.Error(t, err, "a pre-existing target table with a mismatched schema must be rejected")
	require.ErrorContains(t, err, "schema has diverged from the source")
	require.ErrorContains(t, err, "t1")

	// The sync failed during setup: nothing was copied and no checkpoint was
	// created that would claim ownership of the target.
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Zero(t, n, "the sync must error before copying any rows")
	require.NoError(t, tgt.QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE table_schema='sync_schemachk_dest' AND table_name='_spirit_sync_checkpoint'").Scan(&n))
	require.Zero(t, n, "the sync must error before creating its checkpoint table")

	// An identical pre-created table passes and the copy proceeds.
	testutils.RunSQL(t, `DROP TABLE sync_schemachk_dest.t1`)
	testutils.RunSQL(t, `CREATE TABLE sync_schemachk_dest.t1 (
		id INT PRIMARY KEY,
		val VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
	)`)
	r2 := newRunner()
	require.NoError(t, runUntilCopied(t, r2), "an identical pre-created table must be accepted")
	require.NoError(t, r2.Close())
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 3, n)
}

// TestSyncCreateTableLegacyDefault verifies that target tables are created with
// a relaxed sql_mode. The source DDL can carry a legacy zero-date default that
// a strict target (sql_mode=TRADITIONAL, as the import's injected target uses)
// would reject with "Invalid default value" (1067). The data itself has valid
// timestamps, so only the CREATE needs the relaxed mode.
func TestSyncCreateTableLegacyDefault(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_legacy_src"
	dest := cfg.Clone()
	dest.DBName = "sync_legacy_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_legacy_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_legacy_src`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_legacy_dest`)

	// Create the source table with a legacy zero-date TIMESTAMP default — the
	// server default (NO_ZERO_DATE) rejects it, so use a relaxed connection.
	// The rows themselves carry valid timestamps.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	laxDB, err := sql.Open("block-mysql", src.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(laxDB)
	laxConn, err := laxDB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(laxConn)
	_, err = laxConn.ExecContext(ctx, "SET SESSION sql_mode = ''")
	require.NoError(t, err)
	_, err = laxConn.ExecContext(ctx,
		"CREATE TABLE t1 (id INT PRIMARY KEY, updated_at TIMESTAMP NOT NULL DEFAULT '0000-00-00 00:00:00')")
	require.NoError(t, err)
	_, err = laxConn.ExecContext(ctx,
		"INSERT INTO t1 (id, updated_at) VALUES (1,'2025-01-01 00:00:00'),(2,'2025-01-02 00:00:00')")
	require.NoError(t, err)

	// Inject a STRICT (TRADITIONAL) target — this is what rejects the zero-date
	// default during CREATE without the relaxed-DDL fix.
	targetCfg := dest.Clone()
	if targetCfg.Params == nil {
		targetCfg.Params = map[string]string{}
	}
	targetCfg.Params["sql_mode"] = "TRADITIONAL"
	targetDB, err := sql.Open("block-mysql", targetCfg.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB) // injected target: the runner doesn't own/close it
	target := applier.Target{DB: targetDB, Config: targetCfg, KeyRange: "0"}

	s := &Sync{
		SourceDSN: src.FormatDSN(),
		Target:    &target,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, runner)) // would fail with 1067 without the relaxed-DDL fix
	require.NoError(t, runner.Close())

	tgt, err := sql.Open("block-mysql", dest.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	var n int
	require.NoError(t, tgt.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM t1").Scan(&n))
	require.Equal(t, 2, n)
}

// secondaryIndexNames returns the non-PRIMARY index names on a table, in no
// particular order. Used to assert which secondary indexes are present on the
// target during the defer-secondary-indexes tests; callers compare with
// require.ElementsMatch, which is order-independent.
func secondaryIndexNames(t *testing.T, db *sql.DB, schema, table string) []string {
	t.Helper()
	// Bounded: this runs inside h.eventually, on the test goroutine, and reads
	// information_schema for a table the runner may be adding indexes to.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx,
		`SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME <> 'PRIMARY'`, schema, table)
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	return names
}

// TestSyncDeferSecondaryIndexesCreateAndRestore exercises the deferral
// mechanism directly: createTargetTables with DeferSecondaryIndexes set must
// create the table without its regular secondary indexes (keeping PRIMARY and
// UNIQUE), and restoreSecondaryIndexes must add the deferred indexes back. A
// second restore must be an idempotent no-op (the resume-safety property).
func TestSyncDeferSecondaryIndexesCreateAndRestore(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_deferidx_unit_src"
	dest := cfg.Clone()
	dest.DBName = "sync_deferidx_unit_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_unit_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_unit_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_deferidx_unit_src.t1 (
		id INT PRIMARY KEY,
		u VARCHAR(36) NOT NULL,
		a INT,
		b INT,
		UNIQUE KEY uq_u (u),
		KEY idx_a (a),
		KEY idx_b (b)
	)`)
	testutils.RunSQL(t, `INSERT INTO sync_deferidx_unit_src.t1 VALUES (1,'one',10,100),(2,'two',20,200)`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_unit_dest`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_unit_dest`)

	s := &Sync{
		SourceDSN:             src.FormatDSN(),
		TargetDSN:             dest.FormatDSN(),
		DeferSecondaryIndexes: true,
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)

	// Wire up the source + target connections the way Run() does, but without
	// driving the full copy pipeline — we call createTargetTables /
	// restoreSecondaryIndexes directly.
	sourceDB, err := sql.Open("block-mysql", s.SourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(sourceDB)
	runner.source = sourceInfo{db: sourceDB, config: src}
	targetDB, err := sql.Open("block-mysql", s.TargetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	runner.target = applier.Target{KeyRange: "0", DB: targetDB, Config: dest}

	ctx := context.Background()
	tables, err := runner.getTables(ctx)
	require.NoError(t, err)
	runner.sourceTables = tables

	// Deferred create keeps PRIMARY + UNIQUE but strips the regular indexes.
	require.NoError(t, runner.createTargetTables(ctx))
	require.ElementsMatch(t, []string{"uq_u"},
		secondaryIndexNames(t, targetDB, dest.DBName, "t1"),
		"regular secondary indexes should be deferred; UNIQUE kept")

	// Restore adds the deferred regular indexes back.
	require.NoError(t, runner.restoreSecondaryIndexes(ctx))
	require.ElementsMatch(t, []string{"uq_u", "idx_a", "idx_b"},
		secondaryIndexNames(t, targetDB, dest.DBName, "t1"),
		"all secondary indexes should be present after restore")

	// Restore is idempotent: a second pass finds nothing missing and no-ops.
	require.NoError(t, runner.restoreSecondaryIndexes(ctx))
	require.ElementsMatch(t, []string{"uq_u", "idx_a", "idx_b"},
		secondaryIndexNames(t, targetDB, dest.DBName, "t1"))
}

// TestSyncDeferSecondaryIndexesE2E drives a full continuous sync with
// --defer-secondary-indexes through Run(): the initial copy loads index-free
// tables, the deferred indexes are restored before the continuous phase, and
// streamed changes still replicate against the now-indexed target.
func TestSyncDeferSecondaryIndexesE2E(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_deferidx_src"
	dest := cfg.Clone()
	dest.DBName = "sync_deferidx_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_deferidx_src.t1 (
		id INT PRIMARY KEY,
		u VARCHAR(36) NOT NULL,
		a INT,
		b INT,
		UNIQUE KEY uq_u (u),
		KEY idx_a (a),
		KEY idx_b (b)
	)`)
	testutils.RunSQL(t, `INSERT INTO sync_deferidx_src.t1 VALUES (1,'one',10,100),(2,'two',20,200),(3,'three',30,300)`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_dest`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_dest`)

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	// Bounded, as in TestSyncE2E: this runs inside h.eventually on the test
	// goroutine, and the table it counts is one the runner is adding indexes to.
	countRows := func() int {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var n int
		if err := tgt.QueryRowContext(ctx, `SELECT COUNT(*) FROM t1`).Scan(&n); err != nil {
			return -1
		}
		return n
	}

	s := &Sync{
		SourceDSN:             sourceDSN,
		TargetDSN:             targetDSN,
		Common:                flags.Common{Threads: 2, WriteThreads: 2},
		FlushInterval:         100 * time.Millisecond,
		DeferSecondaryIndexes: true,
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)

	h := startRunner(t, runner)

	// Initial copy lands all three rows.
	h.eventually(func() bool { return countRows() == 3 },
		30*time.Second, "initial copy should replicate 3 rows")

	// The deferred secondary indexes are restored before the continuous phase.
	h.eventually(func() bool {
		return len(secondaryIndexNames(t, tgt, dest.DBName, "t1")) == 3
	}, 30*time.Second, "deferred indexes should be restored")
	require.ElementsMatch(t, []string{"uq_u", "idx_a", "idx_b"},
		secondaryIndexNames(t, tgt, dest.DBName, "t1"))
	h.awaitContinuous(30 * time.Second)

	// Continuous replication still works against the now-indexed target.
	testutils.RunSQL(t, `INSERT INTO sync_deferidx_src.t1 VALUES (4,'four',40,400)`)
	h.eventually(func() bool { return countRows() == 4 },
		30*time.Second, "continuous sync should replicate the INSERT")

	h.stop()
}

// A requirePQTLS in the source DSN reaches the DBConfig the binlog client
// builds its TLS config from, not only the driver's SQL connections; one in
// the target DSN reaches the target's. With the default PREFERRED mode the run
// is then refused before the side that asks for it is dialled.
func TestSyncDSNRequirePQTLSReachesDBConfig(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	plain := cfg.FormatDSN()
	cfg.TLSConfig, cfg.RequirePQTLS = "true", true
	pq := cfg.FormatDSN()

	r, err := NewRunner(&Sync{SourceDSN: pq, TargetDSN: plain})
	require.NoError(t, err)
	require.ErrorContains(t, r.Run(t.Context()), "require-pq-tls needs --tls-mode")
	require.True(t, r.sourceDBConfig.RequirePQTLS)
	require.False(t, r.targetDBConfig.RequirePQTLS)
	require.NoError(t, r.Close())

	r, err = NewRunner(&Sync{SourceDSN: plain, TargetDSN: pq})
	require.NoError(t, err)
	require.ErrorContains(t, r.Run(t.Context()), "require-pq-tls needs --tls-mode")
	require.False(t, r.sourceDBConfig.RequirePQTLS)
	require.True(t, r.targetDBConfig.RequirePQTLS)
	require.NoError(t, r.Close())
}

// TestSyncValidate covers the Kong Validate() hook: explicitly-negative
// numeric/duration flags are rejected at parse time, while zero values
// (meaning "use the default", filled in by NewRunner) pass. Mirrors
// migration.Migration.Validate.
func TestSyncValidate(t *testing.T) {
	tests := []struct {
		name    string
		s       Sync
		wantErr string
	}{
		{name: "zero values are valid"},
		{name: "typical values are valid", s: Sync{
			Common:        flags.Common{Threads: 4, WriteThreads: 4},
			FlushInterval: 30 * time.Second,
		}},
		{name: "negative threads", s: Sync{Common: flags.Common{Threads: -5}},
			wantErr: "--threads must be non-negative, got -5"},
		{name: "negative write-threads", s: Sync{Common: flags.Common{WriteThreads: -1}},
			wantErr: "--write-threads must be non-negative, got -1"},
		{name: "negative flush-interval", s: Sync{FlushInterval: -time.Minute},
			wantErr: "--flush-interval must be non-negative, got -1m0s"},
		{name: "full-range target", s: Sync{Target: &applier.Target{KeyRange: "0"}}},
		{name: "empty-range target", s: Sync{Target: &applier.Target{KeyRange: ""}}},
		{name: "partial-range target", s: Sync{Target: &applier.Target{KeyRange: "-80"}},
			wantErr: `target key range "-80" does not cover the whole key space: sync writes one logical target, so use "", "0" or "-"`},
		{name: "malformed-range target", s: Sync{Target: &applier.Target{KeyRange: "zz"}},
			wantErr: `target key range "zz" does not cover the whole key space: sync writes one logical target, so use "", "0" or "-"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.s.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tt.wantErr)
			}
		})
	}
}

// TestSyncVerifyExistingTargetTableRequiresExactSchema pins sync's deliberate
// divergence from move: move's source->target check forgives a target that
// drops the source's column-level AUTO_INCREMENT or is stricter about NULL,
// because it has already established the target is empty and vets the copy with
// an unconditional pre-cutover checksum. Sync's gate fires on a target that may
// be half-copied from an earlier attempt, so it requires an exact match — see
// verifyExistingTargetTable for the full reasoning. If this is ever relaxed, it
// should be because someone decided to, not because move's options got reused.
func TestSyncVerifyExistingTargetTableRequiresExactSchema(t *testing.T) {
	r := &Runner{target: applier.Target{Config: &mysql.Config{DBName: "sync_dest"}}}

	tests := []struct {
		name     string
		source   string
		target   string
		wantDiff string // empty means the target must be accepted
	}{
		{
			name:   "different AUTO_INCREMENT supporting names",
			source: "CREATE TABLE t1 (id INT AUTO_INCREMENT, p INT, PRIMARY KEY(p,id), KEY ai(id))",
			target: "CREATE TABLE t1 (id INT AUTO_INCREMENT, p INT, PRIMARY KEY(p,id), KEY target_ai(id))",
		},
		{
			name:   "different AUTO_INCREMENT supporting widths",
			source: "CREATE TABLE t1 (id INT AUTO_INCREMENT, p INT, PRIMARY KEY(p,id), KEY ai(id))",
			target: "CREATE TABLE t1 (id INT AUTO_INCREMENT, p INT, PRIMARY KEY(p,id), KEY ai(id,p))",
		},
		{
			name:   "identical",
			source: "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT DEFAULT NULL)",
			target: "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT DEFAULT NULL)",
		},
		{
			// This is the state after applying the ALTER named by a prior
			// schema-divergence error. Pin that the reconciled target passes the
			// gate even though replaying the historical DDL prevents the old
			// end-to-end test from continuing in always-streaming mode.
			name:   "target reconciled with suggested ALTER",
			source: "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT DEFAULT NULL, added VARCHAR(64) NOT NULL DEFAULT 'x')",
			target: "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT DEFAULT NULL, added VARCHAR(64) NOT NULL DEFAULT 'x')",
		},
		{
			// Accepted by move — a sharded target's shard key cannot be NULL —
			// and rejected here.
			name:     "target stricter about NULL",
			source:   "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT DEFAULT NULL)",
			target:   "CREATE TABLE t1 (id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL)",
			wantDiff: "MODIFY COLUMN `customer_id`",
		},
		{
			// Also accepted by move — a sharded target takes its ids from a
			// Vitess sequence — and rejected here.
			name:     "target drops column AUTO_INCREMENT",
			source:   "CREATE TABLE t1 (id BIGINT PRIMARY KEY AUTO_INCREMENT, val VARCHAR(64) DEFAULT NULL)",
			target:   "CREATE TABLE t1 (id BIGINT PRIMARY KEY, val VARCHAR(64) DEFAULT NULL)",
			wantDiff: "MODIFY COLUMN `id`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := r.verifyExistingTargetTable("t1", tt.source, tt.target)
			if tt.wantDiff == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), "schema has diverged from the source")
			require.Contains(t, err.Error(), tt.wantDiff,
				"the error must carry the ALTER that reconciles the target")
		})
	}
}

// TestSyncResumeSourceSchemaChanged covers issue #1165: a source DDL that lands
// between attempts must not be silently copied past. The target table exists
// from the first run, so createTargetTables does not recreate it; without a
// schema check the column added on the source falls out of the copy's
// source/target column intersection — and out of the lockless checksum built
// from that same intersection — so the sync converges "clean" with the target
// missing the column. The re-run must fail instead, naming the reconciling
// ALTER.
func TestSyncResumeSourceSchemaChanged(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_ddl_drift_src"
	dest := cfg.Clone()
	dest.DBName = "sync_ddl_drift_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_ddl_drift_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_ddl_drift_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_ddl_drift_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_ddl_drift_src.t1 VALUES (1,'one'),(2,'two'),(3,'three')`)
	testutils.RunSQL(t, `CREATE TABLE sync_ddl_drift_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_ddl_drift_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_ddl_drift_dest`)

	newSync := func() *Sync {
		return &Sync{
			SourceDSN: sourceDSN,
			TargetDSN: targetDSN,
			Common:    flags.Common{Threads: 2, WriteThreads: 2},
		}
	}

	// First run: copies both tables and leaves a resumable checkpoint.
	r1, err := NewRunner(newSync())
	require.NoError(t, err)
	require.NoError(t, runUntilCopied(t, r1))
	require.NoError(t, r1.Close())

	// The source gains a column while the sync is not running — the shape a
	// retry of an errored sync sees when the DDL is what aborted it.
	testutils.RunSQL(t, `ALTER TABLE sync_ddl_drift_src.t1 ADD COLUMN added VARCHAR(64) NOT NULL DEFAULT 'x'`)

	r2, err := NewRunner(newSync())
	require.NoError(t, err)
	runErr := runUntilCopied(t, r2)
	require.NoError(t, r2.Close())
	require.Error(t, runErr, "a resume against a stale target schema must fail, not copy a column short")
	require.Contains(t, runErr.Error(), "t1")
	require.Contains(t, runErr.Error(), "ADD COLUMN `added`",
		"the error should carry the ALTER that reconciles the target")

	// The unchanged table must not be implicated in the failure.
	require.NotContains(t, runErr.Error(), "t2")
}

func TestStartResumeChangeSourceRejectsCopyProgressWithoutStreamPosition(t *testing.T) {
	source := &change.MockSource{Watermark: true}
	r := &Runner{
		replClient: source,
	}

	require.ErrorContains(t, r.startResumeChangeSource(t.Context(), "finished-watermark", ""), "refusing an unsafe resume")
	require.Zero(t, source.Starts())
	require.True(t, source.WatermarkEnabled(),
		"a refused resume must leave the watermark optimization as it found it")
}

// TestSyncTargetSchemaVerifyIgnoresDeferredIndexes guards the resume-time schema
// check against the false positive that would break --defer-secondary-indexes:
// an attempt that died between the deferred CREATE and restoreSecondaryIndexes
// leaves the target legitimately missing its regular secondary indexes, and the
// resume must proceed (and restore them) rather than report a schema mismatch.
// UNIQUE indexes are kept on the deferred CREATE, so dropping one *is* a
// mismatch and must still be caught.
func TestSyncTargetSchemaVerifyIgnoresDeferredIndexes(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_deferidx_verify_src"
	dest := cfg.Clone()
	dest.DBName = "sync_deferidx_verify_dest"

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_verify_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_verify_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_deferidx_verify_src.t1 (
		id INT PRIMARY KEY,
		u VARCHAR(36) NOT NULL,
		a INT,
		UNIQUE KEY uq_u (u),
		KEY idx_a (a)
	)`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_deferidx_verify_dest`)
	testutils.RunSQL(t, `CREATE DATABASE sync_deferidx_verify_dest`)

	s := &Sync{
		SourceDSN:             src.FormatDSN(),
		TargetDSN:             dest.FormatDSN(),
		DeferSecondaryIndexes: true,
	}
	runner, err := NewRunner(s)
	require.NoError(t, err)

	sourceDB, err := sql.Open("block-mysql", s.SourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(sourceDB)
	runner.source = sourceInfo{db: sourceDB, config: src}
	targetDB, err := sql.Open("block-mysql", s.TargetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(targetDB)
	runner.target = applier.Target{KeyRange: "0", DB: targetDB, Config: dest}

	ctx := context.Background()
	tables, err := runner.getTables(ctx)
	require.NoError(t, err)
	runner.sourceTables = tables

	// Deferred create: target is index-free apart from PRIMARY + UNIQUE.
	require.NoError(t, runner.createTargetTables(ctx))
	require.ElementsMatch(t, []string{"uq_u"},
		secondaryIndexNames(t, targetDB, dest.DBName, "t1"))

	// A resume in that state must not be read as a schema mismatch.
	require.NoError(t, runner.createTargetTables(ctx),
		"a target still missing its deferred secondary indexes must resume")
	require.NoError(t, runner.restoreSecondaryIndexes(ctx))

	// A fully-restored target is equally acceptable.
	require.NoError(t, runner.createTargetTables(ctx))

	// A dropped UNIQUE index is not deferrable, so it is real drift.
	testutils.RunSQL(t, `ALTER TABLE sync_deferidx_verify_dest.t1 DROP INDEX uq_u`)
	err = runner.createTargetTables(ctx)
	require.Error(t, err, "a missing UNIQUE index is drift, not deferral")
	require.Contains(t, err.Error(), "uq_u")

	// So is a dropped column.
	testutils.RunSQL(t, `ALTER TABLE sync_deferidx_verify_dest.t1 ADD UNIQUE KEY uq_u (u)`)
	testutils.RunSQL(t, `ALTER TABLE sync_deferidx_verify_dest.t1 DROP COLUMN a`)
	err = runner.createTargetTables(ctx)
	require.Error(t, err, "a column the target lacks would be silently dropped from the copy")
	require.Contains(t, err.Error(), "ADD COLUMN `a`")
}

func TestSyncForceSourceAlias(t *testing.T) {
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE precious (id INT PRIMARY KEY, val INT)")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO precious VALUES (1,42)")
	for _, force := range []bool{false, true} {
		r, err := NewRunner(&Sync{SourceDSN: testutils.DSNForDatabase(dbName), TargetDSN: testutils.DSNForDatabase(dbName), Force: force})
		require.NoError(t, err)
		require.ErrorContains(t, r.Run(t.Context()), "same database")
		require.NoError(t, r.Close())
		var val int
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT val FROM precious WHERE id=1").Scan(&val))
		require.Equal(t, 42, val)
	}
}

func TestSyncResumeGTIDIdentity(t *testing.T) {
	pos := "6d1f6f10-0000-1111-2222-333344445555:1-100"
	r := &Runner{sync: &Sync{}, sourceUUID: "a-different-server"}
	wrapped, err := encodeSyncPosition(pos, "original-server", "old-host:3306")
	require.NoError(t, err)
	for _, saved := range []string{pos, wrapped} {
		got, err := r.resolveResumePosition(saved)
		require.NoError(t, err)
		require.Equal(t, pos, got)
	}
}

func TestSyncResumeRequiresChangeFeedPosition(t *testing.T) {
	r := &Runner{sync: &Sync{}}
	_, err := r.resolveResumePosition("")
	require.ErrorContains(t, err, "no saved change-feed position")
	require.ErrorContains(t, err, "--force")

}

func TestSyncResumeExplainsStructuredPositionWithoutIdentity(t *testing.T) {
	r := &Runner{sync: &Sync{}}
	wrapped, err := encodeSyncPosition("binlog.000123:456", "", "injected-source")
	require.NoError(t, err)

	_, err = r.resolveResumePosition(wrapped)
	require.ErrorContains(t, err, "injected change source")
	require.NotContains(t, err.Error(), "older spirit version")
}

func TestSyncResumeSourceIdentityCaseInsensitive(t *testing.T) {
	r := &Runner{
		sync:       &Sync{},
		sourceUUID: "abcdef01-2345-6789-abcd-ef0123456789",
	}
	position := "binlog.000123:456"
	wrapped, err := encodeSyncPosition(
		position,
		"ABCDEF01-2345-6789-ABCD-EF0123456789",
		"old-host:3306",
	)
	require.NoError(t, err)

	got, err := r.resolveResumePosition(wrapped)
	require.NoError(t, err)
	require.Equal(t, position, got)
}

// TestSyncRefusesUnsupportedNames: the change source routes row events by
// schema + "." + table, so a table whose name contains a '.' can receive the
// changes of a different table. Sync must refuse such a name, and a backtick,
// before it writes anything to the target.
func TestSyncRefusesUnsupportedNames(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	for _, tc := range []struct{ name, srcDB, table, want string }{
		{"dot in table name", "sync_dot_tbl_src", "dot.name", `table 'dot.name' cannot be synced: table name "dot.name" contains a '.'`},
		{"backtick in table name", "sync_bt_tbl_src", "back`tick", "table name \"back`tick\" contains a backtick"},
		{"dot in source schema name", "sync.dot_schema_src", "t1", `cannot sync: source schema name "sync.dot_schema_src" contains a '.'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destDB := strings.ReplaceAll(tc.srcDB, ".", "_") + "_dest"
			for _, db := range []string{tc.srcDB, destDB} {
				testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+sqlescape.EscapeIdentifier(db))
			}
			testutils.RunSQL(t, "CREATE DATABASE "+sqlescape.EscapeIdentifier(tc.srcDB))
			t.Cleanup(func() {
				for _, db := range []string{tc.srcDB, destDB} {
					testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+sqlescape.EscapeIdentifier(db))
				}
			})
			testutils.RunSQL(t, "CREATE TABLE "+sqlescape.EscapeIdentifier(tc.srcDB)+"."+sqlescape.EscapeIdentifier(tc.table)+" (id INT PRIMARY KEY)")

			src, dest := cfg.Clone(), cfg.Clone()
			src.DBName, dest.DBName = tc.srcDB, destDB
			runner, err := NewRunner(&Sync{SourceDSN: src.FormatDSN(), TargetDSN: dest.FormatDSN(), Common: flags.Common{Threads: 1, WriteThreads: 1}})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			err = runner.Run(ctx)
			require.NoError(t, runner.Close())
			require.ErrorContains(t, err, tc.want)

			db, err := sql.Open("block-mysql", cfg.FormatDSN())
			require.NoError(t, err)
			defer utils.CloseAndLog(db)
			var n int
			require.NoError(t, db.QueryRowContext(t.Context(),
				"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", destDB).Scan(&n))
			require.Zero(t, n, "nothing may be created on the target")
		})
	}
}

// TestSyncRefusesEnumSetMembersOutsideUTF8MB3: SHOW CREATE TABLE reports an
// ENUM or SET member character outside utf8mb3 as '?', and sync creates the
// target from it, so the target would not have the member. Sync must refuse
// such a table before it writes anything to the target.
func TestSyncRefusesEnumSetMembersOutsideUTF8MB3(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	srcDB, destDB := "sync_enum_4byte_src", "sync_enum_4byte_dest"
	for _, db := range []string{srcDB, destDB} {
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
	}
	testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
	t.Cleanup(func() {
		for _, db := range []string{srcDB, destDB} {
			testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
		}
	})
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT PRIMARY KEY, s SET('🎉','x')) DEFAULT CHARSET=utf8mb4")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 VALUES (1, 'x')")

	src, dest := cfg.Clone(), cfg.Clone()
	src.DBName, dest.DBName = srcDB, destDB
	runner, err := NewRunner(&Sync{SourceDSN: src.FormatDSN(), TargetDSN: dest.FormatDSN(), Common: flags.Common{Threads: 1, WriteThreads: 1}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err = runner.Run(ctx)
	require.NoError(t, runner.Close())
	require.ErrorContains(t, err, `table 't1' cannot be synced: column "s" of table "t1" is set('?','x'), but MySQL stores a member with a character outside utf8mb3 there`)

	db, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", destDB).Scan(&n))
	require.Zero(t, n, "nothing may be created on the target")
}

// TestSyncRefusesMisreportedEnumSetTarget: a target table that exists already
// is accepted by comparing its SHOW CREATE TABLE with the source's. A source
// member that really is '?' and a target member such as '😀' are both
// reported as '?', so sync must also examine the target's stored members.
func TestSyncRefusesMisreportedEnumSetTarget(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	srcDB, destDB := "sync_enum_4byte_tgt_src", "sync_enum_4byte_tgt_dest"
	for _, db := range []string{srcDB, destDB} {
		testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
		testutils.RunSQL(t, "CREATE DATABASE "+db)
	}
	t.Cleanup(func() {
		for _, db := range []string{srcDB, destDB} {
			testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
		}
	})
	testutils.RunSQL(t, "CREATE TABLE "+srcDB+".t1 (id INT PRIMARY KEY, e ENUM('?','a')) DEFAULT CHARSET=utf8mb4")
	testutils.RunSQL(t, "INSERT INTO "+srcDB+".t1 VALUES (1, 'a')")
	testutils.RunSQL(t, "CREATE TABLE "+destDB+".t1 (id INT PRIMARY KEY, e ENUM('😀','a')) DEFAULT CHARSET=utf8mb4")

	src, dest := cfg.Clone(), cfg.Clone()
	src.DBName, dest.DBName = srcDB, destDB
	runner, err := NewRunner(&Sync{SourceDSN: src.FormatDSN(), TargetDSN: dest.FormatDSN(), Common: flags.Common{Threads: 1, WriteThreads: 1}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err = runner.Run(ctx)
	require.NoError(t, runner.Close())
	require.ErrorContains(t, err, `table t1 already exists on the target (`+destDB+`) but cannot be compared with the source: column "e" of table "t1" is enum('?','a'), but MySQL stores a member with a character outside utf8mb3 there`)

	db, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+destDB+".t1").Scan(&n))
	require.Zero(t, n, "nothing may be copied into the target")
}

// TestSyncRefusesFloatAndBitPrimaryKeys: a FLOAT key cannot be located by its
// text form, so a replayed DELETE matches nothing; a BIT key cannot be read
// back as a number, so the copy cannot compute its chunk boundaries. Sync must
// refuse both before it writes anything to the target, as move does.
func TestSyncRefusesFloatAndBitPrimaryKeys(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	for _, tc := range []struct{ name, create, insert, want string }{
		{
			name:   "float",
			create: "CREATE TABLE %s.readings (id INT NOT NULL, f FLOAT NOT NULL, PRIMARY KEY (id, f))",
			insert: "INSERT INTO %s.readings VALUES (1, 0.1), (2, 0.2)",
			want:   `table 'readings' cannot be synced: primary key column "f" of table "readings" is a FLOAT, which is not supported`,
		},
		{
			name:   "bit",
			create: "CREATE TABLE %s.readings (b BIT(16) NOT NULL PRIMARY KEY, v INT)",
			insert: "INSERT INTO %s.readings VALUES (1, 1), (2, 2)",
			want:   `table 'readings' cannot be synced: primary key column "b" of table "readings" is a BIT, which is not supported`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcDB, destDB := "sync_"+tc.name+"_pk_src", "sync_"+tc.name+"_pk_dest"
			for _, db := range []string{srcDB, destDB} {
				testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
			}
			testutils.RunSQL(t, "CREATE DATABASE "+srcDB)
			t.Cleanup(func() {
				for _, db := range []string{srcDB, destDB} {
					testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+db)
				}
			})
			testutils.RunSQL(t, fmt.Sprintf(tc.create, srcDB))
			testutils.RunSQL(t, fmt.Sprintf(tc.insert, srcDB))

			src, dest := cfg.Clone(), cfg.Clone()
			src.DBName, dest.DBName = srcDB, destDB
			runner, err := NewRunner(&Sync{SourceDSN: src.FormatDSN(), TargetDSN: dest.FormatDSN(), Common: flags.Common{Threads: 1, WriteThreads: 1}})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			err = runner.Run(ctx)
			require.NoError(t, runner.Close())
			require.ErrorContains(t, err, tc.want)

			db, err := sql.Open("block-mysql", cfg.FormatDSN())
			require.NoError(t, err)
			defer utils.CloseAndLog(db)
			var n int
			require.NoError(t, db.QueryRowContext(t.Context(),
				"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?", destDB).Scan(&n))
			require.Zero(t, n, "nothing may be created on the target")
		})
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

// TestCreateApplierReportsStatsToMetricsSink checks that the applier a sync
// builds reports its pipeline stats to the sink installed with SetMetricsSink.
// Without the sink in its config the applier starts no stats emitter, so a
// sync's applier gauges were never reported. The emitter ticks every
// autoscale.Tick, so the first send arrives one tick after Start.
func TestCreateApplierReportsStatsToMetricsSink(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	srcName, _ := testutils.CreateUniqueTestDatabase(t)
	dstName, dstDB := testutils.CreateUniqueTestDatabase(t)
	src := cfg.Clone()
	src.DBName = srcName
	dst := cfg.Clone()
	dst.DBName = dstName

	r, err := NewRunner(&Sync{
		SourceDSN: src.FormatDSN(),
		TargetDSN: dst.FormatDSN(),
		Common:    flags.Common{Threads: 1, WriteThreads: 1},
	})
	require.NoError(t, err)
	sink := &applierStatsSink{}
	r.SetMetricsSink(sink)
	r.targetDBConfig = dbconn.NewDBConfig()
	r.target = applier.Target{DB: dstDB, Config: dst, KeyRange: "0"}

	applier.SetStatsEmitTickForTest(t, 10*time.Millisecond)
	appl, err := r.createApplier()
	require.NoError(t, err)
	require.NoError(t, appl.Start(t.Context()))
	defer func() { require.NoError(t, appl.Stop()) }()

	require.Eventually(t, sink.seen.Load, 5*time.Second, 10*time.Millisecond,
		"the sync's applier never reported its stats to the metrics sink")
}
