package migration

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

// TestFatalErrorIsIdempotent pins the invariant that fatalError's side
// effects (status transition + context cancel) run at most once, even
// under a burst of fatal events. After the first call the status sits
// at ErrCleanup, which is numerically greater than CutOver, so the
// early-return path swallows subsequent calls — but if a second
// caller races the first past the status check, the FatalGate still
// prevents the side effects from running twice.
//
// The test uses a minimal Runner constructed by hand: db and
// checkpointTable are left nil so the (now-guarded) dropCheckpoint path
// is a no-op. The cancel function is a counter we
// observe.
func TestFatalErrorIsIdempotent(t *testing.T) {
	var cancelCalls atomic.Int32
	r := &Runner{
		logger: slog.Default(),
	}
	r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

	require.True(t, r.fatalError(contract.FatalReasonSchemaChange), "first call must return true")
	require.Equal(t, int32(1), cancelCalls.Load(), "first call must cancel once")
	require.Equal(t, status.ErrCleanup, r.status.Get(), "status must transition to ErrCleanup")

	// Subsequent calls: status (ErrCleanup) > CutOver, so the early
	// return kicks in. cancel must not be re-invoked.
	require.False(t, r.fatalError(contract.FatalReasonSchemaChange), "subsequent call returns false via the past-cutover guard")
	require.False(t, r.fatalError(contract.FatalReasonStreamError), "and again, regardless of reason")
	require.Equal(t, int32(1), cancelCalls.Load(), "cancel must not be re-invoked")
}

// TestFatalErrorConcurrentRace exercises the FatalGate's once guard:
// many goroutines call fatalError in parallel before any has finished
// setting status. The Once ensures the cancel function fires exactly once even
// when the racing callers all pass the pre-CutOver status check.
func TestFatalErrorConcurrentRace(t *testing.T) {
	var cancelCalls atomic.Int32
	r := &Runner{
		logger: slog.Default(),
	}
	r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

	const goroutines = 32
	start := make(chan struct{})
	var done sync.WaitGroup
	for range goroutines {
		done.Go(func() {
			<-start
			r.fatalError(contract.FatalReasonSchemaChange)
		})
	}
	close(start)
	done.Wait()

	require.Equal(t, int32(1), cancelCalls.Load(),
		"the cancel function must fire exactly once regardless of concurrent fatalError calls")
}

// TestFatalErrorPastCutoverIsNoop pins the existing contract that
// fatalError is a no-op once the migration is at or past cutover:
// Spirit's own RENAME TABLE DDL is expected at that point and must not
// invalidate the (already-irrelevant) checkpoint.
func TestFatalErrorPastCutoverIsNoop(t *testing.T) {
	var cancelCalls atomic.Int32
	r := &Runner{
		logger: slog.Default(),
	}
	r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })
	r.status.Set(status.CutOver)

	require.False(t, r.fatalError(contract.FatalReasonSchemaChange), "fatalError at/past cutover must return false")
	require.Equal(t, int32(0), cancelCalls.Load(), "must not cancel at/past cutover")
	require.Equal(t, status.CutOver, r.status.Get(), "status must not transition")
}

// TestFatalErrorSafeWithoutCancelFunc verifies fatalError tolerates a
// nil cancel function (early setup / test paths that bypass Run). Without
// the nil-check it nil-derefs.
func TestFatalErrorSafeWithoutCancelFunc(t *testing.T) {
	r := &Runner{
		logger: slog.Default(),
		// cancel function intentionally nil
	}
	require.NotPanics(t, func() {
		require.True(t, r.fatalError(contract.FatalReasonStreamError))
	})
}

// TestFatalErrorReasonCheckpointHandling pins the cause-aware checkpoint
// policy: a schema-change fatal (foreign DDL on a subscribed table) must DROP
// the checkpoint table — resuming against a changed table definition could
// corrupt data — while a stream-error fatal (binlog reader gave up after its
// recreate attempts) must PRESERVE it, because a dead stream is exactly the
// failure that checkpoint resume recovers from: replaying the binlog from the
// persisted position. Previously both causes dropped the checkpoint, so a
// ~4-minute binlog-stream outage forced a full restart of the copy.
func TestFatalErrorReasonCheckpointHandling(t *testing.T) {
	t.Parallel()

	t.Run("SchemaChangeDropsCheckpoint", func(t *testing.T) {
		t.Parallel()
		r := setupRunnerForChecksumTest(t, "fatal_reason_ddl")
		var cancelCalls atomic.Int32
		r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

		require.True(t, r.fatalError(contract.FatalReasonSchemaChange))
		require.Equal(t, status.ErrCleanup, r.status.Get())
		require.Equal(t, int32(1), cancelCalls.Load(), "must cancel the migration")
		require.False(t, checkpointTableExists(t, r),
			"a schema-change fatal must invalidate (drop) the checkpoint table")
	})

	t.Run("StreamErrorPreservesCheckpoint", func(t *testing.T) {
		t.Parallel()
		r := setupRunnerForChecksumTest(t, "fatal_reason_stream")
		var cancelCalls atomic.Int32
		r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

		require.True(t, r.fatalError(contract.FatalReasonStreamError))
		require.Equal(t, status.ErrCleanup, r.status.Get())
		require.Equal(t, int32(1), cancelCalls.Load(), "must still cancel the migration")
		require.True(t, checkpointTableExists(t, r),
			"a stream-error fatal must preserve the checkpoint table so the migration can resume")
	})

	t.Run("FlushErrorPreservesCheckpoint", func(t *testing.T) {
		t.Parallel()
		r := setupRunnerForChecksumTest(t, "fatal_reason_flush")
		var cancelCalls atomic.Int32
		r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

		require.True(t, r.fatalError(contract.FatalReasonFlushError))
		require.Equal(t, status.ErrCleanup, r.status.Get())
		require.Equal(t, int32(1), cancelCalls.Load(), "must still cancel the migration")
		require.True(t, checkpointTableExists(t, r),
			"a flush-error fatal must preserve the checkpoint table so the migration can resume")
	})

	t.Run("UnsupportedXADropsCheckpoint", func(t *testing.T) {
		t.Parallel()
		r := setupRunnerForChecksumTest(t, "fatal_reason_xa")
		var cancelCalls atomic.Int32
		r.lifecycle.SetCancel(func(error) { cancelCalls.Add(1) })

		require.True(t, r.fatalError(contract.FatalReasonUnsupportedXA))
		require.Equal(t, status.ErrCleanup, r.status.Get())
		require.Equal(t, int32(1), cancelCalls.Load())
		require.False(t, checkpointTableExists(t, r),
			"a checkpoint that replays the refused XA group cannot be resumed")
	})
}

// TestFatalErrorCancelsWithCause pins that fatalError cancels the migration
// context with an error naming the reason, not with a bare cancellation: Run
// returns that cause, so the abort is reported and recorded as a failure.
func TestFatalErrorCancelsWithCause(t *testing.T) {
	var cause error
	r := &Runner{
		logger: slog.Default(),
	}
	r.lifecycle.SetCancel(func(err error) { cause = err })
	require.True(t, r.fatalError(contract.FatalReasonSchemaChange))
	require.Error(t, cause)
	require.NotErrorIs(t, cause, context.Canceled)
	require.ErrorContains(t, cause, contract.FatalReasonSchemaChange.String())
}

// TestCancelConcurrentWithRun: Cancel is how another goroutine stops a
// migration, so it must be safe to call while Run is still setting up its
// context.
func TestCancelConcurrentWithRun(t *testing.T) {
	r, err := NewRunner(&Migration{
		Host:      "127.0.0.1:1", // nothing listens here, so Run fails fast
		Username:  "spirit",
		Database:  "test",
		Statement: "ALTER TABLE t1 ENGINE=InnoDB",
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Cancel()
	}()
	_ = r.Run(ctx)
	<-done
	require.NoError(t, r.Close())
}

// TestCancelAbortAndCloseCancelTheRun pins what each entry point passes to the
// migration context once Run has set it: Cancel and Close a plain
// cancellation, and Abort its cause, so Run returns the checkpoint error
// rather than context.Canceled.
func TestCancelAbortAndCloseCancelTheRun(t *testing.T) {
	var causes []error
	r := &Runner{
		logger: slog.Default(),
	}
	r.lifecycle.SetCancel(func(err error) { causes = append(causes, err) })
	abortErr := errors.New("checkpoint write failed")
	r.Cancel()
	r.Abort(abortErr)
	require.NoError(t, r.Close())
	require.Equal(t, []error{nil, abortErr, nil}, causes)
}

// TestCloseReplicasReportsCheckedOutConnection pins that closing the replica
// pools names one whose connection is still checked out, as Close does for the
// runner's other pools (see dbconn.ClosePool).
func TestCloseReplicasReportsCheckedOutConnection(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	leaked, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, leaked.Close()) }()

	r := &Runner{replicas: []*sql.DB{db}}
	require.ErrorContains(t, r.closeReplicas(), "replica 0 pool: 1 connection(s) still checked out after close")
	require.Nil(t, r.replicas)
}

// TestReplicaSetupFailureReportsCheckedOutConnection pins that a setup path
// which fails after opening replica pools closes them and returns, joined to
// its own error, a connection still checked out on one of them. Those paths
// used to discard the result of closing the pools.
func TestReplicaSetupFailureReportsCheckedOutConnection(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	leaked, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, leaked.Close()) }()

	// The replica opened by an earlier DSN is in r.replicas; the next one is
	// refused before any dial.
	r := &Runner{
		migration: &Migration{ReplicaDSN: testutils.DSN()},
		dbConfig:  &dbconn.DBConfig{TLSMode: "PREFERRED", RequirePQTLS: true},
		logger:    slog.Default(),
		replicas:  []*sql.DB{db},
	}
	_, err = r.buildReplicaThrottlers()
	require.ErrorContains(t, err, "require-pq-tls needs --tls-mode")
	require.ErrorContains(t, err, "replica 0 pool: 1 connection(s) still checked out after close")
	require.Nil(t, r.replicas)
}
