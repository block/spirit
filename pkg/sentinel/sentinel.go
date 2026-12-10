// Package sentinel implements the "sentinel table" cutover gate shared by the
// migration and move runners.
//
// When a migration/move is run with deferred cutover, spirit creates a small
// marker table (the sentinel) and then blocks the final cutover until an
// operator drops it. While blocked, a continuous checksum re-verifies the
// copied data so a long human-paced wait does not let the shadow copy drift.
//
// Both runners previously carried near-identical copies of this logic; the
// only differences were which connection/schema the sentinel lives on and the
// two runner-specific callbacks (RunChecksum, InvalidateWatermark), which are
// injected into Wait rather than reimplemented here.
package sentinel

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/dbconn"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
)

// TableName is the fixed name of the sentinel table. It is intentionally a
// constant (not derived from the migrated table) so an operator always knows
// which table to drop to release a deferred cutover.
const TableName = "_spirit_sentinel"

// WaitLimit bounds how long Wait blocks for the sentinel to be dropped before
// giving up; CheckInterval is the existence-probe period. They are package
// vars (not consts) only so tests can shorten them; production never overrides
// them. Keeping the timing here makes the cutover wait identical across every
// caller (migrate, move).
var (
	WaitLimit     = 720 * time.Hour
	CheckInterval = 1 * time.Second
	// ProbeErrorTolerance bounds how long Wait keeps polling while the
	// existence probe fails with a transient error (see isTransientProbeError).
	// Polling continues on the next CheckInterval tick until the probe succeeds
	// again; if it keeps failing for this long, Wait returns the error.
	ProbeErrorTolerance = 5 * time.Minute
)

// Create creates the sentinel table in db's currently-selected schema if it
// does not already exist. The schema is taken from the connection (the table
// name is unqualified) rather than passed in, so this works under Vitess where
// a fixed schema name isn't meaningful — point db at the right keyspace/schema.
// Creation must be idempotent: the name is a constant, so a fresh run can find
// it left over from an earlier run or shared with a concurrent one, and
// TestSentinelCreateNeverObservedAbsent relies on CREATE IF NOT EXISTS so a
// concurrent existence probe never sees it missing. Only the fresh path calls
// Create (migration's newMigration, move's newCopy), so a sentinel dropped
// before a successful resume stays dropped. A run whose resume is impossible
// (e.g. a too-old checkpoint, or move's --force) falls back to the fresh path
// and, with --defer-cutover, creates it again.
func Create(ctx context.Context, db *sql.DB) error {
	return dbconn.Exec(ctx, db, "CREATE TABLE IF NOT EXISTS %n (id int NOT NULL PRIMARY KEY)", TableName)
}

// Exists reports whether the sentinel table is present in db's currently-selected
// schema (DATABASE()), so it tracks Create's unqualified target rather than a
// passed-in schema name.
func Exists(ctx context.Context, db *sql.DB) (bool, error) {
	const q = "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?"
	var count int
	if err := db.QueryRowContext(ctx, q, TableName).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// isTransientProbeError reports whether a failed existence probe is worth
// retrying on the next tick. The probe is a read with no side effects, so any
// error that says nothing about the sentinel itself qualifies:
//   - a lost connection, which database/sql replaces on the next call;
//   - ER_MAX_PREPARED_STMT_COUNT_REACHED (1461): the probe takes an argument, so
//     without interpolateParams the driver prepares it on the server, and the
//     server refuses while other clients hold all max_prepared_stmt_count
//     slots. The statement never ran, and a slot frees as soon as any client
//     closes one.
func isTransientProbeError(err error) bool {
	return dbconn.IsConnectionLossError(err) ||
		errors.Is(err, &mysql.MySQLError{Number: parsermysql.ErrMaxPreparedStmtCountReached})
}

// WarnIfIgnored is called instead of Wait by a run that did not defer its
// cutover, and so cuts over without waiting on the sentinel. If the sentinel
// table exists it logs a warning, so an operator who created the table
// expecting it to hold this run's cutover can see why it did not. It only
// reports: a failed probe is logged rather than returned, because whether the
// table exists does not change what the run does next.
func WarnIfIgnored(ctx context.Context, exists func(context.Context) (bool, error), logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	present, err := exists(ctx)
	if err != nil {
		logger.Warn("could not check for the sentinel table; this run did not defer cutover, so it cuts over without waiting on it",
			"table", TableName, "error", err)
		return
	}
	if present {
		logger.Warn("sentinel table exists, but this run did not defer cutover, so it cuts over without waiting on it",
			"table", TableName)
	}
}

// WaitConfig holds the dependencies of Wait. Exists, RunChecksum and
// InvalidateWatermark are required; Logger is optional (a nil Logger defaults to
// slog.Default()). The poll/timeout timing comes from the package-level
// WaitLimit / CheckInterval so it is identical across callers.
type WaitConfig struct {
	// Exists probes whether the sentinel table still exists. It is called once
	// up front (an absent sentinel means "proceed immediately") and then once
	// per CheckInterval.
	Exists func(ctx context.Context) (bool, error)

	// RunChecksum runs the continuous checksum for the duration of the wait.
	// It is spawned in its own goroutine with a child context that Wait
	// cancels on return, and is expected to filter a benign cancellation of
	// that context to a nil error; any non-nil return is treated as a real
	// verification failure and aborts the wait.
	RunChecksum func(ctx context.Context) error

	// InvalidateWatermark is invoked exactly once, after the continuous
	// checksum goroutine has fully stopped, to apply the caller's resume policy.
	// Migration and move both clear checksum evidence unconditionally. It runs
	// even when the parent context was cancelled. Callers needing crash safety
	// before background work must also invalidate evidence before starting
	// that work in RunChecksum.
	InvalidateWatermark func(ctx context.Context) error

	Logger *slog.Logger
}

// Wait blocks until the sentinel table is dropped (proceed with cutover),
// WaitLimit elapses (error), or the continuous checksum exits on its own
// (error). It returns nil only when it is safe to proceed with cutover. If the
// sentinel is already absent on entry, it returns nil immediately — no checksum
// goroutine is spawned and InvalidateWatermark is not called.
//
// Otherwise it runs RunChecksum in the background for the lifetime of the wait,
// and on every subsequent return path (sentinel dropped, timeout, checksum
// failure, or parent-context cancellation) it stops that goroutine and then
// calls InvalidateWatermark to reconcile persisted resume evidence according to
// the caller's policy. Checker ownership and checkpoint reuse are caller-specific.
//
// While waiting, a probe that fails with a transient error (a lost connection,
// or the server-wide prepared-statement limit) does not end the wait: Wait logs
// it and polls again on the next tick, and returns the error only if the probe
// keeps failing for ProbeErrorTolerance. Any other probe error, and an error
// from the probe made on entry, is returned immediately.
//
// Exists, RunChecksum and InvalidateWatermark are required (Wait returns an
// error if any is nil); a nil Logger defaults to slog.Default().
func Wait(ctx context.Context, cfg WaitConfig) (retErr error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Exists == nil || cfg.RunChecksum == nil || cfg.InvalidateWatermark == nil {
		return errors.New("sentinel.Wait: Exists, RunChecksum and InvalidateWatermark are required")
	}
	if sentinelExists, err := cfg.Exists(ctx); err != nil {
		return err
	} else if !sentinelExists {
		// Sentinel table does not exist, we can proceed with cutover.
		return nil
	}

	cfg.Logger.Warn("cutover deferred while sentinel table exists; will wait",
		"sentinel-table", TableName,
		"wait-limit", WaitLimit.String(),
	)

	// Spawn the caller's continuous verification and join it before cleanup.
	continuousCtx, cancelContinuous := context.WithCancel(ctx)
	continuousDone := make(chan struct{})
	var continuousErr error
	go func() {
		defer close(continuousDone)
		continuousErr = cfg.RunChecksum(continuousCtx)
	}()

	// RunChecksum already filters harmless sentinel cancellations to nil, so
	// any non-nil continuousErr is one it intentionally chose to propagate —
	// surface it as retErr whenever the parent ctx itself has not been
	// cancelled (parent cancellation is its own error path).
	defer func() {
		cancelContinuous()
		<-continuousDone
		if retErr == nil && continuousErr != nil && ctx.Err() == nil {
			retErr = fmt.Errorf("continuous checksum failed: %w", continuousErr)
		}
		// Apply the caller's resume policy after verification has stopped, even
		// when the parent context is canceled.
		if err := cfg.InvalidateWatermark(context.WithoutCancel(ctx)); err != nil {
			cfg.Logger.Error("failed to clear persisted checksum watermark after continuous checksum", "error", err)
			// Join rather than suppress, even when the continuous-checksum abort
			// already set retErr: a failed invalidation means a stale
			// checksum_watermark may remain on disk, letting a resume skip the
			// full re-verification this abort exists to force. The operator must
			// see both failures.
			retErr = errors.Join(retErr, fmt.Errorf("failed to clear persisted checksum watermark: %w", err))
		}
	}()

	timer := time.NewTimer(WaitLimit)
	defer timer.Stop() // Ensure timer is always stopped to prevent goroutine leak

	ticker := time.NewTicker(CheckInterval)
	defer ticker.Stop()
	// probeFailingSince is when the current run of transient probe failures
	// started; zero while the probe is succeeding.
	var probeFailingSince time.Time
	for {
		select {
		case <-ctx.Done():
			// Parent cancellation: return promptly rather than waiting for the
			// next CheckInterval tick or for RunChecksum to observe the cancel.
			// The deferred cleanup still stops the continuous goroutine and runs
			// InvalidateWatermark.
			return ctx.Err()
		case t := <-ticker.C:
			sentinelExists, err := cfg.Exists(ctx)
			if err != nil {
				if !isTransientProbeError(err) {
					return err
				}
				if probeFailingSince.IsZero() {
					probeFailingSince = t
					cfg.Logger.Warn("sentinel probe failed with a transient error; will keep polling",
						"error", err,
						"tolerance", ProbeErrorTolerance.String(),
					)
				}
				if t.Sub(probeFailingSince) >= ProbeErrorTolerance {
					return fmt.Errorf("sentinel probe kept failing for %s: %w", t.Sub(probeFailingSince).Round(time.Second), err)
				}
				continue
			}
			if !probeFailingSince.IsZero() {
				cfg.Logger.Info("sentinel probe recovered", "failing-for", t.Sub(probeFailingSince).Round(time.Second).String())
				probeFailingSince = time.Time{}
			}
			if !sentinelExists {
				// Sentinel table has been dropped, we can proceed with cutover.
				// The defer above still observes continuousErr — if a continuous
				// pass was mid-recopy and surfaces a real drift error, that
				// overrides this nil return.
				cfg.Logger.Info("sentinel table dropped", "time", t)
				return nil
			}
		case <-timer.C:
			return errors.New("timed out waiting for sentinel table to be dropped")
		case <-continuousDone:
			// Continuous goroutine exited before the sentinel was dropped.
			// If our parent ctx is cancelled, the goroutine just propagated
			// that cancellation — surface the parent's error directly.
			if err := ctx.Err(); err != nil {
				return err
			}
			// A non-nil error means continuous detected a real failure. Return
			// it as a regular failure so the caller can re-run and resume from
			// the existing checkpoint (the caller decides not to invalidate it).
			if continuousErr != nil {
				return fmt.Errorf("continuous checksum failed: %w", continuousErr)
			}
			return errors.New("continuous checksum exited unexpectedly")
		}
	}
}
