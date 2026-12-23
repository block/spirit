package datasync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/check"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/checksum"
	"github.com/block/spirit/pkg/concurrency"
	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/copier"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/host"
	"github.com/block/spirit/pkg/metrics"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/runtime"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"github.com/block/spirit/pkg/utils"
)

// syncCheckpointTableName is the table, created on the target, that
// records the source change-feed position so a restart can resume the
// continuous stream instead of re-copying. It always lives on the target
// because the source may be read-only (e.g. a Vitess replica).
const syncCheckpointTableName = "_spirit_sync_checkpoint"

// targetMetadataConns is what fitReadThreadsToPool keeps free on the target
// pool for the checkpoint and metadata queries.
const targetMetadataConns = 6

// shutdownFlushTimeout bounds the best-effort final flush on a clean shutdown,
// and shutdownCheckpointTimeout bounds the final checkpoint write (kept
// independent so a slow flush can't starve the checkpoint). A write the server
// has not answered by then is killed, which checkpoint.Table.Write bounds
// separately. Both are short so
// Ctrl-C / SIGTERM exits promptly even against a busy source whose change feed
// never fully catches up; unflushed changes are re-applied on the next run from
// the checkpoint.
const (
	shutdownFlushTimeout      = 10 * time.Second
	shutdownCheckpointTimeout = 10 * time.Second
)

// sourceInfo holds the single source's connection state.
type sourceInfo struct {
	db     *sql.DB
	config *mysql.Config
}

// Runner executes a Sync: an initial copy followed by continuous
// replication that runs until the context is cancelled.
type Runner struct {
	// Published before background work starts; external feeds read the signal
	// through TargetUnderLoad, which uses progMu.
	loadSignal                       throttler.Throttler
	monitorDB                        *sql.DB
	autoscale                        copier.AutoscaleConfig
	flushConcurrency, flushBatchSize int
	// buildAurora and auroraVCPUs are the instance probes setupThrottling runs.
	// NewRunner sets buildAurora to throttler.BuildAurora; a nil auroraVCPUs is
	// throttler.AuroraVCPUs (concurrency.Request.VCPUs). Tests replace them,
	// because CI has no Aurora to probe.
	buildAurora func(context.Context, throttler.AuroraSetup) (throttler.AuroraResult, error)
	auroraVCPUs func(context.Context, *sql.DB) (int, error)
	// sourceVCPUs reads a source's vCPU count when the readers read only the
	// sources; nil is concurrency.Request.SourceVCPUs' default. Tests replace it.
	sourceVCPUs func(context.Context, *sql.DB) (int, error)

	sourceUUID string // server owning file:position checkpoints
	sync       *Sync

	source sourceInfo
	target applier.Target
	// ownsTarget is true when the runner opened the target DB itself (from
	// TargetDSN) and is therefore responsible for closing it. When the
	// caller injected Sync.Target, it owns the DB's lifecycle.
	ownsTarget bool

	sourceTables []*table.TableInfo

	applier     applier.Applier
	replClient  change.Source
	copyChunker table.Chunker
	// copyRowsAtResume is the settled row count the chunker restored from the
	// checkpoint, excluded from this invocation's copy aggregate.
	copyRowsAtResume uint64
	copier           copier.Copier

	// resuming is set when a checkpoint was found on the target: the
	// initial copy is skipped and the change feed is opened from the
	// checkpointed position. It is atomic because it is also reported to API
	// callers as Progress().Resume, which they poll from their own goroutine
	// while setup is still writing it.
	resuming atomic.Bool

	// checksumResume is the verification state read from the checkpoint this
	// run resumed from: the zero value on a fresh sync, or when there is
	// nothing it may resume (see resumableChecksumCheckpoint). runChecksum
	// opens the checker at its watermark, in its phase. Set during setup,
	// before any goroutine that reads it starts. See checksum_checkpoint.go.
	checksumResume checksumCheckpoint
	// checksumState is the verification state the checkpoint records. While
	// checksumLive is set its watermark is replaced by the live checker's
	// progress. Both are guarded by checkpointMu.
	checksumState checksumCheckpoint
	checksumLive  bool
	// checkpointMu serializes checkpoint writes against checksum phase
	// changes, so a periodic write still in flight cannot land after a phase
	// change and record the phase before it.
	checkpointMu sync.Mutex
	// carriedFirstCleanPassAt is the clean pass a resumed continuous phase
	// carries from the run that achieved it. ChecksumStats reports it as the
	// run's own. Guarded by progMu.
	carriedFirstCleanPassAt time.Time

	status status.Tracker

	// lastCheckpoint is when the checkpoint was last persisted and the
	// change-feed position it saved, reported together on the ckpt row of the
	// status block (#329).
	lastCheckpoint status.LastCheckpoint

	logger *slog.Logger
	// metricsSink receives the copier's per-chunk metrics and the tracker's
	// phase transitions. It defaults to a NoopSink, so a caller that installs
	// nothing pays only for the discarded values.
	metricsSink metrics.Sink
	// lifecycle cancels the run context with a cause. recordFatal passes the
	// fatal error, which Run then returns (see status.AbortCause) in place of
	// the context.Canceled error the copy or any other phase observes.
	// Cancel, Close and the checksum-failure path pass a nil cause. Datasync
	// reports no status.WorkflowResult, so the evidence it records is unread.
	lifecycle runtime.Lifecycle
	// sourceDBConfig connects to the read-only source, with ForceKill disabled
	// (see Run). targetDBConfig connects to the writable target and keeps the
	// standard safe defaults.
	sourceDBConfig *dbconn.DBConfig
	targetDBConfig *dbconn.DBConfig

	// watchTaskWait blocks until the status + checkpoint goroutines started by
	// status.WatchTask have exited. Invoked from Close so a late checkpoint
	// write cannot land after teardown begins.
	watchTaskWait func()

	// fatalErr records a fatal source-side event (e.g. DDL on a synced
	// table) that should surface as the Run error rather than a clean
	// cancellation. Guarded by fatalMu. fatalOnce makes fatalError's
	// record-and-cancel side effects idempotent (the same once guard as
	// runtime.FatalGate, which migration and move use).
	fatalMu   sync.Mutex
	fatalErr  error
	fatalOnce sync.Once

	// progMu guards the progress-related fields (applier, copier, copyChunker,
	// replClient) that Run assigns during setup and
	// that the status.Task accessors (Progress/Status/DumpCheckpoint/Cancel)
	// read concurrently from a separate monitoring goroutine.
	progMu sync.RWMutex

	// locklessChecker is constructed in runContinuous (after the initial
	// copy and post-copy flush) and runs in a sibling goroutine until ctx
	// cancels. Programmatic callers can read FirstCleanPass / ChecksumStats
	// through accessors on Runner. nil before runContinuous.
	//
	// locklessReadyCh closes once the checker has been constructed (the
	// initial copy + post-copy flush have completed and runChecksum
	// has started). Callers can wait on ChecksumReady() to gate on
	// checker availability.
	//
	// firstCleanPassCh is the Runner-owned signal forwarded from the
	// checker's own FirstCleanPass channel. Owning a separate channel
	// keeps the FirstCleanPass accessor non-blocking — callers can grab it
	// before Run starts and select on it without deadlocking. It stays
	// open if the run exits without observing a clean pass.
	locklessChecker *checksum.LocklessChecker
	// initialChecksumStats is the checker's Stats when the initial
	// verification returned clean (initialChecksumDone).
	initialChecksumStats    checksum.LocklessCheckerStats
	initialChecksumDone     bool
	locklessReadyCh         chan struct{}
	firstCleanPassCh        chan struct{}
	locklessCheckerInitOnce sync.Once
	firstCleanPassInitOnce  sync.Once
}

var _ status.Task = (*Runner)(nil)

// NewRunner validates the Sync config and returns a Runner. The CLI
// supplies defaults via kong; programmatic callers get the same defaults
// applied here as a safety net.
func NewRunner(s *Sync) (*Runner, error) {
	config := *s
	s = &config // Defaults and derived concurrency belong to this runner.
	if err := s.Validate(); err != nil {
		return nil, err
	}
	s.Normalize()
	if s.Source != nil && s.Applier == nil {
		return nil, errors.New("Sync.Source requires Sync.Applier to also be set; the injected change.Source needs the same applier the copier uses")
	}
	if s.FlushInterval <= 0 {
		s.FlushInterval = change.DefaultFlushInterval
	}
	r := &Runner{
		sync:             s,
		logger:           slog.Default(),
		metricsSink:      &metrics.NoopSink{},
		locklessReadyCh:  make(chan struct{}),
		firstCleanPassCh: make(chan struct{}),
		buildAurora:      throttler.BuildAurora,
	}
	return r, nil
}

// replClientConfig is the built-in source feed's change-client config,
// including the load signal and flush shape setupThrottling derived.
func (r *Runner) replClientConfig() *change.ClientConfig {
	replConfig := change.NewClientDefaultConfig()
	replConfig.Logger = r.logger
	replConfig.CancelFunc = r.fatalError
	replConfig.DDLFilterSchema = r.source.config.DBName
	replConfig.DBConfig = r.sourceDBConfig
	replConfig.UnderLoad = r.TargetUnderLoad
	replConfig.FlushConcurrency, replConfig.BatchSize = r.flushConcurrency, r.flushBatchSize
	return replConfig
}

func (r *Runner) runCopy(ctx context.Context) error {
	defer runtime.RecordCopyCompleted(&r.status, r.copier, r.copyRowsAtResume)
	return r.status.DoContext(ctx, status.CopyRows, func() error {
		// A checkpoint that carries checksum state was written by a run that
		// had finished its copy: verification only starts once the copy has.
		// Re-copying the chunks around the copier watermark would race the
		// feed (a row read by the copier, then deleted by an event the feed
		// applies first, is inserted back) inside a range the resumed
		// verification skips as already verified. move skips a finished copy
		// for the same reason.
		if r.checksumResume.Phase != "" {
			r.logger.Info("Copy already complete; resuming verification", "checksum_phase", r.checksumResume.Phase)
		} else {
			r.logger.Info("Starting copy", "resuming", r.resuming.Load())
			if err := r.copier.Run(ctx); err != nil {
				return fmt.Errorf("copy failed: %w", err)
			}
		}
		if !r.resuming.Load() {
			if err := r.replClient.SetWatermarkOptimization(ctx, false); err != nil {
				return err
			}
		}
		// Drain the copy-phase backlog so every change observed so far is
		// applied before steady-state streaming.
		if err := r.replClient.Flush(ctx); err != nil {
			return fmt.Errorf("failed to flush after copy: %w", err)
		}
		return nil
	})
}

func (r *Runner) SetLogger(logger *slog.Logger) {
	r.logger = logger
}

// SetMetricsSink installs the destination for this run's metrics, including
// the workflow phase transitions reported by status.Tracker. It must be called
// before Run; a nil sink is ignored.
func (r *Runner) SetMetricsSink(sink metrics.Sink) {
	if sink == nil {
		return
	}
	r.metricsSink = sink
}

// Run performs the initial copy and then streams changes continuously
// until ctx is cancelled. A clean cancellation during the continuous phase
// returns nil; a cancellation during setup, the initial copy, or the
// secondary-index restore can return the wrapped context error. A fatal source
// event (e.g. DDL) returns an error.
func (r *Runner) Run(ctx context.Context) (retErr error) {
	// end returns the recorded fatal error, not the copy's context.Canceled,
	// when a fatal abort stopped the run.
	ctx, end := r.lifecycle.Begin(ctx)
	defer end(&retErr)
	r.status.SetMetricsSink(r.metricsSink, r.logger)
	r.status.Begin()
	r.logger.Info("Starting sync", "source_dsn", dbconn.RedactDSN(r.sync.SourceDSN))

	r.sourceDBConfig = dbconn.NewDBConfig()
	// Sync only ever reads the source data (copy SELECTs + the change feed).
	// It never writes the source's data, acquires no source locks, and
	// performs no cutover. With an injected change.Source it needs only SELECT
	// on the source schema (plus CREATE TEMPORARY TABLES for a table with an
	// ENUM or SET member reported with a '?', see
	// table.TableInfo.MisreportedEnumSetError); the built-in MySQL binlog client additionally
	// needs REPLICATION SLAVE/CLIENT (validated on Start) and RELOAD, because
	// it issues FLUSH BINARY LOGS to establish its start position. Disable the
	// one dbConfig behaviour that would otherwise demand more:
	//   - ForceKill needs CONNECTION_ADMIN/PROCESS + performance_schema, and
	//     is only used to break metadata locks during cutover — which sync
	//     never does.
	//
	// There used to be a second, RejectReadOnly=false, on the grounds that the
	// source is read-only by design (e.g. a Vitess replica). That
	// reasoned from the wrong axis: 1290/1792/1836 are raised by *writes*, not
	// by connecting to a read-only server, and everything sync sends the source
	// succeeds against a super_read_only MySQL — including the binlog client's
	// FLUSH BINARY LOGS. The option is gone from the driver, and its absence
	// costs sync nothing. If sync ever does write to its source, that is a bug,
	// and the rejection now surfaces it instead of hiding it.
	r.sourceDBConfig.ForceKill = false
	r.sync.ApplyTo(r.sourceDBConfig)

	// The target is written to (table creation, the copy/apply, the
	// checkpoint, and CREATE DATABASE on the admin connection), so it keeps the
	// standard safe defaults. It is also the side that actually benefits from
	// the driver's read-only rejection: if the target Aurora fails over and we
	// land on a demoted, now-read-only primary, those writes turn into
	// driver.ErrBadConn and the pool reconnects instead of silently erroring.
	// Only the relaxations the target genuinely shares with the source are
	// applied (no cutover here either, so ForceKill is left at its default but
	// never fires).
	r.targetDBConfig = dbconn.NewDBConfig()
	r.sync.ApplyTo(r.targetDBConfig)
	// A DSN's own requirePQTLS is enforced by the driver on its SQL
	// connections, but the binlog client takes its TLS config from
	// sourceDBConfig (and the target's other pools from targetDBConfig), so
	// carry it there before any connection or client is built.
	if dbconn.DSNRequiresPQTLS(r.sync.SourceDSN) {
		r.sourceDBConfig.RequirePQTLS = true
	}
	if dbconn.DSNRequiresPQTLS(r.sync.TargetDSN) {
		r.targetDBConfig.RequirePQTLS = true
	}

	// Open the source SQL connection. Even when the change feed is an
	// injected non-MySQL source, spirit still needs SQL access to the
	// source for SHOW FULL TABLES / SHOW CREATE TABLE and the initial-copy
	// SELECTs.
	cfg, err := mysql.ParseDSN(r.sync.SourceDSN)
	if err != nil {
		return fmt.Errorf("failed to parse source DSN: %w", err)
	}
	db, err := dbconn.New(r.sync.SourceDSN, r.sourceDBConfig)
	if err != nil {
		return fmt.Errorf("failed to connect to source: %w", err)
	}
	r.source = sourceInfo{db: db, config: cfg}

	// Resolve the single target. The target database is auto-created (if
	// missing) on both paths — the import's per-shard target databases are
	// not guaranteed to pre-exist on the destination cluster.
	if r.sync.Target != nil {
		r.target = *r.sync.Target
		// The injected target DB connects lazily, so ensure its database
		// exists before the first query (createTargetTables / checkpoint).
		if err := r.ensureTargetDatabase(ctx, r.target.Config); err != nil {
			return err
		}
	} else {
		tcfg, terr := mysql.ParseDSN(r.sync.TargetDSN)
		if terr != nil {
			return fmt.Errorf("failed to parse target DSN: %w", terr)
		}
		// Create the database before opening — a DSN-scoped open pings it.
		if err := r.ensureTargetDatabase(ctx, tcfg); err != nil {
			return err
		}
		tdb, terr := dbconn.New(r.sync.TargetDSN, r.targetDBConfig)
		if terr != nil {
			return fmt.Errorf("failed to connect to target: %w", terr)
		}
		r.target = applier.Target{KeyRange: "0", DB: tdb, Config: tcfg}
		r.ownsTarget = true
	}

	// Apply the budget to an injected target handle as well. Custom appliers
	// retain ownership of any additional connections they create.
	dbconn.SetPoolSize(r.target.DB, r.sync.MaxConnections)

	if err := dbconn.RequireDifferentDatabase(ctx, r.source.db, r.target.DB); err != nil {
		return err
	}
	if err := r.runChecks(ctx, check.PhasePreflight); err != nil {
		return err
	}

	if err := r.setup(ctx); err != nil {
		return err
	}
	if len(r.sourceTables) == 0 {
		r.logger.Info("No tables to sync; nothing to do")
		return nil
	}

	// Background routines: periodic flush keeps the target caught up; the
	// status goroutine logs progress.
	r.startBackgroundRoutines(ctx)

	// Copy phase — runs for both a fresh sync and a resume. On a fresh sync
	// the chunker starts at the beginning; on a resume it was opened at the
	// checkpointed watermark (startResume), so the copier continues from there
	// — and finishes immediately if the copy had already completed. The applier
	// copies with INSERT IGNORE, so re-copying the chunks straddling the
	// watermark is idempotent.
	if !r.resuming.Load() {
		// Watermark optimization ON during a fresh continuous copy: change
		// events for keys the copier has not reached yet (above the watermark)
		// are discarded, because the copier will copy those rows directly.
		//
		// CORRECTNESS CAVEAT:
		// keyAboveWatermark is only safe when the copier reads from a source
		// that reflects every change the change feed has already delivered.
		// That does NOT strictly hold anywhere (see "Above-watermark discard
		// vs. binlog visibility" in pkg/change/README.md): even on a
		// PRIMARY, binlog subscribers receive a transaction's events at the
		// binlog sync stage, before its engine commit makes the rows visible
		// — a window that semi-sync (AFTER_SYNC) and Aurora commit latency
		// stretch from sub-millisecond to hundreds of milliseconds or more.
		// On a lagging REPLICA it is worse: an update to an above-watermark
		// key can be observed on the change stream — and discarded — while
		// the copier's later read of that key on the replica still returns
		// the pre-update (stale) value, silently losing it. The safety net is
		// the post-copy lockless checksum, which repairs divergence only
		// after the fact, and isn't usable at all on the read-only import source yet
		// (it needs privileges that credential lacks). So this optimization
		// trades a small, environment-dependent divergence risk for initial
		// copy throughput; a replica source (e.g. the strata import) gets
		// only best-effort consistency. On resume we leave the optimization
		// OFF (startResume) so every change applies.
		if err := r.replClient.SetWatermarkOptimization(ctx, true); err != nil {
			return err
		}
	}
	if err := r.runCopy(ctx); err != nil {
		return err
	}

	// The initial copy is done. Restore any secondary indexes deferred during
	// table creation now, before the target is consumed by continuous sync.
	// Always called — it is a no-op when nothing was deferred and resume-safe;
	// see restoreSecondaryIndexes.
	if err := r.status.DoContext(ctx, status.RestoreSecondaryIndexes, func() error {
		return r.restoreSecondaryIndexes(ctx)
	}); err != nil {
		return fmt.Errorf("failed to restore secondary indexes: %w", err)
	}

	r.logger.Info("Copy complete; entering continuous sync")
	return r.status.DoContext(ctx, status.ApplyChangeset, func() error {
		return r.runContinuous(ctx)
	})
}

// runContinuous creates/maintains the target checkpoint and blocks until
// the context is cancelled, while the periodic flush (started in
// startBackgroundRoutines) keeps applying buffered changes. In parallel,
// the lockless checksum walks the data and
// surfaces a FirstCleanPass signal for callers that gate on
// "data is known consistent". On a clean cancellation it drains the final
// backlog and returns nil; on a fatal source event or a checksum failure
// it returns that error.
func (r *Runner) runContinuous(ctx context.Context) error {
	// The caller brackets this in ApplyChangeset (off CopyRows) so the status
	// goroutine logs the continuous phase. The checkpoint table and the
	// periodic checkpoint loop were already set up before the copy
	// (checkpointTbl().Create in startFresh/startResume, the loop in
	// startBackgroundRoutines), so a restart at any point — copy or
	// continuous — resumes from the last checkpoint.
	r.logger.Info("Continuous sync running; will run until cancelled")

	// Spawn the lockless checksum. It uses a separate chunker so
	// checkpoint state is unaffected. The change feed keeps applying via
	// the periodic-flush loop already running from startBackgroundRoutines;
	// the checker is purely an observer of the resulting source/target
	// convergence.
	checksumCtx, cancelChecksum := context.WithCancel(ctx)
	defer cancelChecksum()
	checksumDone := make(chan struct{})
	var checksumErr error
	go func() {
		defer close(checksumDone)
		checksumErr = r.runChecksum(checksumCtx)
	}()

	// Wait for either ctx cancellation (the normal shutdown path) or the
	// checksum exiting on its own (which means it failed — a clean run
	// never returns until ctx is cancelled).
	select {
	case <-ctx.Done():
		// Normal cancellation. Fall through; we still want the drain logic.
	case <-checksumDone:
		// Checksum exited before our parent ctx cancelled. If its return
		// value is non-nil, that's a real verifier failure that should
		// fail the sync. The defer above cancels our own derived ctx; we
		// also need to cancel the parent ctx so the drain doesn't sit
		// waiting on a healthy change feed.
		if checksumErr != nil && ctx.Err() == nil {
			r.logger.Error("lockless checksum failed; stopping sync", "error", checksumErr)
			// Trigger the drain + shutdown path with a context cancellation.
			r.lifecycle.Cancel(nil)
		}
	}

	// Make sure the checksum goroutine is fully shut down before we drain
	// & checkpoint, so its in-flight queries don't fight the final flush.
	cancelChecksum()
	<-checksumDone

	if ferr := r.fatal(); ferr != nil {
		r.logger.Error("Sync stopping due to fatal source event", "error", ferr)
		return ferr
	}

	r.logger.Info("Sync cancelled; draining final changes")
	r.replClient.StopPeriodicFlush()
	// Best-effort final flush, detached from the cancelled ctx with a short
	// bound so shutdown is prompt. Flush retries until the change feed catches
	// up to the source's *latest* position; against a busy source that never
	// converges, so without a tight cap shutdown would spin for the whole
	// budget (and a Ctrl-C / SIGTERM would feel hung). Whatever isn't flushed
	// here is re-applied on the next run from the checkpoint below.
	flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(ctx), shutdownFlushTimeout)
	defer cancelFlush()
	if err := r.replClient.Flush(flushCtx); err != nil {
		r.logger.Warn("Final flush failed; some recent changes may not have been applied", "error", err)
	}
	// Write the final checkpoint on its own independent budget. It records the
	// copier watermark + change-feed position that let a restart resume instead
	// of re-copying, so a slow or timed-out final flush above must not starve
	// it of a shared deadline.
	//
	// Join the periodic dumper first (it stops on the same canceled ctx), so a
	// periodic REPLACE still in flight cannot land after this one and roll the
	// row back to an older watermark and position.
	if ctx.Err() != nil && r.watchTaskWait != nil {
		r.watchTaskWait()
	}
	cpCtx, cancelCp := context.WithTimeout(context.WithoutCancel(ctx), shutdownCheckpointTimeout)
	defer cancelCp()
	if err := r.dumpCheckpoint(cpCtx); err != nil {
		r.logger.Warn("Final checkpoint write failed", "error", err)
	}
	r.logger.Info("Sync stopped", "total_time", r.status.TotalElapsed().Round(time.Second).String())
	// A real checksum failure outranks a clean nil — surface it so the
	// caller (and exit code) reflect the underlying problem rather than
	// just "ctx cancelled."
	if checksumErr != nil && !errors.Is(checksumErr, context.Canceled) {
		return fmt.Errorf("lockless checksum failed: %w", checksumErr)
	}
	return nil
}

// runChecksum builds a separate checksum chunker over the source tables,
// verifies them once with Run — which repairs what it finds, and is what fires
// FirstCleanPass — and then verifies continuously with RunContinuous until ctx
// is cancelled or a permanent failure surfaces. RunContinuous never repairs: a
// divergence it confirms after the first clean pass stops the sync with
// checksum.ErrPermanentDivergence. A resumed run continues whichever of the two
// the previous run had in progress, from its checkpointed watermark; one that
// resumes continuous verification skips Run and fires FirstCleanPass at once
// (see checksum_checkpoint.go). Sync always picks the lockless algorithm: it reads at
// READ COMMITTED with no table lock and no TrxPool, which is the only one that
// can run against a live system indefinitely. See pkg/checksum/lockless.go for
// the convergence model.
func (r *Runner) runChecksum(ctx context.Context) error {
	chunker, err := r.buildLocklessChunker()
	if err != nil {
		return fmt.Errorf("build lockless-checksum chunker: %w", err)
	}
	// A closure, because an unusable checkpointed watermark replaces the
	// chunker below.
	defer func() { utils.CloseAndLog(chunker) }()
	// On a resume, verification continues the pass the previous run had in
	// progress, from the prefix it had verified; the checker opens the chunker
	// there. Otherwise it starts at the beginning. See checksum_checkpoint.go
	// for why that prefix is still evidence.
	resume := r.checksumResume
	config := r.checksumConfig()
	config.Watermark = resume.Watermark
	if config.Watermark == "" {
		if err := chunker.Open(); err != nil {
			return fmt.Errorf("open lockless-checksum chunker: %w", err)
		}
	}

	// Restart the applier before the recopier touches it. The copier
	// stops the applier when the initial copy finishes (see buffered.go:
	// Stop closes chunkletBuffer), which leaves any later Apply call
	// panicking with "send on closed channel". Start is idempotent and
	// reinitializes the channels on a previously-stopped applier, so
	// calling it here is the cheapest way to keep the recopier path working.
	//
	// We pass context.WithoutCancel(ctx) to Start so the applier's
	// worker context is *not* tied to the parent: the recopier uses
	// context.WithoutCancel(ctx) between its DELETE and Apply to keep
	// that pair atomic, and if the applier workers exited on parent
	// cancel they would abandon the recopier's in-flight chunklet —
	// leaving the target with rows deleted but not yet rewritten. The
	// deferred Stop is the only thing that tears them down, and it
	// runs only after checker.Run has waited for all its workers
	// (recopier included) to finish, so the chunklet always lands.
	if err := r.applier.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("restart applier for lockless checksum: %w", err)
	}
	defer func() {
		if cerr := r.applier.Stop(); cerr != nil {
			r.logger.Warn("lockless checksum: applier stop failed", "error", cerr)
		}
	}()

	built, err := checksum.NewChecker([]*sql.DB{r.source.db}, chunker, []change.Source{r.replClient}, config)
	if err != nil && config.Watermark != "" {
		// A watermark the chunker cannot open (a table whose key changed, say)
		// costs a full verification, not the sync: start the repairing
		// verification from the beginning, and record that, so the next run
		// does not fail on the same watermark.
		r.logger.Warn("lockless checksum: cannot open the checkpointed watermark; verifying from the beginning", "error", err)
		utils.CloseAndLog(chunker)
		resume = checksumCheckpoint{}
		r.setChecksumState(ctx, checksumCheckpoint{Phase: checksumPhaseInitial}, false)
		if chunker, err = r.buildLocklessChunker(); err != nil {
			return fmt.Errorf("build lockless-checksum chunker: %w", err)
		}
		if err := chunker.Open(); err != nil {
			return fmt.Errorf("open lockless-checksum chunker: %w", err)
		}
		config.Watermark = ""
		built, err = checksum.NewChecker([]*sql.DB{r.source.db}, chunker, []change.Source{r.replClient}, config)
	}
	if err != nil {
		return fmt.Errorf("construct lockless checker: %w", err)
	}
	// Lockless decides the concrete type, so this cannot fail. Sync reads the
	// lockless-only accessors (Stats, FirstCleanPass), which are not part of
	// the Checker interface.
	checker := built.(*checksum.LocklessChecker)

	// Publish the checker so accessors (FirstCleanPass,
	// ChecksumStats) can observe state from other goroutines. Close
	// locklessReadyCh exactly once, so callers can block on it.
	phase := resume.Phase
	if phase == "" {
		phase = checksumPhaseInitial
	}
	r.progMu.Lock()
	r.locklessChecker = checker
	if phase == checksumPhaseContinuous {
		r.carriedFirstCleanPassAt = resume.FirstCleanPassAt
	}
	r.progMu.Unlock()
	r.locklessCheckerInitOnce.Do(func() { close(r.locklessReadyCh) })
	// From here the checkpoint records the checker's progress in this phase.
	r.checkpointMu.Lock()
	r.checksumState = checksumCheckpoint{Phase: phase, FirstCleanPassAt: resume.FirstCleanPassAt}
	r.checksumLive = true
	r.checkpointMu.Unlock()

	// Forward the checker's first-clean-pass signal to the Runner-owned
	// channel that the FirstCleanPass accessor returns. This decouples
	// the accessor (which must be non-blocking and safe to call before
	// Run) from the checker's lifecycle.
	go func() {
		select {
		case <-checker.FirstCleanPass():
			r.firstCleanPassInitOnce.Do(func() { close(r.firstCleanPassCh) })
		case <-ctx.Done():
			// Run exited before a clean pass was observed. Leave the
			// channel open — callers should see Run's return error.
		}
	}()

	if phase == checksumPhaseContinuous {
		// A pass was clean in an earlier run and nothing has diverged since:
		// skip the repairing Run and continue the continuous pass. The
		// clean pass it carries is this run's clean pass too.
		r.firstCleanPassInitOnce.Do(func() { close(r.firstCleanPassCh) })
		r.logger.Info("lockless checksum: resuming continuous verification; the earlier clean pass still holds",
			"first_clean_pass_at", resume.FirstCleanPassAt, "at_watermark", resume.Watermark != "")
	} else {
		if resume.Watermark != "" {
			r.logger.Info("lockless checksum: resuming the initial verification at the checkpointed watermark")
		}
		// Initial verification repairs; it returns once a pass is clean.
		if err := checker.Run(ctx); err != nil {
			return err
		}
		// RunContinuous resets the per-run counters, so keep the initial
		// verification's.
		stats := checker.Stats()
		r.progMu.Lock()
		r.initialChecksumStats = stats
		r.initialChecksumDone = true
		r.progMu.Unlock()
		cleanAt := stats.FirstCleanPassAt
		if cleanAt.IsZero() {
			cleanAt = time.Now()
		}
		// Record the clean pass before continuous verification starts, so a
		// restart from here resumes continuous verification rather than
		// repeating this one. If the write fails, the last checkpoint resumes
		// the initial verification at its watermark, which is safe.
		r.setChecksumState(ctx, checksumCheckpoint{Phase: checksumPhaseContinuous, FirstCleanPassAt: cleanAt}, true)
	}
	// Continuous verification: passes keep running until ctx is cancelled.
	// RunContinuous reports a cancellation as nil; any other error is real.
	err = checker.RunContinuous(ctx)
	if errors.Is(err, checksum.ErrPermanentDivergence) {
		// Nothing repairs in continuous verification, so the next run must
		// repair from the beginning: record the initial phase with no
		// watermark, and drop the carried clean pass. If the write fails, the
		// last checkpoint resumes the continuous pass below the range that
		// diverged, which finds it again.
		r.progMu.Lock()
		r.carriedFirstCleanPassAt = time.Time{}
		r.progMu.Unlock()
		r.setChecksumState(ctx, checksumCheckpoint{Phase: checksumPhaseInitial}, false)
	}
	return err
}

// buildLocklessChunker constructs a multi-chunker covering every source
// table. Unlike the copy chunker, this one isn't wired into the change
// feed (the checker doesn't need watermark filtering — every event has
// already been applied by the live replication path before the checker
// reads each chunk).
func (r *Runner) buildLocklessChunker() (table.Chunker, error) {
	chunkers := make([]table.Chunker, 0, len(r.sourceTables))
	for _, tbl := range r.sourceTables {
		cc, err := table.NewChunker(tbl, table.ChunkerConfig{
			Logger: r.logger,
		})
		if err != nil {
			return nil, fmt.Errorf("new lockless-checksum chunker for %s: %w", tbl.TableName, err)
		}
		chunkers = append(chunkers, cc)
	}
	return table.NewMultiChunker(chunkers...), nil
}

// FirstCleanPass returns a channel that is closed the first time the
// lockless checksum completes a clean pass — i.e. every chunk was
// READ-verified equal (on its initial read or via retry) and no chunk
// needed a recopy. A pass that repaired chunks via recopy does not
// qualify; the repaired ranges are re-verified by the following pass
// before the signal can fire. Programmatic callers that gate on "data
// is known consistent" (e.g. the import feature) should block on this
// channel.
//
// A run that resumed after a clean pass closes it at once, on the earlier
// run's pass. A run that resumed the initial verification can close it on a
// pass that compared only the rows above the checkpointed watermark
// (PassSummary.Resumed); the rows below were verified by the earlier run.
//
// The accessor is non-blocking: it returns immediately with a channel
// the caller can wait on. The Runner-owned channel is closed by an
// internal goroutine once the checker fires its own FirstCleanPass —
// so it's safe to call before Run, after Run, or from a watchdog.
func (r *Runner) FirstCleanPass() <-chan struct{} {
	return r.firstCleanPassCh
}

// ChecksumReady returns a channel that is closed once the lockless
// checker has been constructed — that is, when the initial copy and the
// post-copy flush have completed and runChecksum has started.
func (r *Runner) ChecksumReady() <-chan struct{} {
	return r.locklessReadyCh
}

// checksumConfig is the lockless checker's configuration, separate from the
// run so its policy can be pinned without a live source and target.
func (r *Runner) checksumConfig() *checksum.CheckerConfig {
	return &checksum.CheckerConfig{
		Lockless: true,
		// TargetDB is what makes this the cross-server case: the factory builds
		// a repair path that reads the source and writes the target, rather than
		// the single-server one that does both on one connection.
		TargetDB: r.target.DB,
		DBConfig: r.targetDBConfig,
		// Run repairs through it; RunContinuous does not.
		Applier: r.applier,
		// The flush loop started in startBackgroundRoutines runs for the whole
		// process at the configured interval; a verification pass must not stop
		// it on its way out.
		ExternalFlushLoop: true,
		Concurrency:       r.sync.Threads,
		Throttler:         r.currentLoadSignal(),
		MetricsSink:       r.metricsSink,
		Autoscale:         checksum.AutoscaleConfig{Enabled: r.autoscale.Enabled, MaxThreads: r.autoscale.MaxReadThreads},
		// A retry waits for the feed to flush, capped at two of *this* feed's
		// intervals: the default cap assumes the default interval, and a
		// longer --flush-interval would expire it before a flush could land.
		RetryFlushWait: 2 * r.sync.FlushInterval,
		Logger:         r.logger,
	}
}

// InitialChecksumStats returns the statistics of the initial verification,
// the one that repairs, once it has completed; ok is false before then.
// ChecksumStats reports the run in progress, and continuous verification
// starts its counters from zero. On a run that resumed the initial
// verification at a checkpointed watermark, its passes include the one that
// compared only the rows above it (PassSummary.Resumed).
func (r *Runner) InitialChecksumStats() (stats checksum.LocklessCheckerStats, ok bool) {
	r.progMu.RLock()
	defer r.progMu.RUnlock()
	return r.initialChecksumStats, r.initialChecksumDone
}

// ChecksumStats returns a point-in-time snapshot of lockless-checksum
// counters. Returns the zero value when the checker has not yet been
// constructed (initial copy still running).
func (r *Runner) ChecksumStats() checksum.LocklessCheckerStats {
	r.progMu.RLock()
	defer r.progMu.RUnlock()
	if r.locklessChecker == nil {
		return checksum.LocklessCheckerStats{}
	}
	stats := r.locklessChecker.Stats()
	// A resumed continuous phase carries the clean pass an earlier run
	// achieved. The checker's own is later, if it has one yet.
	if !r.carriedFirstCleanPassAt.IsZero() {
		stats.FirstCleanPassAt = r.carriedFirstCleanPassAt
	}
	return stats
}

// setup discovers the source tables, builds the applier and change
// source, and prepares either a fresh copy or a checkpoint resume.
//
// Sync runs the pkg/check checks registered for check.Sync: the preflight
// ones from Run, once both connections are open, and the post-setup ones
// here, once the tables are known and before sync creates, drops or writes
// any target table, including the --force wipe. --force does not bypass
// them. They also run when the source has no base tables, so a target event
// is refused on every start. See runChecks for what each needs.
//
// Sync runs no source privileges check: it needs only SELECT on the source
// (plus CREATE TEMPORARY TABLES for a table with an ENUM or SET member
// reported with a '?'), and the change source validates any feed-specific
// requirements itself (the MySQL binlog client checks REPLICATION privileges
// on Start; a VStream authenticates over gRPC). A table without a primary key
// surfaces a clear error from getTables (SetInfo). Source views, triggers,
// routines and events are only logged (unsynced_source_objects).
func (r *Runner) setup(ctx context.Context) error {
	r.logger.Info("Fetching source table list")
	tables, err := r.getTables(ctx)
	if err != nil {
		return err
	}
	r.sourceTables = tables
	// Before sync creates, drops or writes any target table, including the
	// --force wipe below. --force does not bypass it: the wipe drops the
	// sync's target tables (and with them their triggers) only when the
	// target cannot resume, and it never drops events.
	if err := r.runChecks(ctx, check.PhasePostSetup); err != nil {
		return err
	}
	if len(r.sourceTables) == 0 {
		return nil
	}

	if err := r.setupThrottling(ctx); err != nil {
		return err
	}
	r.fitReadThreadsToPool()

	r.logger.Info("Creating applier")
	appl, err := r.createApplier()
	if err != nil {
		return err
	}
	// Published under progMu because Status() reads it from the monitoring
	// goroutine to render the applier row.
	r.progMu.Lock()
	r.applier = appl
	if r.autoscale.Enabled {
		if a, ok := appl.(*applier.MySQLApplier); ok {
			a.SetInitialWriteWorkers(r.autoscale.StartThreads)
		}
	}
	r.progMu.Unlock()

	// File:position coordinates belong to the MySQL server that wrote them.
	// An injected change source owns its own identity and position semantics.
	if r.sync.Source == nil {
		if err := r.source.db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&r.sourceUUID); err != nil {
			return fmt.Errorf("failed to read @@server_uuid from the source: %w", err)
		}
	}
	if r.sync.Force {
		if err := r.forceFreshTarget(ctx); err != nil {
			return err
		}
	}

	// Read any checkpoint before wiring the change source: the saved position's
	// encoding decides which built-in client a resumed sync gets (see
	// change.NewAutoClient), so the read has to come first.
	watermark, checksumWatermark, rawPos, hasCheckpoint, err := r.readCheckpoint(ctx)
	if err != nil {
		return err
	}

	pos := rawPos
	if hasCheckpoint {
		// An entirely empty first checkpoint is safe: the copier restarts from
		// the beginning and the feed starts before it. Once copy progress exists,
		// an empty stream position would leave a gap and must fail closed.
		if watermark != "" || rawPos != "" {
			pos, err = r.resolveResumePosition(rawPos)
			if err != nil {
				return err
			}
		}
	}

	// Wire the change source: injected (e.g. VStream),
	// or a built-in MySQL client constructed from the source DSN. The built-in
	// client's coordinate scheme (GTID vs binlog file+position) is selected
	// automatically: a resumed sync stays in the scheme its checkpointed
	// position was written in, and a fresh one uses GTIDs whenever the source
	// has them enabled. Sync replicates a whole schema, so the DDL filter is
	// by schema only.
	if r.sync.Source != nil {
		r.setReplClient(r.sync.Source)
	} else {
		client, err := change.NewAutoClient(ctx, r.source.db, r.source.config.Addr, r.source.config.User, r.source.config.Passwd, r.applier, r.replClientConfig(), pos)
		if err != nil {
			return err
		}
		r.setReplClient(client)
	}

	// If a checkpoint exists on the target, resume: open the copier chunker at
	// the saved watermark (continuing a partial copy) and open the change feed
	// at the saved position — skipping the target-empty check. So a restarted
	// sync resumes its partial copy instead of starting over.
	if hasCheckpoint {
		r.resuming.Store(true)
		r.checksumResume = r.resumableChecksumCheckpoint(checksumWatermark, pos)
		r.checkpointMu.Lock()
		r.checksumState = r.checksumResume
		r.checkpointMu.Unlock()
		r.logger.Info("Found checkpoint on target; resuming", "position", pos,
			"checksum_phase", r.checksumResume.Phase, "checksum_at_watermark", r.checksumResume.Watermark != "")
		return r.startResume(ctx, watermark, pos)
	}

	// Fresh sync: the target tables must be empty so the copy can't clobber
	// or duplicate existing data.
	if err := r.checkTargetEmpty(ctx); err != nil {
		return err
	}
	return r.startFresh(ctx)
}

// setupThrottling builds the target's Aurora load throttlers — the same
// commit-latency and threads throttlers migration builds on its source — and
// publishes them as the load signal. It runs whether or not autoscaling is
// enabled: the copy pauses on an overloaded target and the change feed narrows
// its flush either way. Autoscaling then reads the same probe result, so the
// signal it scales against is the one throttling the sync.
func (r *Runner) setupThrottling(ctx context.Context) error {
	// Only the single target we monitor may be throttled or scaled. A
	// custom/sharded applier could write elsewhere, where this signal would
	// offer no protection and would pause the sync for unrelated load.
	if injected := r.sync.Applier; injected != nil {
		a, ok := injected.(*applier.MySQLApplier)
		if !ok || len(a.GetTargets()) != 1 || a.GetTargets()[0].DB != r.target.DB {
			r.logger.Info("sync Aurora throttling and autoscaling disabled: injected applier must use the monitored single target")
			return nil
		}
	}
	if r.target.Config == nil {
		r.logger.Info("sync Aurora throttling and autoscaling disabled: target connection config unavailable")
		return nil
	}
	result, err := r.buildAurora(ctx, throttler.AuroraSetup{
		Source:                 r.target.DB,
		OpenMonitor:            dbconn.MonitorOpener(r.target.Config.FormatDSN(), r.targetDBConfig, "sync target monitor"),
		CommitLatencyThreshold: r.sync.MaxCommitLatency,
		Logger:                 r.logger,
	})
	if err != nil {
		return err
	}
	return r.applyAuroraResult(ctx, result)
}

// applyAuroraResult publishes the target's load signal and then sizes
// autoscaling from the same result. It takes ownership of the result's
// throttlers and monitor pool, including on failure.
func (r *Runner) applyAuroraResult(ctx context.Context, result throttler.AuroraResult) error {
	if err := r.openLoadSignal(ctx, result); err != nil {
		return err
	}
	return r.setupAutoscaling(ctx, result)
}

// openLoadSignal takes ownership of the new monitor, including on failure.
func (r *Runner) openLoadSignal(ctx context.Context, result throttler.AuroraResult) error {
	if len(result.Throttlers) == 0 {
		return nil
	}
	signal := throttler.NewMultiThrottler(result.Throttlers...)
	if err := signal.Open(ctx); err != nil {
		_ = result.Close()
		return err
	}
	r.progMu.Lock()
	r.loadSignal = signal
	r.progMu.Unlock()
	r.monitorDB = result.MonitorDB
	return nil
}

// setupAutoscaling derives thread counts from the target when autoscaling is
// enabled and the target provides a load signal (concurrency.Engage). result is
// the probe that built that signal.
func (r *Runner) setupAutoscaling(ctx context.Context, result throttler.AuroraResult) error {
	// The throttler watches the target and the copy readers read the source,
	// so the readers scale on the applier queue alone, and are bounded by the
	// source rather than the target, unless both are on one server (or either
	// endpoint is unknown).
	independentReads := host.Disjoint([]*mysql.Config{r.source.config}, []*mysql.Config{r.target.Config})
	req := concurrency.Request{
		Targets:     []concurrency.Target{{DB: r.target.DB, Aurora: result}},
		VCPUs:       r.auroraVCPUs,
		SourceVCPUs: r.sourceVCPUs,
		Logger:      r.logger,
	}
	if independentReads {
		req.ReadSources = []concurrency.Source{{DB: r.source.db}}
	}
	plan, err := concurrency.Engage(ctx, &r.sync.Common, req)
	if err != nil || (!plan.Engaged && !plan.SmallInstance) {
		return err
	}
	// Small-instance mode sets only the flush shape: plan.Copier() is zero.
	r.autoscale = plan.Copier()
	r.autoscale.IndependentReads = independentReads
	r.flushConcurrency, r.flushBatchSize = plan.FlushConcurrency, plan.FlushBatchSize
	return nil
}

// fitReadThreadsToPool fits the read bounds to the target pool with
// dbconn.ReadBoundsForPool, as migration and move do. Verification reads share
// that pool with the change-feed flush, the checkpoint and metadata queries,
// and the repairs, which write at the applier's starting count
// (--write-threads). The copy runs before verification and reads the source,
// so its write workers are not reserved: like migration and move, a write
// ceiling above the pool waits for connections.
func (r *Runner) fitReadThreadsToPool() {
	flush := r.flushConcurrency
	if flush <= 0 {
		flush = change.DefaultFlushConcurrency
	}
	reserve := flush + targetMetadataConns + r.sync.WriteThreads
	ceiling := r.sync.Threads
	if r.autoscale.Enabled {
		ceiling = max(ceiling, r.autoscale.MaxReadThreads)
	}
	start, fitCeiling := dbconn.ReadBoundsForPool(r.sync.Threads, ceiling, r.sync.MaxConnections, reserve, 1)
	if start != r.sync.Threads || fitCeiling != ceiling {
		r.logger.Info("fitting read threads to the target connection pool",
			"threads", r.sync.Threads, "capped_threads", start,
			"read_ceiling", ceiling, "capped_read_ceiling", fitCeiling,
			"max_connections", r.sync.MaxConnections, "reserved", reserve)
	}
	r.sync.Threads = start
	if r.autoscale.Enabled {
		r.autoscale.MaxReadThreads = fitCeiling
	}
}

func (r *Runner) currentLoadSignal() throttler.Throttler {
	r.progMu.RLock()
	defer r.progMu.RUnlock()
	if r.loadSignal == nil {
		return &throttler.Noop{}
	}
	return r.loadSignal
}

// TargetUnderLoad is safe before and during Run. Injected change sources can
// use it as their ClientConfig.UnderLoad callback, matching the built-in feed's
// adaptive flush control. Synchronous replication writes do not use the
// applier worker queue, so resizing that queue alone cannot control flushes.
func (r *Runner) TargetUnderLoad() bool {
	return throttler.GradualOnly(r.currentLoadSignal()).IsThrottled()
}

// getTables discovers the base tables in the source schema. Sync operates on
// a whole schema at a time. Each table's metadata is populated via SetInfo.
//
// Views are not synced (the unsynced_source_objects check logs them). SHOW
// TABLES lists them too, and a view has no primary key, so without the filter
// a view failed the sync with "no primary key found". table.ListBaseTables
// skips them, and any other type that is not a base table.
func (r *Runner) getTables(ctx context.Context) (tables []*table.TableInfo, err error) {
	tableNames, err := table.ListBaseTables(ctx, r.source.db)
	if err != nil {
		return nil, err
	}

	tables = make([]*table.TableInfo, 0)
	for _, tableName := range tableNames {
		// Skip the checkpoint table in case the source and target schemas
		// coincide (e.g. local testing).
		if tableName == syncCheckpointTableName {
			continue
		}
		ti := table.NewTableInfo(r.source.db, r.source.config.DBName, tableName)
		ti.Host = r.source.config.Addr
		// Sync needs no write privilege on the source, so skip the ANALYZE
		// TABLE (it needs INSERT + a writable server); the row estimate comes
		// from information_schema instead. SetInfo may still create a
		// temporary table, for an ENUM or SET member reported with a '?'.
		ti.DisableAnalyze = true
		if err := ti.SetInfo(ctx); err != nil {
			return nil, err
		}
		tables = append(tables, ti)
	}
	return tables, nil
}

// runChecks runs the pkg/check checks registered for check.Sync and phase.
// The configuration check is about the source's binary log, so it is skipped
// when an injected change.Source reads the changes instead.
func (r *Runner) runChecks(ctx context.Context, phase check.Phase) error {
	return check.RunChecks(ctx, r.checkResources(), r.logger, phase, r.checkExclusions()...)
}

// checkExclusions names the checks registered for check.Sync that this sync
// does not run.
func (r *Runner) checkExclusions() []string {
	if r.sync.Source != nil {
		return []string{check.ConfigurationCheckName}
	}
	return nil
}

// checkResources describes the sync to pkg/check: one source, one target.
func (r *Runner) checkResources() check.Resources {
	return check.Resources{
		Runtime: check.Sync,
		Sources: []check.Endpoint{{
			DB:     r.source.db,
			Config: r.source.config,
			Tables: r.sourceTables,
		}},
		Targets:         []applier.Target{r.target},
		SourceTables:    r.sourceTables,
		CheckpointTable: syncCheckpointTableName,
	}
}

// checkTargetEmpty verifies that, for a fresh sync, none of the source
// tables already exist with data on the target. A table that does not yet
// exist is fine (startFresh will create it). Uses only SELECT on the
// target.
func (r *Runner) checkTargetEmpty(ctx context.Context) error {
	for _, t := range r.sourceTables {
		var dummy int
		err := r.target.DB.QueryRowContext(ctx,
			fmt.Sprintf("SELECT 1 FROM %s.%s LIMIT 1", sqlescape.EscapeIdentifier(r.target.Config.DBName), sqlescape.EscapeIdentifier(t.TableName))).Scan(&dummy)
		if errors.Is(err, sql.ErrNoRows) {
			continue // table exists but is empty
		}
		if err != nil {
			// A missing target table is expected on a fresh sync.
			if myErr, ok := errors.AsType[*mysql.MySQLError](err); ok && myErr.Number == parsermysql.ErrNoSuchTable {
				continue
			}
			return fmt.Errorf("failed to check whether target table %q is empty: %w", t.TableName, err)
		}
		return fmt.Errorf("target table %q already exists and is not empty; sync requires an empty target (drop it, or start from a checkpoint)", t.TableName)
	}
	return nil
}

// createApplier returns the caller-injected applier, or constructs a
// single-target MySQLApplier for the target. The applier is not started
// here — the copier starts its async workers for the initial copy and
// stops them when it finishes; the subscription flush path uses the
// applier's synchronous UpsertRows/DeleteKeys, which do not require the
// workers, for steady-state streaming.
func (r *Runner) createApplier() (applier.Applier, error) {
	if r.sync.Applier != nil {
		r.logger.Info("Using caller-provided applier")
		return r.sync.Applier, nil
	}
	appl, err := applier.New([]applier.Target{r.target}, &applier.ApplierConfig{
		DBConfig:    r.targetDBConfig,
		Logger:      r.logger,
		Threads:     r.sync.WriteThreads,
		MetricsSink: r.metricsSink,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create applier: %w", err)
	}
	return appl, nil
}

// ensureTargetDatabase creates the target database if it does not already
// exist, by connecting to the target server (from the target's config)
// without selecting a database. Used on both the injected-Target and
// TargetDSN paths — the import's per-shard target databases are not
// guaranteed to pre-exist on the destination cluster.
func (r *Runner) ensureTargetDatabase(ctx context.Context, cfg *mysql.Config) error {
	if cfg == nil {
		return errors.New("target config is nil; cannot ensure target database")
	}
	if cfg.DBName == "" {
		return errors.New("target must include a database name")
	}
	adminCfg := cfg.Clone()
	adminCfg.DBName = ""
	adminDB, err := dbconn.New(adminCfg.FormatDSN(), r.targetDBConfig)
	if err != nil {
		return fmt.Errorf("failed to connect to target server to ensure database: %w", err)
	}
	defer utils.CloseAndLog(adminDB)
	if err := dbconn.Exec(ctx, adminDB, "CREATE DATABASE IF NOT EXISTS %n", cfg.DBName); err != nil {
		return fmt.Errorf("failed to create target database %q: %w", cfg.DBName, err)
	}
	r.logger.Info("ensured target database exists", "database", cfg.DBName)
	return nil
}

// forceFreshTarget implements --force: when the target cannot resume, wipe the
// sync-owned objects — the target copies of the source tables plus the sync
// checkpoint table — so the run starts fresh instead of tripping the
// fresh-sync target-empty guard. A resumable target (checkpoint with a copier
// watermark) is kept untouched and resumes as normal.
//
// The wipe is deliberately per-object, mirroring move's wipeTargets, never
// DROP DATABASE: sync's own fresh-run model tolerates a target database shared
// with unrelated tables (checkTargetEmpty only ever validates tables named
// after source tables), so --force must not destroy tables the sync never
// owned. Dropping the checkpoint table erases the resume signal, so the
// subsequent readCheckpoint sees a fresh target.
func (r *Runner) forceFreshTarget(ctx context.Context) error {
	resumable, err := r.hasResumableCheckpoint(ctx)
	if err != nil {
		return err
	}
	if resumable {
		r.logger.Info("force set, but a resumable checkpoint exists; keeping target and resuming", "database", r.target.Config.DBName)
		return nil
	}
	r.logger.Warn("force set and no resumable checkpoint; dropping the sync's target tables for a fresh start",
		"database", r.target.Config.DBName)
	for _, t := range r.sourceTables {
		if err := dbconn.Exec(ctx, r.target.DB, "DROP TABLE IF EXISTS %n.%n", r.target.Config.DBName, t.TableName); err != nil {
			return fmt.Errorf("force: failed to drop target table %q: %w", t.TableName, err)
		}
	}
	if err := r.checkpointTbl().Drop(ctx); err != nil {
		return fmt.Errorf("force: failed to drop checkpoint table: %w", err)
	}
	return nil
}

// hasResumableCheckpoint reports whether the target holds a sync checkpoint
// that can be resumed from (a row carrying a copier watermark). Used by
// --force to decide between resuming and wiping the sync-owned tables for a
// fresh start.
func (r *Runner) hasResumableCheckpoint(ctx context.Context) (bool, error) {
	tbl := r.checkpointTbl()
	exists, err := tbl.Exists(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to check for checkpoint table: %w", err)
	}
	if !exists {
		return false, nil
	}
	rec, err := tbl.ReadLatest(ctx)
	// No row, or a checkpoint we can't read with this version's schema, both
	// mean "nothing resumable here" — so --force is free to drop and start
	// fresh. A transient read error still propagates: we must not nuke a target
	// just because the checkpoint was briefly unreadable.
	if errors.Is(err, checkpoint.ErrNotFound) || checkpoint.IsIncompatible(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read checkpoint: %w", err)
	}
	if rec.CopierWatermark == "" {
		return false, nil
	}
	if aerr := r.checkCheckpointAge(rec); aerr != nil {
		r.logger.Warn("force: checkpoint is too old to resume; treating as non-resumable", "reason", aerr)
		return false, nil
	}
	// A checkpoint whose position resume would refuse — recorded on a
	// different source server, or lacking the identity needed to verify it —
	// is not resumable either: --force should wipe and start fresh rather
	// than resume into the same hard error.
	if _, perr := r.resolveResumePosition(rec.Position); perr != nil {
		r.logger.Warn("force: checkpoint exists but cannot be resumed against this source; treating as non-resumable", "reason", perr)
		return false, nil
	}
	return true, nil
}

// createTargetTables creates each source table on the target using the
// source's SHOW CREATE TABLE. Tables that already exist are not recreated: on a
// fresh sync checkTargetEmpty has confirmed they are empty, and on a resume
// they were created by a previous run. They are still verified against the
// source first — see verifyExistingTargetTable.
//
// When DeferSecondaryIndexes is set, the regular secondary indexes are
// stripped from the CREATE so the bulk copy loads an index-free table; they
// are rebuilt by restoreSecondaryIndexes after the copy. See that function for
// the resume-safety rationale.
//
// This is MySQL→MySQL schema replication; a future heterogeneous target
// (e.g. Postgres) would translate or pre-create the schema instead.
//
// The DDL runs with a relaxed sql_mode. The source's SHOW CREATE TABLE can
// carry legacy column definitions — most commonly a TIMESTAMP/DATETIME with a
// zero-date default ('0000-00-00 00:00:00') — that the target's strict
// sql_mode (TRADITIONAL: NO_ZERO_DATE/NO_ZERO_IN_DATE/STRICT_*) rejects with
// "Invalid default value" (error 1067). We recreate the tables exactly as the
// source defines them, so we clear sql_mode for the CREATE statements. The DDL
// runs on a single dedicated connection so the SET SESSION applies to it, and
// we restore the mode before returning that connection to the pool (data
// writes keep the strict mode).
func (r *Runner) createTargetTables(ctx context.Context) error {
	conn, err := r.target.DB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("failed to acquire target connection for DDL: %w", err)
	}
	defer utils.CloseAndLog(conn)

	var prevSQLMode string
	if err := conn.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&prevSQLMode); err != nil {
		return fmt.Errorf("failed to read target sql_mode: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION sql_mode = ''"); err != nil {
		return fmt.Errorf("failed to relax sql_mode for table creation: %w", err)
	}
	defer func() {
		// Restore before the connection returns to the pool so data writes
		// aren't silently relaxed.
		if _, err := conn.ExecContext(ctx, "SET SESSION sql_mode = ?", prevSQLMode); err != nil {
			r.logger.Warn("failed to restore sql_mode after table creation", "error", err)
		}
	}()

	for _, t := range r.sourceTables {
		var name, createStmt string
		row := r.source.db.QueryRowContext(ctx, "SHOW CREATE TABLE "+t.QuotedTableName)
		if err := row.Scan(&name, &createStmt); err != nil {
			return fmt.Errorf("failed to read CREATE TABLE for source %s: %w", t.TableName, err)
		}
		var exists int
		err := conn.QueryRowContext(ctx,
			"SELECT 1 FROM information_schema.TABLES WHERE table_schema = ? AND table_name = ?",
			r.target.Config.DBName, t.TableName).Scan(&exists)
		if err == nil {
			// The table is already there. Verify it still matches the source
			// before we copy into it — an unconditional skip here is what makes
			// a source DDL between attempts silently lossy (issue #1165).
			var targetName, targetCreateStmt string
			targetRow := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+t.QuotedTableName)
			if err := targetRow.Scan(&targetName, &targetCreateStmt); err != nil {
				return fmt.Errorf("failed to read CREATE TABLE for target %s: %w", t.TableName, err)
			}
			if err := r.verifyExistingTargetTable(t.TableName, createStmt, targetCreateStmt); err != nil {
				return err
			}
			// verifyExistingTargetTable compares reported definitions, which
			// cannot tell a misreported ENUM or SET member from a '?'
			// (see the table_compatibility check in pkg/check).
			if err := table.MisreportedEnumSetErrorForTable(ctx, r.target.DB, r.target.Config.DBName, t.TableName); err != nil {
				return fmt.Errorf("table %s already exists on the target (%s) but cannot be compared with the source: %w", t.TableName, r.target.Config.DBName, err)
			}
			r.logger.Info("target table already exists and passed schema verification, skipping creation",
				"table", t.TableName, "database", r.target.Config.DBName)
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("failed to check if table %s exists on target: %w", t.TableName, err)
		}
		// When deferring secondary indexes, create the table without its regular
		// secondary indexes; they are added back by restoreSecondaryIndexes once
		// the initial copy has completed. We don't track which indexes were
		// stripped — restore re-derives them from the source schema. UNIQUE,
		// FULLTEXT and SPATIAL indexes are preserved on the CREATE.
		if r.sync.DeferSecondaryIndexes {
			createStmt, err = statement.RemoveSecondaryIndexes(createStmt)
			if err != nil {
				return fmt.Errorf("failed to remove secondary indexes from CREATE TABLE for %s: %w", t.TableName, err)
			}
		}
		if _, err := conn.ExecContext(ctx, createStmt); err != nil {
			return fmt.Errorf("failed to create table %s on target: %w", t.TableName, err)
		}
		r.logger.Info("created table on target", "table", t.TableName, "database", r.target.Config.DBName,
			"deferred_indexes", r.sync.DeferSecondaryIndexes)
	}
	return nil
}

// verifyExistingTargetTable compares a target table that already exists against
// its source, returning an actionable error when the two have diverged.
//
// The copy column list is the *intersection* of the source and target columns
// (table.ColumnMapping), and the lockless checksum compares that same
// intersection. So a target left behind by an earlier attempt of this sync,
// against a source that has since been ALTERed, drops the differing columns
// from both the copy and the verification: the sync converges "clean" while the
// target quietly misses data. Because a run that aborts still leaves a resumable
// checkpoint, that is reachable by any consumer that retries an errored sync
// (issue #1165). Fail here instead, naming the ALTER that reconciles the two.
//
// We fail rather than repair: the rows already copied under the old schema
// would carry column defaults rather than the source's values, so an ALTER on
// the target alone would not make the copy correct.
//
// The comparison is deliberately exact, unlike move's source->target check
// (check.TargetSchemaDiff), which forgives a target that drops the
// source's column-level AUTO_INCREMENT or is stricter about NULL. Neither
// relaxation transfers, because the two gates guard different states (move
// also forgives missing deferrable secondary indexes, which it restores before
// its checksum; datasync restores its own deferred indexes and needs no
// relaxation for them):
//
//   - move requires a pre-existing target table to be EMPTY (target_state
//     rejects one holding any row), so only rows not yet copied are at stake
//     and its unconditional pre-cutover checksum vets every one of them. This
//     gate fires on a target that may already be half-copied by an earlier
//     attempt — the resumable-checkpoint case above — where a divergence can
//     mean the rows already on the target are wrong, and no schema relaxation
//     can establish otherwise.
//   - move's relaxations exist for a sharded Vitess target: ids from a
//     sequence, and a shard key that cannot be NULL because a primary vindex
//     has no keyspace id for one. Sync has a single unsharded target and no
//     cutover, so neither reason arises here.
//
// The strictness is therefore a decision, not an oversight: sync copies into a
// target shaped exactly like its source or it does not copy at all. Revisit it
// here on its own merits rather than by reaching for move's options — the two
// paths agreeing about a target should be on purpose, and so should their
// disagreeing. TestSyncVerifyExistingTargetTableRequiresExactSchema pins it.
//
// Regular secondary indexes are excluded from the comparison on both sides.
// With DeferSecondaryIndexes the target omits deferrable regular indexes,
// and an attempt that died mid-copy leaves it that way; restoreSecondaryIndexes
// re-derives whatever is missing once the copy completes. UNIQUE, FULLTEXT and
// SPATIAL indexes are kept on the initial CREATE, so those are still compared,
// as are columns, the primary key, constraints and table options.
func (r *Runner) verifyExistingTargetTable(tableName, sourceCreate, targetCreate string) error {
	sourceCmp, err := statement.RemoveSecondaryIndexesForComparison(sourceCreate)
	if err != nil {
		return fmt.Errorf("failed to parse CREATE TABLE for source %s: %w", tableName, err)
	}
	targetCmp, err := statement.RemoveSecondaryIndexesForComparison(targetCreate)
	if err != nil {
		return fmt.Errorf("failed to parse CREATE TABLE for target %s: %w", tableName, err)
	}
	diff, err := statement.DiffCreateTables(tableName, sourceCmp, targetCmp, statement.NewDiffOptions())
	if err != nil {
		return fmt.Errorf("failed to compare source and target schema for %s: %w", tableName, err)
	}
	if diff == "" {
		return nil
	}
	return fmt.Errorf("table %s already exists on the target (%s) but its schema has diverged from the source; copying into it is unsafe — any column the two do not share is silently dropped from both the copy and the checksum. Reconcile the target with: %s — or drop the target database and re-copy from scratch",
		tableName, r.target.Config.DBName, diff)
}

// restoreSecondaryIndexes adds any secondary indexes that exist on a source
// table but are missing on its target — the indexes deferred by
// createTargetTables when DeferSecondaryIndexes is set. It is always called
// once the initial copy completes, regardless of the flag, so that:
//   - a deferred run that crashed part-way through this restore resumes and
//     finishes the remaining indexes (each ALTER re-derives what is still
//     missing, so it is idempotent), and
//   - a run resumed *without* the flag (the checkpoint doesn't record whether
//     deferral happened) still ends up fully indexed.
//
// When nothing is missing — the common case for a non-deferred sync, and for
// every continuous-sync restart after the indexes are already in place — it is
// a cheap SHOW CREATE TABLE comparison per table and a no-op.
//
// The ALTERs run while the periodic flush keeps applying changes (continuous
// mode): adding a regular secondary index is an online (INPLACE) DDL in
// InnoDB, so concurrent INSERT/UPDATE/DELETE from the applier is safe.
func (r *Runner) restoreSecondaryIndexes(ctx context.Context) error {
	r.logger.Info("checking for deferred secondary indexes to restore")
	for _, tbl := range r.sourceTables {
		var name, sourceCreateStmt string
		row := r.source.db.QueryRowContext(ctx, "SHOW CREATE TABLE "+tbl.QuotedTableName)
		if err := row.Scan(&name, &sourceCreateStmt); err != nil {
			return fmt.Errorf("failed to read CREATE TABLE for source %s: %w", tbl.TableName, err)
		}
		var targetName, targetCreateStmt string
		targetRow := r.target.DB.QueryRowContext(ctx, "SHOW CREATE TABLE "+tbl.QuotedTableName)
		if err := targetRow.Scan(&targetName, &targetCreateStmt); err != nil {
			return fmt.Errorf("failed to read CREATE TABLE for target %s: %w", tbl.TableName, err)
		}

		// Compare and build a single ALTER for all missing indexes. We re-derive
		// what is missing per table so a resumed restore picks up where it left
		// off rather than re-adding indexes that are already present.
		alterStmt, err := statement.GetMissingSecondaryIndexes(sourceCreateStmt, targetCreateStmt, tbl.TableName)
		if err != nil {
			return fmt.Errorf("failed to compare indexes for table %s: %w", tbl.TableName, err)
		}
		if alterStmt == "" {
			r.logger.Debug("no missing secondary indexes", "table", tbl.TableName, "database", r.target.Config.DBName)
			continue
		}
		r.logger.Info("restoring deferred secondary indexes",
			"table", tbl.TableName, "database", r.target.Config.DBName, "stmt", alterStmt)
		if _, err := r.target.DB.ExecContext(ctx, alterStmt); err != nil {
			return fmt.Errorf("failed to restore secondary indexes on table %s: %w", tbl.TableName, err)
		}
	}
	r.logger.Info("completed restoring secondary indexes")
	return nil
}

// buildChunkers creates a chunker per source table and registers a
// subscription on the change feed so changes during the copy are captured +
// deduped. Returns the chunkers for assembly into the copy multi-chunker.
func (r *Runner) buildChunkers() ([]table.Chunker, error) {
	chunkers := make([]table.Chunker, 0, len(r.sourceTables))
	for _, tbl := range r.sourceTables {
		// Sync always uses the buffered copier, which reads rows into client
		// memory; size the copy chunker by an in-memory byte budget rather than
		// copy time, whose signal collapses under write-side backpressure. The
		// lockless checksum runs server-side and keeps the time signal.
		cc, err := table.NewChunker(tbl, table.ChunkerConfig{
			TargetChunkBytes: r.sync.TargetChunkSize,
			Logger:           r.logger,
		})
		if err != nil {
			return nil, err
		}
		if err := r.replClient.AddSubscription(tbl, nil, cc); err != nil {
			return nil, err
		}
		chunkers = append(chunkers, cc)
	}
	return chunkers, nil
}

// buildCopyPipeline builds the per-table chunkers and change-feed subscriptions,
// assembles the multi-chunker, and constructs the buffered copier. The caller
// opens the chunker afterwards —
// Open() for a fresh sync, OpenAtWatermark() for a resume.
func (r *Runner) buildCopyPipeline() error {
	chunkers, err := r.buildChunkers()
	if err != nil {
		return err
	}
	r.setCopyChunker(table.NewMultiChunker(chunkers...))
	cp, err := copier.NewCopier(r.copyChunker, &copier.CopierConfig{
		Concurrency: r.sync.Threads,
		Logger:      r.logger,
		Throttler:   r.currentLoadSignal(),
		Autoscale:   r.autoscale,
		MetricsSink: r.metricsSink,
		Applier:     r.applier,
	})
	if err != nil {
		return err
	}
	r.setCopier(cp)
	return nil
}

// startFresh creates the target tables, builds the copy pipeline, opens the
// chunker from the beginning, starts the change feed, and
// creates the checkpoint table so copy progress can be recorded from the
// start of the copy.
func (r *Runner) startFresh(ctx context.Context) error {
	if err := r.createTargetTables(ctx); err != nil {
		return err
	}
	if err := r.buildCopyPipeline(); err != nil {
		return err
	}
	if err := r.copyChunker.Open(); err != nil {
		return err
	}
	// The change-feed reader must outlive ctx. On a clean shutdown ctx is
	// cancelled first, and only then does the drain path (runContinuous)
	// issue its final Flush. That Flush relies on the reader goroutine to
	// keep advancing the buffered binlog position so BlockWait can converge;
	// if the reader were tied to ctx it would already be dead, the buffered
	// position would be frozen, and the final flush would spin (re-flushing
	// binary logs) until it burned its entire shutdownFlushTimeout budget.
	// Tie the reader's lifetime to Close() instead — Close() cancels its own
	// derived context — by handing it a cancellation-detached ctx here.
	if err := r.replClient.Start(context.WithoutCancel(ctx)); err != nil {
		return fmt.Errorf("failed to start change source: %w", err)
	}
	return r.checkpointTbl().Create(ctx)
}

// startResume rebuilds the copy pipeline and opens the chunker at the
// checkpointed watermark, so the copier continues a partial copy (or finishes
// immediately if the copy had completed). It also disables the watermark
// optimization (every change applies) and opens the feed at the saved position.
// The target tables already exist (createTargetTables is
// idempotent, skipping them) and the target-empty check is skipped.
func (r *Runner) startResume(ctx context.Context, watermark, pos string) error {
	if err := r.createTargetTables(ctx); err != nil {
		return err
	}
	if err := r.buildCopyPipeline(); err != nil {
		return err
	}
	// Open at the saved watermark when we have one; otherwise (the prior
	// attempt failed before writing its first checkpoint) open from the start
	// and re-copy. The copy is idempotent (INSERT IGNORE), and we still skip
	// the fresh-sync target-empty check because this import owns the
	// (partially-populated) target.
	if watermark != "" {
		if err := r.copyChunker.OpenAtWatermark(watermark); err != nil {
			return fmt.Errorf("failed to open copier at checkpoint watermark: %w", err)
		}
	} else {
		if err := r.copyChunker.Open(); err != nil {
			return err
		}
	}
	// A checkpoint with checksum state was written after the copy finished,
	// and runCopy skips the copier for it. Mark the reopened chunker read
	// before the feed starts: left open at the watermark, it treats every key
	// at or above it as not yet copied, so Progress reports the tables as
	// not copied. Marking it read keeps the watermark unchanged, so later
	// checkpoints still record it.
	if r.checksumResume.Phase != "" {
		if err := r.copyChunker.MarkRead(); err != nil {
			return fmt.Errorf("mark the finished copy read: %w", err)
		}
	}
	if err := r.startResumeChangeSource(ctx, watermark, pos); err != nil {
		return err
	}
	// The baseline is taken only here, past every step that can still send
	// setup down the fresh-copy path: the fresh chunker starts at zero, and a
	// baseline left over from an abandoned resume would underflow the
	// unsigned subtraction in runtime.RecordCopyCompleted.
	r.copyRowsAtResume = r.copyChunker.RowsCopied()
	return r.checkpointTbl().Create(ctx)
}

// startResumeChangeSource disables copy-time filtering and opens the change
// source at the checkpointed position. Copy progress without a stream position
// fails closed because starting at the current head would leave an unbounded
// gap for the checksum to discover later.
func (r *Runner) startResumeChangeSource(ctx context.Context, watermark, pos string) error {
	if watermark != "" && pos == "" {
		return errors.New("checkpoint has copy progress but no saved change-feed position; refusing an unsafe resume")
	}
	if err := r.replClient.SetWatermarkOptimization(ctx, false); err != nil {
		return err
	}
	// The reader must outlive ctx so the drain-time final Flush can
	// converge; see the matching comment in startFresh. Close() stops it.
	streamCtx := context.WithoutCancel(ctx)
	if pos != "" {
		if err := r.replClient.StartFromPosition(streamCtx, pos); err != nil {
			return fmt.Errorf("failed to resume change source from position %q: %w", pos, err)
		}
		return nil
	}

	r.logger.Info("checkpoint has no copy watermark or change-stream position; starting the stream at the current source head")
	if err := r.replClient.Start(streamCtx); err != nil {
		return fmt.Errorf("failed to start change source: %w", err)
	}
	return nil
}

// checkpointTbl returns a handle to datasync's checkpoint table on the target.
// datasync uses Persistent mode: the table is long-lived and its existence is
// the resume signal (see readCheckpoint), so Create never drops or clears it.
// It always lives on the target because the source may be read-only.
func (r *Runner) checkpointTbl() *checkpoint.Table {
	return checkpoint.NewTable(r.target.DB, syncCheckpointTableName, checkpoint.Persistent)
}

// syncPositionFormatVersion tags the JSON payload datasync stores in the
// checkpoint's position column, so a resume can tell the structured payload
// apart from a legacy bare position string (or an injected source's opaque
// position that happens to look like JSON).
const syncPositionFormatVersion = 1

// syncPosition is the payload datasync persists in the checkpoint's Position
// field: the change source's opaque position, wrapped with the identity of the
// source server it was observed on.
//
// The identity matters because a binlog file:pos position is only meaningful
// on the server that wrote it: binlog file names are sequential on every
// server, so after an Aurora/RDS failover behind a stable endpoint, a replica
// promotion, or a rebuilt source, a file with the checkpointed NAME usually
// exists on the new server too — and StartFromPosition would succeed there,
// silently skipping or replaying the wrong events. @@server_uuid changes
// across all of those transitions, so recording it lets resume hard-fail
// instead. GTID positions are globally unique and don't need this (see
// resolveResumePosition). SourceAddr is recorded for diagnostics only: an
// address can legitimately stay stable across a failover, which is exactly
// why it cannot be the identity.
type syncPosition struct {
	Version    int    `json:"v"`
	Position   string `json:"position"`
	ServerUUID string `json:"server_uuid,omitempty"`
	SourceAddr string `json:"source_addr,omitempty"`
}

// encodeSyncPosition wraps a change-feed position and the source identity into
// the JSON payload stored in the checkpoint.
func encodeSyncPosition(pos, serverUUID, sourceAddr string) (string, error) {
	b, err := json.Marshal(syncPosition{
		Version:    syncPositionFormatVersion,
		Position:   pos,
		ServerUUID: serverUUID,
		SourceAddr: sourceAddr,
	})
	if err != nil {
		return "", fmt.Errorf("failed to encode checkpoint position: %w", err)
	}
	return string(b), nil
}

// decodeSyncPosition parses a persisted checkpoint position. ok reports
// whether raw carried the structured identity payload; when false, raw is a
// legacy (pre-identity) or externally-produced bare position, returned
// verbatim as the Position with no identity attached. Strict decoding
// (unknown fields rejected + version check) keeps an injected source's opaque
// position from being misread as our payload even if it is JSON.
func decodeSyncPosition(raw string) (pos syncPosition, ok bool) {
	if !strings.HasPrefix(strings.TrimSpace(raw), "{") || !json.Valid([]byte(raw)) {
		return syncPosition{Position: raw}, false
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var p syncPosition
	if err := dec.Decode(&p); err != nil || p.Version != syncPositionFormatVersion {
		return syncPosition{Position: raw}, false
	}
	return p, true
}

// resolveResumePosition unwraps a persisted checkpoint position and, for the
// built-in file:pos change source, verifies it was recorded against the server
// we are about to resume from (see syncPosition for why file:pos positions are
// not portable across servers). On a mismatch — or when the checkpoint
// predates identity recording, making it unverifiable — it returns an error
// rather than risking a silent skip/mis-replay. GTID positions are globally
// unique (a failed-over server rejects a set it doesn't contain), and an
// injected change.Source owns its own position semantics; both skip
// verification and just unwrap.
func (r *Runner) resolveResumePosition(rawPos string) (string, error) {
	payload, hasIdentity := decodeSyncPosition(rawPos)
	if payload.Position == "" {
		return "", errors.New("checkpoint carries no saved change-feed position, so continuous sync cannot safely resume without missing source writes; re-run with --force to discard it and start a fresh sync")
	}
	if r.sync.Source != nil || change.IsGTIDPosition(payload.Position) {
		return payload.Position, nil
	}
	if !hasIdentity {
		return "", fmt.Errorf("checkpoint position %q carries no source identity (it was written by an older spirit version), so it cannot be verified to belong to the current source server; re-run with --force to discard it and start a fresh sync",
			payload.Position)
	}
	if payload.ServerUUID == "" {
		return "", fmt.Errorf("checkpoint position %q was recorded without a source server identity (for example by an injected change source), so the built-in file-position reader cannot verify it belongs to the current source server; re-run with --force to discard it and start a fresh sync",
			payload.Position)
	}
	if !strings.EqualFold(payload.ServerUUID, r.sourceUUID) {
		return "", fmt.Errorf("checkpoint position %q was recorded on a different source server (checkpoint server_uuid=%s addr=%s; current source server_uuid=%s addr=%s): a binlog file:position is only valid on the server that wrote it, and resuming here would silently skip or replay the wrong changes (typical after a failover, replica promotion, or source rebuild). Re-run with --force to discard the checkpoint and start a fresh sync",
			payload.Position, payload.ServerUUID, payload.SourceAddr, r.sourceUUID, r.source.config.Addr)
	}
	return payload.Position, nil
}

// dumpCheckpoint records the copier's low watermark (so a partial copy can
// resume) and the change-feed position (so continuous sync can resume) in the
// target checkpoint table's single row (REPLACE on id=1). It is a no-op until
// the copy pipeline is built, and skips writing whenever the watermark isn't
// ready yet, so it never persists an unparseable watermark.
func (r *Runner) dumpCheckpoint(ctx context.Context) error {
	r.checkpointMu.Lock()
	defer r.checkpointMu.Unlock()
	r.progMu.RLock()
	chunker := r.copyChunker
	repl := r.replClient
	r.progMu.RUnlock()
	if chunker == nil {
		return nil // pipeline not built yet; nothing to checkpoint
	}
	watermark, err := chunker.GetLowWatermark()
	if err != nil {
		// The chunker's watermark isn't ready yet (e.g. a single-table copy
		// whose only chunk hasn't produced a resumable boundary). Skip this
		// write so we never persist an unparseable watermark; we'll try again
		// on the next tick once it advances.
		return nil
	}
	var pos string
	if repl != nil {
		pos = repl.Position()
	}
	// Read after the position, never before: see checksum_checkpoint.go.
	checksumWatermark, err := r.checksumCheckpointValue()
	if err != nil {
		return err
	}
	var addr string
	if r.source.config != nil {
		addr = r.source.config.Addr
	}
	posPayload, err := encodeSyncPosition(pos, r.sourceUUID, addr)
	if err != nil {
		return err
	}
	if err := r.checkpointTbl().Write(ctx, checkpoint.Record{
		CopierWatermark:   watermark,
		ChecksumWatermark: checksumWatermark,
		Position:          posPayload,
	}); err != nil {
		return err
	}
	r.lastCheckpoint.Record(pos)
	return nil
}

// readCheckpoint reports whether the target carries a sync checkpoint and, if
// so, the saved copier watermark, checksum watermark and change-feed position.
//
// The "resume" signal is the existence of the checkpoint TABLE, not merely a
// saved watermark. The table is created (in startFresh) before any rows are
// copied, so its presence means a prior attempt of this import already owns
// the target — even if that attempt died before writing its first watermark
// row, leaving partial data behind. Treating that as resumable lets the retry
// re-copy idempotently instead of tripping the fresh-sync target-empty guard.
// (watermark/pos may be empty in that case; startResume handles it.)
func (r *Runner) readCheckpoint(ctx context.Context) (watermark, checksumWatermark, pos string, ok bool, err error) {
	tbl := r.checkpointTbl()
	exists, e := tbl.Exists(ctx)
	if e != nil {
		return "", "", "", false, fmt.Errorf("failed to check for checkpoint table: %w", e)
	}
	if !exists {
		return "", "", "", false, nil // no checkpoint table → not a prior import; fresh sync
	}
	// The table exists: a prior attempt owns this target. Read its (optional)
	// latest saved watermark/position.
	rec, e := tbl.ReadLatest(ctx)
	if errors.Is(e, checkpoint.ErrNotFound) {
		return "", "", "", true, nil // table exists but no row written yet → resume, re-copy from scratch
	}
	if checkpoint.IsIncompatible(e) {
		// The target carries a checkpoint table from an incompatible spirit
		// version. We can't resume from it, and we can't silently re-copy onto
		// a non-empty target, so fail with an actionable message rather than a
		// raw "Unknown column" — the operator drops it or re-runs with --force
		// (which now recovers; see hasResumableCheckpoint).
		return "", "", "", false, fmt.Errorf("checkpoint table %q on the target is from an incompatible spirit version (%w); drop it or re-run with --force to start fresh", syncCheckpointTableName, e)
	}
	if e != nil {
		return "", "", "", false, fmt.Errorf("failed to read checkpoint: %w", e)
	}
	if err := r.checkCheckpointAge(rec); err != nil {
		return "", "", "", false, err
	}
	return rec.CopierWatermark, rec.ChecksumWatermark, rec.Position, true, nil
}

// checkCheckpointAge refuses to resume from a checkpoint last written more
// than --checkpoint-max-age ago: the previous run has been stopped that long,
// and catching up that much change stream can be slower than a fresh copy (or
// impossible, once the source has purged it). Like move, and unlike migrate,
// sync cannot fall back to a fresh copy on its own because the target is not
// empty, so it fails and leaves the choice to the operator; --force treats
// such a checkpoint as unresumable (see hasResumableCheckpoint).
func (r *Runner) checkCheckpointAge(rec checkpoint.Record) error {
	if age := rec.Age(); age >= r.sync.CheckpointMaxAge {
		return fmt.Errorf("%w: checkpoint is %s old (max allowed: %s). To proceed, either re-run with a larger --checkpoint-max-age, or re-run with --force to wipe the target tables (including '%s') and restart the sync from scratch",
			status.ErrCheckpointTooOld,
			age.Round(time.Second),
			r.sync.CheckpointMaxAge,
			syncCheckpointTableName,
		)
	}
	return nil
}

// startBackgroundRoutines starts the periodic flush (which advances the
// applied position and keeps the target caught up), the status logger, and the
// periodic checkpoint loop. The checkpoint loop runs for the whole run (copy
// and continuous), so a restart at any point resumes from the last checkpoint.
func (r *Runner) startBackgroundRoutines(ctx context.Context) {
	r.replClient.StartPeriodicFlush(ctx, r.sync.FlushInterval)
	// Share the status + checkpoint loop with the migration and move runners
	// (status.WatchTask); *Runner satisfies status.Task via Progress / Status /
	// DumpCheckpoint / Cancel. Unlike the previous bespoke loop, a checkpoint
	// write failure is now fatal — WatchTask calls Cancel() so the sync stops
	// rather than running on without durable progress (a re-run then resumes
	// from the last good checkpoint).
	r.watchTaskWait = status.WatchTask(ctx, r, r.logger)
}

// fatalError is the change client's CancelFunc: it records the fatal
// condition and cancels the run so runContinuous can surface it. Per the
// CancelFunc contract (change.ClientConfig), it fires for DDL detected on a
// synced table (contract.FatalReasonSchemaChange) AND for fatal stream errors
// such as minimal RBR detection or exhausted streamer recreation attempts
// (contract.FatalReasonStreamError), unsupported XA
// (contract.FatalReasonUnsupportedXA), or a wrapped binlog LogPos
// (contract.FatalReasonLogPosWrapped). The reason names the trigger class in the
// recorded error; the change client's logs carry the details. Unlike
// migration/move, no resume state is invalidated for any reason: the datasync
// checkpoint is Persistent and the caller decides fresh-vs-resume. That
// distinction matters most for the two reasons migration/move do invalidate
// for — XA and a wrapped LogPos both recur on a resume from the same
// coordinate — so a caller restarting a sync after either must start it
// fresh rather than resume.
//
// fatalError is safe to call concurrently: it is invoked from the change
// client's stream goroutine, which may run while Run is still publishing its
// cancel function (runtime.Lifecycle guards it), and fatalOnce makes the
// record-and-cancel side effects idempotent.
func (r *Runner) fatalError(reason contract.FatalReason) bool {
	r.recordFatal(fmt.Errorf("the change source signaled a fatal error (%s); sync cannot continue safely — see prior log lines for the cause", reason))
	return true
}

// recordFatal records the first fatal error and cancels the run; later calls
// are no-ops, so the first cause wins. Safe for concurrent use. It is how an
// out-of-band failure (the change source's CancelFunc, or a checkpoint write
// that status.WatchTask is about to cancel us for) makes Run return the cause
// instead of a bare ctx-cancel that the shutdown paths map to nil.
func (r *Runner) recordFatal(err error) {
	// Marked with status.ErrFatalAbort (message unchanged) so a phase stopped
	// by the cancellation below returns it (see status.AbortCause).
	err = status.FatalAbort(err)
	r.fatalOnce.Do(func() {
		r.fatalMu.Lock()
		r.fatalErr = err
		r.fatalMu.Unlock()
		// A no-op if this fires before Run has set the cancel function (e.g.
		// test paths that bypass Run). err is the cause, so a phase stopped by
		// this cancellation returns err.
		r.lifecycle.Cancel(err)
	})
}

func (r *Runner) fatal() error {
	r.fatalMu.Lock()
	defer r.fatalMu.Unlock()
	return r.fatalErr
}

// Close releases resources. Safe to call once after Run returns. The
// applier's worker lifecycle is owned by the copier (which stops it after
// the initial copy), so Close does not stop it. An injected change.Source
// and injected applier/target are owned by the caller, but Close still
// calls change.Source.Close (documented idempotent) to release the
// runner's reference.
func (r *Runner) Close() error {
	// Teardown cancels the run and waits for the status + checkpoint
	// goroutines (status.WatchTask) to exit before tearing down connections,
	// so a late DumpCheckpoint can't run against a closed pool.
	return r.lifecycle.Teardown(r.watchTaskWait,
		func() error {
			if r.replClient != nil {
				r.replClient.StopPeriodicFlush()
				r.replClient.Close()
			}
			return nil
		},
		func() error {
			if r.loadSignal == nil {
				return nil
			}
			return r.loadSignal.Close()
		},
		// After the load signal, so its pollers stop before their pool closes.
		func() error {
			if r.monitorDB == nil {
				return nil
			}
			return dbconn.ClosePool(r.monitorDB, "monitor")
		},
		func() error {
			if r.copyChunker == nil {
				return nil
			}
			return r.copyChunker.Close()
		},
		func() error {
			if !r.ownsTarget || r.target.DB == nil {
				return nil
			}
			return dbconn.ClosePool(r.target.DB, "target")
		},
		func() error {
			if r.source.db == nil {
				return nil
			}
			return dbconn.ClosePool(r.source.db, "source")
		},
	)
}

// --- progress-field setters (guard the fields the status.Task accessors read) ---

func (r *Runner) setReplClient(c change.Source) {
	r.progMu.Lock()
	r.replClient = c
	r.progMu.Unlock()
}

func (r *Runner) setCopier(c copier.Copier) {
	r.progMu.Lock()
	r.copier = c
	r.progMu.Unlock()
}

func (r *Runner) setCopyChunker(c table.Chunker) {
	r.progMu.Lock()
	r.copyChunker = c
	r.progMu.Unlock()
}

// --- status.Task ---
//
// Runner implements status.Task so a caller (e.g. tern's import engine) can
// surface live progress and force a checkpoint, the same way it monitors a
// spirit migration.Runner. These accessors are safe to call concurrently with
// Run from another goroutine.

// *Runner drives the shared status + checkpoint loop (status.WatchTask) via
// these four methods; the assertion fails the build if their signatures drift.
var _ status.Task = (*Runner)(nil)

// Progress returns a structured snapshot of the sync's current state: the
// phase, a short human-readable summary, and per-table copy progress during
// the initial copy.
func (r *Runner) Progress() status.Progress {
	state := r.status.Get()

	r.progMu.RLock()
	cp := r.copier
	chunker := r.copyChunker
	repl := r.replClient
	r.progMu.RUnlock()

	tables := status.TablesFromChunker(chunker)
	// The runner-wide copy is the sum of the per-table rows, so it reconciles
	// with Tables and keeps its final reading once the copy has finished.
	// Status derives its copier row the same way, so the API and the log
	// block report one measure. The copier's own progress is not used for
	// either: on a dense auto_increment key that measures keyspace distance,
	// not rows.
	copyProgress := status.CopyFromTables(tables)

	var summary string
	var eta status.ETA
	switch state { //nolint:exhaustive // sync does not reach the cutover/checksum states
	case status.CopyRows:
		// The copy phase is entered only after the pipeline is built, so the
		// copier is normally present; without one the estimate is not yet
		// measured, the same reading Status gives.
		eta = status.ETA{State: status.ETAMeasuring}
		if cp != nil {
			// One copier read, so the ETA in Summary and the ETA field
			// describe the same instant.
			eta = cp.GetETAState()
		}
		summary = fmt.Sprintf("%s copyRows ETA %s", copyProgress.String(), eta.String())
	case status.ApplyChangeset:
		if repl != nil {
			summary = fmt.Sprintf("continuous sync position=%s pending-changes=%d", repl.Position(), repl.GetDeltaLen())
		} else {
			summary = "continuous sync"
		}
	default:
		summary = state.String()
	}

	return status.Progress{
		CurrentState: state,
		Summary:      summary,
		Resume:       r.resuming.Load(),
		Tables:       tables,
		ETA:          eta,
		Copy:         copyProgress,
		Throttle:     r.throttleStatus(state),
	}
}

func (r *Runner) throttleStatus(state status.State) status.ThrottleStatus {
	if state != status.CopyRows && state != status.ApplyChangeset {
		return status.ThrottleStatus{}
	}
	paused, reason, util := throttler.Describe(r.currentLoadSignal())
	return status.ThrottleStatus{Throttled: paused, Reason: reason, Utilization: util}
}

// Status returns the periodic human-readable report for logging: a header line
// plus one indented row per subsystem (see status.Block). It does not log
// itself; status.WatchTask (when used) logs the returned value.
func (r *Runner) Status() string {
	state := r.status.Get()

	r.progMu.RLock()
	cp := r.copier
	chunker := r.copyChunker
	repl := r.replClient
	appl := r.applier
	checker := r.locklessChecker
	r.progMu.RUnlock()

	elapsed := r.status.TotalElapsed().Round(time.Second)
	pending := 0
	if repl != nil {
		pending = repl.GetDeltaLen()
	}
	switch state { //nolint:exhaustive // sync does not reach the cutover/checksum states
	case status.CopyRows:
		b := status.NewBlock("sync status: state=%s total-time=%s copier-time=%s", state.String(), elapsed, r.status.Elapsed().Round(time.Second))
		// The chunker and the copier are published separately while the
		// pipeline is built, and the copy phase is entered only once both
		// exist, so these guards are defensive. The figures are settled rows
		// from the chunker, the same measure Progress reports rather than the
		// copier's own keyspace position; chunk-size and the ETA come from
		// the copier and read as nothing claimed and nothing measured without
		// one, as Progress does.
		if chunker != nil {
			progress := status.CopyFromTables(status.TablesFromChunker(chunker))
			var chunkSize uint64
			eta := status.ETA{State: status.ETAMeasuring}
			if cp != nil {
				chunkSize = cp.ChunkSize()
				eta = cp.GetETAState()
			}
			b.Row("copier", "%6.2f%%  %d/%d  chunk-size=%d  eta=%s  throttled=%t",
				progress.Fraction()*100,
				progress.RowsCopied,
				progress.RowsTotal,
				chunkSize,
				eta.String(),
				r.TargetUnderLoad(),
			)
		}
		b.Row("applier", "%s", applier.StatusRow(appl))
		b.Row("binlog", "deltas=%d  %s", pending, change.StatusRow(repl))
		b.Row("ckpt", "%s", r.lastCheckpoint.Row())
		return b.String()
	case status.ApplyChangeset:
		pos := ""
		if repl != nil {
			pos = repl.Position()
		}
		b := status.NewBlock("sync status: state=%s total-time=%s", state.String(), elapsed)
		b.Row("applier", "%s", applier.StatusRow(appl))
		// position= is where the feed has read to; the ckpt row's position is
		// the older point a restart would actually resume from. The gap
		// between them is how much re-reading a crash would cost.
		b.Row("binlog", "position=%s  deltas=%d  %s", pos, pending, change.StatusRow(repl))
		if checker != nil {
			appendVerificationStatus(b, checker.Stats())
		}
		b.Row("ckpt", "%s", r.lastCheckpoint.Row())
		return b.String()
	case status.RestoreSecondaryIndexes:
		b := status.NewBlock("sync status: state=%s total-time=%s state-time=%s", state.String(), elapsed, r.status.Elapsed().Round(time.Second))
		b.Row("binlog", "deltas=%d  %s", pending, change.StatusRow(repl))
		b.Row("ckpt", "%s", r.lastCheckpoint.Row())
		return b.String()
	default:
		return fmt.Sprintf("sync status: state=%s total-time=%s", state.String(), elapsed)
	}
}

// DumpCheckpoint records the copier watermark (and, for continuous sync, the
// change-feed position) on the target so a restart can resume a partial copy
// and the stream. It is a no-op until the copy pipeline is built.
func (r *Runner) DumpCheckpoint(ctx context.Context) error {
	r.progMu.RLock()
	chunker := r.copyChunker
	r.progMu.RUnlock()
	if chunker == nil {
		return nil // copy pipeline not built yet; nothing to checkpoint
	}
	// Idempotent: Persistent-mode Create uses CREATE TABLE IF NOT EXISTS, so
	// this is safe even in the brief window before startFresh/startResume has
	// created the table.
	err := r.checkpointTbl().Create(ctx)
	if err == nil { // success
		err = r.dumpCheckpoint(ctx)
	}
	// status.WatchTask treats a non-nil return here as fatal and cancels the
	// run. Record it as a fatal error so Run surfaces the checkpoint failure
	// instead of letting the resulting ctx-cancel look like a clean shutdown
	// (which the sync paths otherwise map to a nil / exit-0 return). A
	// context.Canceled here is the shutdown itself, not a checkpoint fault.
	if err != nil && !errors.Is(err, context.Canceled) {
		r.recordFatal(fmt.Errorf("checkpoint write failed: %w", err))
	}
	return err
}

// Cancel stops the sync by cancelling the Run context. Safe to call before
// Run has started (a no-op until Run sets its cancel function).
func (r *Runner) Cancel() {
	r.lifecycle.Cancel(nil)
}

// appendVerificationStatus separates traversal from unresolved verification.
// Split parents are retired work, so passed/emitted is not a completion ratio.
func appendVerificationStatus(b *status.Block, stats checksum.LocklessCheckerStats) {
	scan := fmt.Sprintf("scan≈%.1f%%", float64(stats.ProgressBasisPoints)/100)
	if stats.ScanComplete {
		scan = "scan complete"
	}
	if !stats.NextPassAt.IsZero() {
		b.Row("verify", "pass=%d complete; next pass at %s", stats.CurrentPass, stats.NextPassAt.UTC().Format(time.RFC3339))
	} else {
		b.Row("verify", "pass=%d  %s", stats.CurrentPass, scan)
	}
	if !stats.FirstCleanPassAt.IsZero() {
		b.Row("", "first clean pass: %s", stats.FirstCleanPassAt.UTC().Format(time.RFC3339))
	}
	if p := stats.LastCleanPass; p != nil {
		line := fmt.Sprintf("last clean pass: %s to %s (%s), %d chunks verified by checksum covering %d rows",
			p.StartedAt.UTC().Format(time.RFC3339), p.CompletedAt.UTC().Format(time.RFC3339),
			p.Duration().Round(time.Second), p.ChunksVerified-p.ChunksVerifiedByRows, p.RowsVerified)
		if p.ChunksVerifiedByRows > 0 {
			line += fmt.Sprintf(", %d chunks verified row by row", p.ChunksVerifiedByRows)
		}
		if p.Resumed {
			line += "; resumed at the checkpoint, so only the rows above it"
		}
		b.Row("", "%s", line)
	}
	b.Row("", "remaining: %d retrying (%d hot), %d in flight, %d deferred",
		stats.RetryQueueDepth, stats.HotChunkCount, stats.InFlight, stats.HotChunksDeferredThisPass)
	b.Row("", "pass activity: %d chunks mismatched: %d split, %d recopied, %d settled",
		stats.MismatchesThisPass, stats.HotChunksSplitThisPass, stats.RecopiesThisPass, stats.HotChunksSettledThisPass)
	if stats.RecopiesThisPass > 0 {
		b.Row("", "repaired ranges need verification in the next pass")
	}
	b.Row("", "permanent failures: %d  walker stalls: %d", stats.PermanentFailures, stats.WalkerStalls)
}
