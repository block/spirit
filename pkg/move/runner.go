package move

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/buildinfo"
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
	"github.com/block/spirit/pkg/runtime"
	"github.com/block/spirit/pkg/sentinel"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/errgroup"
)

// As in migration, reserve checksum repair/prefetch, checkpoint/flush polling,
// at least one statistics query, and a drain connection. The runtime reserve
// adds the remaining per-table statistics queries on each source pool.
const minChecksumPhaseReserve = 6

// postCutoverCleanupTimeout bounds work that must finish after the traffic
// switch even if the run is cancelled: the reverse-window post-switch hook
// (see CutOver.algorithmCutover), the reverse cutover's finalization (see
// reverseWindow.reverseCutover), and the checkpoint drop after a committed
// cutover (see run). As in migration.
const postCutoverCleanupTimeout = 2 * time.Minute

// defaultTableStatUpdateInterval is how often the source tables' statistics
// are refreshed during the copy. Tests shorten it per Runner
// (tunables.tableStatUpdateInterval).
const defaultTableStatUpdateInterval = 5 * time.Minute

var (
	// checkpointTableName is deliberately distinct from migration's shared
	// _spirit_checkpoint and datasync's _spirit_sync_checkpoint. A table with
	// this name can only have been created by a move, which is what lets
	// decideResume treat an empty one as a dead move's leavings and recover
	// without --force. Keep it in sync with moveCheckpointTableName in
	// pkg/check (that package cannot import this one).
	checkpointTableName = "_spirit_move_checkpoint"
	// Sentinel-wait timing lives in pkg/sentinel (sentinel.WaitLimit /
	// sentinel.CheckInterval / sentinel.TableName) and continuous-checksum
	// pacing in pkg/checksum (checksum.LocklessMinPassInterval), so they are
	// shared with migrate and sync.
)

// Only definitive checkpoint failures permit --force to discard a partial copy.
var errCheckpointUnresumable = errors.New("checkpoint is not resumable")

func isDefinitivelyUnresumable(err error) bool {
	return errors.Is(err, status.ErrCheckpointTooOld) || errors.Is(err, errCheckpointUnresumable)
}

// sourceInfo holds per-source connection state for N:M moves.
type sourceInfo struct {
	db         *sql.DB
	config     *mysql.Config
	dsn        string
	replClient change.Source
	tables     []*table.TableInfo // this source's TableInfo objects (bound to this source's db)
	// keyRange is this source shard's Vitess-style key range (from
	// Move.SourceKeyRanges, attached before the sources are sorted so it stays
	// with its DSN). Only set — and only needed — for a reverse-window move
	// with a sharded source, where the reverse feed routes rows back by range.
	keyRange string
}

// sourceKey returns a stable identifier for a source, used for checkpoint
// map keys and deterministic ordering. It is based on the network address
// and database name only, so it remains stable across credential rotations
// or DSN parameter reordering.
func (s *sourceInfo) sourceKey() string {
	return s.config.Addr + "/" + s.config.DBName
}

// targetKey returns a stable identifier for a target, used to sort targets
// deterministically so the checkpoint always lands on the same targets[0]
// across a stop and a later resume, even if the caller supplies the targets
// in a different order. The key range is included because two shards may live
// in the same database on the same host and are only distinguished by range.
func targetKey(t applier.Target) string {
	return t.Config.Addr + "/" + t.Config.DBName + "/" + t.KeyRange
}

// tunables are waits and a hook that tests shorten or install on one Runner.
// They are fields rather than package variables so that parallel tests do not
// race on them. A zero value selects the production default.
type tunables struct {
	// renameRetryWait is the pause between rename attempts under table locks,
	// forward and reverse (defaultRenameRetryWait).
	renameRetryWait time.Duration
	// reverseWindowPollInterval is how often the reverse window checks for a
	// revert request, feed death or the deadline
	// (defaultReverseWindowPollInterval).
	reverseWindowPollInterval time.Duration
	// reverseFeedFlushInterval is the reverse feed's periodic flush interval
	// (defaultReverseFeedFlushInterval).
	reverseFeedFlushInterval time.Duration
	// reverseFeedProgressInterval is how often the reverse window logs the
	// reverse feed's progress (defaultReverseFeedProgressInterval).
	reverseFeedProgressInterval time.Duration
	// reverseCutoverInitialBackoff and reverseCutoverMaxBackoff bound the
	// wait between reverse cutover attempts
	// (defaultReverseCutoverInitialBackoff, defaultReverseCutoverMaxBackoff).
	reverseCutoverInitialBackoff time.Duration
	reverseCutoverMaxBackoff     time.Duration
	// reverseFeedRestartInitialBackoff and reverseFeedRestartMaxBackoff bound
	// the wait between attempts to restart a stopped reverse feed
	// (defaultReverseFeedRestartInitialBackoff,
	// defaultReverseFeedRestartMaxBackoff).
	reverseFeedRestartInitialBackoff time.Duration
	reverseFeedRestartMaxBackoff     time.Duration
	// tableStatUpdateInterval is how often the source tables' statistics are
	// refreshed during the copy (defaultTableStatUpdateInterval).
	tableStatUpdateInterval time.Duration
	// reverseCutoverUnderLockHook, when non-nil, runs at the start of each
	// reverse cutover attempt's work under the target locks, bounded by the
	// cutover lock timeout, so a test can stall or fail an attempt there.
	reverseCutoverUnderLockHook func(ctx context.Context) error
}

type Runner struct {
	// tunables holds the test-shortened waits; see tunables.
	tunables            tunables
	move                *Move
	reverseWriteThreads int // Configured count, unaffected by forward autoscaling.

	sources         []sourceInfo     // one per source database
	targets         []applier.Target // Combined DB, Config, and KeyRange
	status          status.Tracker   // owns the current state and per-state timing
	checkpointTable *table.TableInfo

	sourceTables   []*table.TableInfo // canonical table list (from sources[0])
	sourceTableMap map[string]bool    // used when only some tables are to be moved.

	throttler  runtime.SharedThrottler
	monitorDBs []*sql.DB
	autoscale  copier.AutoscaleConfig
	// copyThreads is the copier's starting read-worker count, and
	// maxChecksumThreads the checksum's read ceiling. move.Threads is the
	// checksum's starting count. Under autoscaling the copier's bounds
	// (copyThreads, autoscale.MaxReadThreads) are not divided by the shards
	// sharing a target server, and the checksum's are; see
	// concurrency.Plan.CopyReadStart. Otherwise both sides use move.Threads.
	copyThreads, maxChecksumThreads int
	// flushConcurrency and flushBatchSize shape each forward feed's drain.
	// Zero leaves the change package's defaults; autoscaling derives them
	// from the targets (moveFlushBounds).
	flushConcurrency, flushBatchSize int
	// newHosts is set when detectNewHosts measured that every target server
	// serves nothing but this move. It defers the secondary indexes and keeps
	// more writers per target (concurrency.Request.NewHosts).
	newHosts bool
	// buildAurora and auroraVCPUs are the instance probes setupThrottling runs.
	// NewRunner sets buildAurora to throttler.BuildAurora; a nil auroraVCPUs is
	// throttler.AuroraVCPUs (concurrency.Request.VCPUs). Tests replace them,
	// because CI has no Aurora to probe.
	buildAurora func(context.Context, throttler.AuroraSetup) (throttler.AuroraResult, error)
	auroraVCPUs func(context.Context, *sql.DB) (int, error)
	// sourceVCPUs reads a source's vCPU count when the readers read only the
	// sources; nil is concurrency.Request.SourceVCPUs' default. Tests replace it.
	sourceVCPUs func(context.Context, *sql.DB) (int, error)
	// userDataBytes is detectNewHosts' measurement: Move.userDataBytes when
	// a test set it, otherwise dbconn.UserDataBytes.
	userDataBytes func(context.Context, *sql.DB, func(schema, table string) bool) (int64, error)

	applier     applier.Applier
	chunkerMu   sync.RWMutex // Publishes copyChunker to concurrent Progress callers.
	copyChunker table.Chunker
	// copyRowsAtResume is the settled row count the chunker restored from the
	// checkpoint, excluded from this invocation's copy aggregate.
	copyRowsAtResume  uint64
	checksumChunker   table.Chunker
	copier            copier.Copier
	checker           checksum.Checker
	checksumWatermark string
	// copyComplete is set on a resume whose checkpoint proves the copy
	// finished (see resumeFromCheckpoint). Run then skips the copy, the
	// resume skips deleteRecopyRange, and DumpCheckpoint keeps writing the
	// resumed checksum watermark until the checksum phase writes its own.
	// The checkpoint loop reads it while setup may still change it, so it is
	// atomic.
	copyComplete atomic.Bool

	// lastCheckpoint is when the checkpoint was last persisted and the
	// position(s) it saved, reported together on the ckpt row of the status
	// block. Mirrors pkg/migration (#329).
	lastCheckpoint status.LastCheckpoint

	// checkpointMu serializes periodic dumps with clearing checksum evidence
	// before continuous verification, so an older dump cannot restore it.
	// Mirrors pkg/migration.
	checkpointMu sync.Mutex

	// checkpointOwnedByReverseWindow is set (under checkpointMu) once
	// persistReverseWindow has written the reverse-window row, or a resumed
	// run finds a row that is already past cutover. From then on the
	// reverse window is the sole writer of the checkpoint row and DumpCheckpoint
	// is a no-op, so a copy-phase dump can never overwrite move_phase. This is
	// defense in depth: stopWatchTask already joins the dumper before cutover.
	// See block/spirit#1239.
	checkpointOwnedByReverseWindow bool

	// Track some key statistics. usedResumeFromCheckpoint is atomic because it
	// is also reported to API callers as Progress().Resume, which they poll from
	// their own goroutine while setup is still writing it.
	usedResumeFromCheckpoint atomic.Bool

	cutoverFunc       func(ctx context.Context) error
	cutoverResultFunc CutoverResultCallback
	// reverseCutoverFunc and reverseCutoverResultFunc are the mutually
	// exclusive reverse-window rollback traffic switches.
	reverseCutoverFunc       func(ctx context.Context) error
	reverseCutoverResultFunc CutoverResultCallback

	// reversePositions holds each target's binlog position captured by the
	// pre-switch hook (keyed by targetKey) — the start points for the reverse
	// feeds. During the window it tracks the last positions checkpointed (see
	// reverseWindow.checkpointPositions). cutoverAt is set by the post-switch
	// hook when the forward cutover completes, and the reverse-window deadline
	// is measured from it.
	reversePositions map[string]string
	cutoverAt        time.Time

	logger *slog.Logger
	// metricsSink receives the copier's per-chunk metrics and the tracker's
	// phase transitions. It defaults to a NoopSink, so a caller that installs
	// nothing pays only for the discarded values.
	metricsSink metrics.Sink
	// lifecycle cancels the running invocation and keeps the correctness
	// evidence it leaves (Result).
	lifecycle runtime.Lifecycle

	dbConfig *dbconn.DBConfig

	// fatal aborts the run on the first fatal change-feed condition; see
	// fatalError.
	fatal runtime.FatalGate

	// watchTaskWait blocks until the WatchTask goroutines have exited.
	// Set in startBackgroundRoutines and invoked from Close() so that
	// late status/checkpoint goroutine activity cannot race with teardown.
	watchTaskWait func()
	// bgCancel cancels the context the WatchTask (status + checkpoint dumper)
	// goroutines run under. Reverse-window mode stops the dumper before cutover
	// (stopWatchTask) so the reverse window is the sole writer of the checkpoint
	// row.
	bgCancel context.CancelFunc
	// stopStats stops the source tables' statistics updates and waits for
	// them to exit. Set in startBackgroundRoutines; see stopStatisticsUpdates.
	stopStats func()
}

var (
	_ status.Task    = (*Runner)(nil)
	_ status.Aborter = (*Runner)(nil)
)

func NewRunner(m *Move) (*Runner, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	m.WarnZeroWriteThreads(slog.Default())
	m.Normalize()
	r := &Runner{
		move:                m,
		reverseWriteThreads: m.WriteThreads,
		logger:              slog.Default(),
		metricsSink:         &metrics.NoopSink{},
		buildAurora:         throttler.BuildAurora,
		userDataBytes:       dbconn.UserDataBytes,
	}
	if m.userDataBytes != nil {
		r.userDataBytes = m.userDataBytes
	}
	return r, nil
}

func (r *Runner) runCopy(ctx context.Context) error {
	// A move resume deletes the rows at or above the resume position and copies
	// them again, so those rows are settled twice and counted in both
	// invocations.
	defer runtime.RecordCopyCompleted(&r.status, r.copier, r.copyRowsAtResume)
	return r.status.DoContext(ctx, status.CopyRows, func() error {
		return r.copier.Run(ctx)
	})
}

func (r *Runner) Close() error {
	// Teardown cancels the runner context so background goroutines
	// (status.WatchTask) exit, and waits for them before tearing down
	// connections, so a late DumpCheckpoint cannot race with post-Close
	// cleanup. The change feeds close before the throttler, which their
	// UnderLoad callback reads, as in migration and datasync.
	return r.lifecycle.Teardown(r.watchTaskWait,
		func() error {
			for i := range r.sources {
				if r.sources[i].replClient != nil {
					r.sources[i].replClient.Close()
				}
			}
			return nil
		},
		// Stop the applier's async write workers, as migration does. The
		// copier's Run stops them when it returns (Stop is idempotent), so
		// this matters only to a path that started them some other way and
		// never stopped them.
		func() error {
			if r.applier == nil {
				return nil
			}
			return r.applier.Stop()
		},
		func() error {
			if t := r.throttler.Get(); t != nil {
				return t.Close()
			}
			return nil
		},
		// After the throttler, so its pollers stop before their pools close.
		func() error {
			var errs []error
			for _, db := range r.monitorDBs {
				errs = append(errs, dbconn.ClosePool(db, "monitor"))
			}
			return errors.Join(errs...)
		},
		func() error {
			if r.copyChunker == nil {
				return nil
			}
			return r.copyChunker.Close()
		},
		// The checksum chunker outlives runChecksum: the sentinel wait reuses
		// r.checker, and with it this chunker, for continuous verification.
		func() error {
			if r.checksumChunker == nil {
				return nil
			}
			return r.checksumChunker.Close()
		},
		func() error {
			var errs []error
			for _, target := range r.targets {
				if target.DB != nil {
					errs = append(errs, dbconn.ClosePool(target.DB, "target "+target.KeyRange))
				}
			}
			return errors.Join(errs...)
		},
	)
}

// getTables connects to a source DB and fetches the list of tables.
// If SourceTables is specified in the Move config, only those tables will be returned.
func (r *Runner) getTables(ctx context.Context, src *sourceInfo) ([]*table.TableInfo, error) {
	// Base tables only: a view has no rows of its own to copy. Views are
	// refused by the source_schema_objects check, which names them; listing
	// one here would fail first, on its missing primary key.
	tableNames, err := table.ListBaseTables(ctx, src.db)
	if err != nil {
		return nil, err
	}

	// Build a map of source tables if filtering is requested
	if len(r.move.SourceTables) > 0 {
		r.sourceTableMap = make(map[string]bool, len(r.move.SourceTables))
		for _, tbl := range r.move.SourceTables {
			r.sourceTableMap[tbl] = true
		}
	}

	tables := make([]*table.TableInfo, 0)
	for _, tableName := range tableNames {
		if strings.HasPrefix(tableName, "_spirit_") {
			// Skip Spirit-internal artifacts: this move's checkpoint
			// (checkpointTableName) and sentinel (sentinel.TableName), and also
			// any _spirit_-prefixed table left behind by another operation — e.g.
			// a migration's _spirit_checkpoint — so it is never copied as data.
			continue
		}

		// If SourceTables is specified, only include tables in that list
		if r.sourceTableMap != nil && !r.sourceTableMap[tableName] {
			continue
		}

		tableInfo := table.NewTableInfo(src.db, src.config.DBName, tableName)
		tableInfo.Host = src.config.Addr // Set the Host field for disambiguation in multi-chunker
		if err := tableInfo.SetInfo(ctx); err != nil {
			return nil, err
		}

		// If a ShardingProvider is configured, get sharding metadata for this table.
		if r.move.ShardingProvider != nil {
			shardingColumn, hashFunc, err := r.move.ShardingProvider.GetShardingMetadata(src.config.DBName, tableName)
			if err != nil {
				return nil, fmt.Errorf("failed to get sharding metadata for table %s: %w", tableName, err)
			}
			// Only set if sharding metadata is available (could be empty for some tables)
			if shardingColumn != "" && hashFunc != nil {
				tableInfo.ShardingColumn = shardingColumn
				tableInfo.HashFunc = hashFunc
				r.logger.Info("configured sharding for table",
					"table", tableName,
					"shardingColumn", shardingColumn)
			}
		}
		tables = append(tables, tableInfo)
	}

	// Validate that all source tables were found. We can do this
	// by just comparing the lengths of the r.move.SourceTables to tables
	// this should have been pre-validated by the caller.
	if r.sourceTableMap != nil && len(tables) != len(r.move.SourceTables) {
		return nil, errors.New("could not find all SourceTables in the source database")
	}
	return tables, nil
}

// createTargetTables creates tables on all targets.
// On new hosts (newHosts), tables are created without secondary indexes.
// Secondary indexes will be added later by restoreSecondaryIndexes() before cutover.
// A table that already exists (pre-created, and validated empty and matching
// the source by the target_state check) is not created; on new hosts its
// deferrable secondary indexes are dropped instead, so it is copied into the
// same way as a table the move creates.
func (r *Runner) createTargetTables(ctx context.Context) error {
	// All sources have identical schemas (enforced by the source_schema_consistency
	// check at PhasePostSetup), so use sources[0] for SHOW CREATE TABLE.
	for _, t := range r.sourceTables {
		var createStmt string
		row := r.sources[0].db.QueryRowContext(ctx, fmt.Sprintf("SHOW CREATE TABLE %s", t.QuotedTableName))
		var tbl string
		if err := row.Scan(&tbl, &createStmt); err != nil {
			return err
		}

		// On new hosts, remove secondary indexes from CREATE TABLE
		// We don't have to track what these indexes were: we'll just recreate them later
		// from the source table.
		var referenced [][]string
		if r.newHosts {
			var err error
			if referenced, err = r.referencedColumns(ctx, t.TableName); err != nil {
				return fmt.Errorf("failed to read the foreign keys that reference table %s: %w", t.TableName, err)
			}
			createStmt, err = statement.RemoveSecondaryIndexes(createStmt, referenced...)
			if err != nil {
				return fmt.Errorf("failed to remove secondary indexes from CREATE TABLE for %s: %w", t.TableName, err)
			}
		}

		// Execute the create statement on all targets.
		for i, target := range r.targets {
			// Check if table already exists
			var tableExists int
			err := target.DB.QueryRowContext(ctx,
				"SELECT 1 FROM information_schema.TABLES WHERE table_schema = ? AND table_name = ?",
				target.Config.DBName, t.TableName).Scan(&tableExists)

			if err == nil {
				// Table already exists, skip creation (it was validated by the target_state check)
				r.logger.Info("skipping table creation, already exists",
					"table", t.TableName,
					"target", i,
					"database", target.Config.DBName)
				if r.newHosts {
					if err := r.deferExistingIndexes(ctx, i, t.TableName, referenced); err != nil {
						return err
					}
				}
				continue
			} else if err != sql.ErrNoRows {
				// Unexpected error
				return fmt.Errorf("failed to check if table exists on target %d: %w", i, err)
			}

			// Table doesn't exist, create it
			if _, err := target.DB.ExecContext(ctx, createStmt); err != nil {
				return fmt.Errorf("failed to create table on target %d: %w", i, err)
			}
			r.logger.Info("created table on target",
				"table", t.TableName,
				"target", i,
				"database", target.Config.DBName,
				"deferred_indexes", r.newHosts,
			)
		}
	}
	return nil
}

// referencedColumns returns the columns of tableName that each foreign key on
// the source or a target references. The table must keep an index on them.
func (r *Runner) referencedColumns(ctx context.Context, tableName string) ([][]string, error) {
	var referenced [][]string
	read := func(db *sql.DB, schema string) error {
		rows, err := db.QueryContext(ctx, `SELECT REFERENCED_COLUMN_NAME, ORDINAL_POSITION
			FROM information_schema.KEY_COLUMN_USAGE
			WHERE REFERENCED_TABLE_SCHEMA = ? AND REFERENCED_TABLE_NAME = ?
			ORDER BY TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, ORDINAL_POSITION`, schema, tableName)
		if err != nil {
			return err
		}
		defer utils.CloseAndLog(rows)
		for rows.Next() {
			var column string
			var position int
			if err := rows.Scan(&column, &position); err != nil {
				return err
			}
			if position == 1 {
				referenced = append(referenced, nil)
			}
			referenced[len(referenced)-1] = append(referenced[len(referenced)-1], column)
		}
		return rows.Err()
	}
	if err := read(r.sources[0].db, r.sources[0].config.DBName); err != nil {
		return nil, err
	}
	for _, target := range r.targets {
		if err := read(target.DB, target.Config.DBName); err != nil {
			return nil, err
		}
	}
	return referenced, nil
}

// deferExistingIndexes drops the deferrable secondary indexes from a target
// table that already exists when a fresh move starts
// (statement.DropDeferrableSecondaryIndexes), such as one pre-created by a
// declarative schema workflow. restoreSecondaryIndexes adds them back from
// the source before the checksum, and the target_state check accepts the
// table without them if the move stops before its first checkpoint. A resume
// never calls it (see resumeFromCheckpoint).
func (r *Runner) deferExistingIndexes(ctx context.Context, targetIndex int, tableName string, referenced [][]string) error {
	target := r.targets[targetIndex]
	var name, createStmt string
	if err := target.DB.QueryRowContext(ctx, "SHOW CREATE TABLE "+sqlescape.EscapeIdentifier(tableName)).Scan(&name, &createStmt); err != nil {
		return fmt.Errorf("failed to read table %s on target %d: %w", tableName, targetIndex, err)
	}
	alter, err := statement.DropDeferrableSecondaryIndexes(createStmt, tableName, referenced...)
	if err != nil {
		return fmt.Errorf("failed to defer the secondary indexes of table %s on target %d: %w", tableName, targetIndex, err)
	}
	if alter == "" {
		return nil
	}
	if _, err := target.DB.ExecContext(ctx, alter); err != nil {
		return fmt.Errorf("failed to defer the secondary indexes of table %s on target %d: %w", tableName, targetIndex, err)
	}
	r.logger.Info("deferred the secondary indexes of an existing target table",
		"table", tableName,
		"target", targetIndex,
		"database", target.Config.DBName,
		"statement", alter)
	return nil
}

func (r *Runner) resumeFromCheckpoint(ctx context.Context) error {
	// Read checkpoint from targets[0] by convention. This happens first
	// because the checkpointed per-source positions decide which change
	// source implementation each source gets (buildReplClients below). A
	// checkpoint table written by an incompatible spirit version (e.g.
	// missing or renamed a column) fails the read and aborts the move; we do
	// not support cross-version resume.
	tgt0 := &r.targets[0]
	rec, err := r.checkpointTbl().ReadLatest(ctx)
	if err != nil {
		return fmt.Errorf("could not read from checkpoint table '%s' on target: %w", checkpointTableName, err)
	}
	// A checkpoint past the forward cutover (a reverse-window phase) is resumed
	// earlier by maybeResumeReverseWindow, before discovery/locks — it should
	// never reach this copy-path resume. This is a defensive backstop: getting
	// here with a non-empty phase means that earlier handoff was bypassed, so
	// fail loudly rather than re-run the copy and cutover (which would re-invoke
	// the traffic switch and rename the already-retired tables).
	if rec.Phase != "" {
		return fmt.Errorf("cannot resume move down the copy path: checkpoint is past cutover (phase=%q); a reverse-window resume is handled earlier (see maybeResumeReverseWindow)", rec.Phase)
	}

	// Check if the checkpoint is too old to safely resume — replaying many
	// days of binary logs can be slower than re-copying, and the binlogs may
	// have been purged anyway. This must happen before any destructive step
	// (deleteRecopyRange below modifies the targets). Unlike migrate,
	// move cannot silently fall back to a fresh copy: the target tables are
	// non-empty (that is exactly why setupUnderLocks() chose the resume path), so we
	// fail loudly and leave the decision to the operator.
	if checkpointAge := rec.Age(); checkpointAge >= r.move.CheckpointMaxAge {
		return fmt.Errorf("%w: checkpoint is %s old (max allowed: %s). To proceed, either re-run with a larger --checkpoint-max-age, or re-run with --force to wipe the target tables (including '%s') and restart the move from scratch",
			status.ErrCheckpointTooOld,
			checkpointAge.Round(time.Second),
			r.move.CheckpointMaxAge,
			checkpointTableName,
		)
	}

	// Parse per-source positions (opaque strings owned by the source impl),
	// keyed by sourceKey (addr/dbname).
	var positions map[string]string
	if err := json.Unmarshal([]byte(rec.Position), &positions); err != nil {
		return fmt.Errorf("%w: could not parse binlog positions from checkpoint: %w", errCheckpointUnresumable, err)
	}
	for i := range r.sources {
		if pos, ok := positions[r.sources[i].sourceKey()]; !ok || pos == "" {
			return fmt.Errorf("%w: checkpoint missing binlog position for source %s", errCheckpointUnresumable, r.sources[i].sourceKey())
		}
	}

	// All definitive validation has passed before changing runner or target state.
	copierWatermark := rec.CopierWatermark
	r.checksumWatermark = rec.ChecksumWatermark
	// A checksum watermark proves the copy finished. DumpCheckpoint writes
	// one only from the checksum phase, and before that phase Run turns off
	// the watermark optimization and flushes every feed. From then on the
	// feeds apply every change, none is discarded as above the copier's
	// position, so every change before the checkpointed position is on the
	// targets and replaying from it is complete. deleteRecopyRange guards
	// against changes that optimization discarded, so it and the copy have
	// nothing left to do: the resume goes straight to the post-copy phase,
	// whose initial checksum still verifies and repairs.
	//
	// A run that never resumed writes no checksum watermark before the
	// checksum phase (restoreSecondaryIndexes, ANALYZE TABLE) or during the
	// sentinel wait, and a resume from there still deletes and recopies. A
	// checkpoint field that marks the copy complete would cover those, at the
	// cost of changing the checkpoint format. A resume that skipped the copy
	// carries its checksum watermark through those steps instead (see
	// DumpCheckpoint), so stopping it again before its checksum starts keeps
	// the skip.
	r.copyComplete.Store(r.checksumWatermark != "")

	// Build each source's change source in the coordinate scheme its
	// checkpointed position was written in (a GTID set resumes through the
	// GTID client and requires the server to still have GTIDs enabled; a
	// binlog file:offset position resumes through the binlog client).
	if err := r.buildReplClients(ctx, positions); err != nil {
		return err
	}

	if err := r.buildChunkers(); err != nil {
		return err
	}

	// The target tables' schemas were already compared with the source's by
	// the resume_state check (decideResume), which diffs the full CREATE TABLE,
	// column order included, on every target. Repeating a names-only check
	// here cost one SetInfo (ANALYZE TABLE and several queries) per table per
	// target, serially: minutes of silence on a resume with many targets.

	// Create a copier that reads from the multi chunker and uses the shared applier.
	r.copier, err = copier.NewCopier(r.copyChunker, r.copierConfig())
	if err != nil {
		return err
	}

	// A checksum watermark and deleteRecopyRange never meet: the resume
	// deletes only when the checkpoint has no checksum watermark, and then
	// the initial checksum runs a full pass. That matters with several
	// sources, because deleteRecopyRange runs every (source, table) DELETE
	// against every target and same-named tables from different sources
	// interleave there: one source's DELETE also removes other sources' rows
	// below their own watermarks, which their chunkers do not recopy. Only a
	// checksum pass from the beginning repairs that.

	// Delete rows at/above the copier's resume position (the watermark
	// chunk's lower bound) from all target tables before resuming, so that
	// the deleted range coincides exactly with the range the copier is about
	// to re-copy. When resuming from a checkpoint, the keyAboveWatermark
	// optimization needs to know the highest key in the target table to avoid
	// discarding binlog events for keys that were already copied. In the move
	// path the target is on a different server, so we can't (easily) read its
	// max value. Instead, we guarantee no rows exist at/above the copier's
	// resume position: the copier re-copies the deleted range from the
	// current source snapshot (so rows deleted on the source stay gone), and
	// the checksum will verify. See deleteRecopyRange for the races.
	if r.copyComplete.Load() {
		r.logger.Info("resuming after the copy finished: skipping the recopy and its delete",
			"reason", "the checkpoint has a checksum watermark, which is written only after the copy completed")
	} else if err := r.deleteRecopyRange(ctx, copierWatermark); err != nil {
		return err
	}

	// Opened at the watermark even after the copy, so that DumpCheckpoint
	// reads the same copier watermark back and keeps writing checkpoints.
	if err := r.copyChunker.OpenAtWatermark(copierWatermark); err != nil {
		return err
	}
	// A resume after the copy marks the reopened chunkers read before the
	// feeds start below. Left open at the watermark, they treat every key at
	// or above it as not yet copied: the feeds' first change to such a key
	// logs that the above-high-watermark discard is suppressed, although this
	// run never turns the optimization on, and Progress reports the tables as
	// not copied. Marking them read keeps the watermark unchanged.
	if r.copyComplete.Load() {
		if err := r.copyChunker.MarkRead(); err != nil {
			return err
		}
	}

	// Open each source's change feed at its checkpointed position.
	// OpenFromPosition primes the position and starts streaming in one call.
	for i := range r.sources {
		key := r.sources[i].sourceKey()
		if err := r.sources[i].replClient.StartFromPosition(ctx, positions[key]); err != nil {
			return fmt.Errorf("failed to start change feed for source %d at %q: %w", i, positions[key], err)
		}
	}

	r.checkpointTable = table.NewTableInfo(tgt0.DB, tgt0.Config.DBName, checkpointTableName)
	// The baseline is taken only here, past every step that can still send
	// setup down the fresh-copy path: the fresh chunker starts at zero, and a
	// baseline left over from an abandoned resume would underflow the
	// unsigned subtraction in runtime.RecordCopyCompleted.
	r.copyRowsAtResume = r.copyChunker.RowsCopied()
	r.usedResumeFromCheckpoint.Store(true)
	return nil
}

// setupDiscovery is the read-only first phase of setup: it runs the
// preflight checks and populates the table lists (r.sourceTables and each
// r.sources[i].tables). Run() calls it before acquiring the per-source
// advisory locks — the lock names are derived from the table lists, so
// discovery has to happen first — and nothing in here may modify the source
// or the target. All potentially destructive setup lives in setupUnderLocks.
func (r *Runner) setupDiscovery(ctx context.Context) error {
	var err error

	// Run preflight checks on the source database
	r.logger.Debug("Running preflight checks")
	if err := r.runChecks(ctx, check.PhasePreflight); err != nil {
		return err
	}

	// Fetch the canonical table list from sources[0].
	// All sources have identical schemas (validated by source_schema_consistency check).
	r.logger.Debug("Fetching source table list")
	if r.sourceTables, err = r.getTables(ctx, &r.sources[0]); err != nil {
		return err
	}
	r.sources[0].tables = r.sourceTables

	// Create per-source TableInfo objects for additional sources.
	for i := 1; i < len(r.sources); i++ {
		tables, err := r.getTables(ctx, &r.sources[i])
		if err != nil {
			return fmt.Errorf("failed to get tables for source %d: %w", i, err)
		}
		r.sources[i].tables = tables
	}

	if len(r.sourceTables) == 0 {
		r.logger.Info("No tables found in source database; nothing to move")
	}
	return nil
}

// setupUnderLocks is the second phase of setup. It contains every step that
// can modify the source or the target — the resume path's
// delete-above-watermark, --force's target wipe, target table and checkpoint
// creation, and starting the replication clients — so Run() only calls it
// after the per-source advisory locks are held. That ordering guarantees a
// concurrent second spirit invocation against the same sources fails on the
// lock before it can destroy the first run's target data.
func (r *Runner) setupUnderLocks(ctx context.Context) error {
	var err error
	r.newHosts = r.detectNewHosts(ctx)
	if err := r.setupThrottling(ctx); err != nil {
		return err
	}

	if err := r.fitReadThreadsToPools(); err != nil {
		return err
	}

	// Create a single applier instance shared by all repl clients and the copier.
	r.logger.Debug("Creating shared applier")
	r.applier, err = r.createApplier()
	if err != nil {
		return err
	}

	// The repl clients are NOT built here: their coordinate scheme (GTID vs
	// binlog file+position) depends on whether we start fresh (probe each
	// source; see change.NewAutoClient) or resume (the checkpointed
	// position's encoding decides). buildReplClients is called from newCopy
	// and resumeFromCheckpoint once that is known.

	// Run post-setup checks
	if err = r.runChecks(ctx, check.PhasePostSetup); err != nil {
		// New-copy checks failed — usually because tables already exist on the
		// target. Resume if we can; recover automatically when the target is
		// provably a dead attempt's partial copy; otherwise --force wipes the
		// target and starts fresh, and without it this is a hard error.
		decision, probeErr := r.decideResume(ctx)
		if probeErr != nil {
			return probeErr // the probe itself failed transiently — don't wipe on a blip
		}
		switch decision {
		case resumeCheckpoint:
			resumeErr := r.resumeFromCheckpoint(ctx)
			if resumeErr == nil {
				r.logger.Info("Successfully resumed move from existing checkpoint")
				return nil
			}
			if !r.move.Force || !isDefinitivelyUnresumable(resumeErr) {
				return fmt.Errorf("resume validation passed but checkpoint resume failed: %w", resumeErr)
			}
			r.logger.Warn("force set and checkpoint is definitively unresumable; starting fresh", "reason", resumeErr)
			// resumeFromCheckpoint assigns these only after every definitive
			// validation. Clear them explicitly before the fresh path so a
			// future force-eligible failure added after that boundary cannot
			// leak stale checkpoint state into newCopy.
			r.checksumWatermark = ""
			r.copyRowsAtResume = 0
			r.copyComplete.Store(false)
		case resumeFreshOwned:
			r.logger.Warn("target holds an empty checkpoint table: a prior move attempt stopped before writing its first checkpoint; wiping target tables and starting fresh")
		case resumeNone:
			if !r.move.Force {
				// A failure that wiping the target cannot fix (an unsupported
				// name, a missing or FLOAT/BIT primary key, ...) is reported
				// as itself, not with advice to re-run with --force.
				if preErr := r.runChecks(ctx, check.PhasePostSetup, check.TargetStateCheckName); preErr != nil {
					return preErr
				}
				return fmt.Errorf("target state is invalid for both new copy and resume (re-run with --force to wipe the target and start fresh): %w", err)
			}
			r.logger.Warn("force set and the target cannot resume; wiping target tables and starting fresh")
		}
		// A wipe only cures target state. Validate all other checks first,
		// including when an empty checkpoint proves this is a prior attempt.
		if preErr := r.runChecks(ctx, check.PhasePostSetup, check.TargetStateCheckName); preErr != nil {
			return fmt.Errorf("refusing to wipe the target because a check that wiping cannot fix is failing: %w", preErr)
		}
		if werr := r.wipeTargets(ctx); werr != nil {
			return fmt.Errorf("failed to wipe target before a fresh copy: %w", werr)
		}
		// Wiping only clears the target-not-empty failure — it must not bypass
		// the other post-setup safety checks (rename_safety,
		// source_schema_consistency, ...). Re-run them against the now-wiped
		// target (target_state passes for the absent tables, exactly as a fresh
		// move); abort if anything still fails rather than copying into a state
		// that would only fail at cutover.
		if err := r.runChecks(ctx, check.PhasePostSetup); err != nil {
			return fmt.Errorf("target still fails post-setup checks after wiping: %w", err)
		}
		return r.newCopy(ctx)
	}
	// The post-setup checks returned no errors so we can proceed with new copy
	return r.newCopy(ctx)
}

// setupThrottling is shared by fresh and resumed moves. Every Aurora target
// gets the load throttlers migration builds on its source — commit latency
// and threads — whether or not autoscaling is enabled, and they are combined
// into one signal: the copy pauses when any target is overloaded. Autoscaling
// then reads the same probe results, so the signal it scales against is the
// one throttling the move.
func (r *Runner) setupThrottling(ctx context.Context) error {
	r.throttler.Set(&throttler.Noop{})
	groups := r.targetHosts()
	results := make([]throttler.AuroraResult, len(groups))
	for i, group := range groups {
		target := r.targets[group.Indices[0]]
		result, err := r.buildAurora(ctx, throttler.AuroraSetup{
			Source:                 target.DB,
			OpenMonitor:            dbconn.MonitorOpener(target.Config.FormatDSN(), r.dbConfig, "move target monitor"),
			CommitLatencyThreshold: r.move.MaxCommitLatency,
			Logger:                 r.logger.With("target", targetKey(target)),
		})
		if err != nil {
			for _, built := range results[:i] {
				_ = built.Close()
			}
			return err
		}
		results[i] = result
	}
	return r.applyAuroraResults(ctx, groups, results)
}

// detectNewHosts reports whether every target server is a new host: it holds
// less than dbconn.NewHostDataLimit bytes outside the tables this move writes
// (dbconn.UserDataBytes). The move's own tables are left out so a
// resumed move, whose targets hold the rows copied so far, reaches the same
// answer as the fresh one. A server that cannot be measured is not a new
// host: the move then runs as it would into a serving host.
//
// The measurement covers only the tables the target user can see. A user
// granted only some schemas does not see the others, so a server that holds
// data only in schemas the user was not granted counts as a new host. Target
// users are usually granted only the schemas they write to, so this is
// accepted.
func (r *Runner) detectNewHosts(ctx context.Context) bool {
	own := make(map[string]bool, len(r.sourceTables))
	for _, t := range r.sourceTables {
		own[t.TableName] = true
	}
	var total int64
	for _, group := range r.targetHosts() {
		schemas := make(map[string]bool, len(group.Indices))
		for _, i := range group.Indices {
			schemas[r.targets[i].Config.DBName] = true
		}
		target := r.targets[group.Indices[0]]
		bytes, err := r.userDataBytes(ctx, target.DB, func(schema, table string) bool {
			return schemas[schema] && own[table]
		})
		log := r.logger.With("target", targetKey(target))
		switch {
		case err != nil:
			log.Warn("could not measure the target server's data; treating it as a serving host", "error", err.Error())
			return false
		case bytes >= dbconn.NewHostDataLimit:
			log.Info("the target server already holds data; treating it as a serving host",
				"bytes", bytes, "limit", dbconn.NewHostDataLimit)
			return false
		}
		total += bytes
	}
	r.logger.Info("every target server is a new host: deferring secondary indexes and allowing more load on the targets",
		"hosts", len(r.targetHosts()), "bytes", total, "limit_per_host", dbconn.NewHostDataLimit)
	return true
}

// applyAuroraResults installs the targets' combined load signal and then
// sizes autoscaling from the same results. It takes ownership of every
// result's throttlers and monitor pool, including on failure.
func (r *Runner) applyAuroraResults(ctx context.Context, groups []host.Group, results []throttler.AuroraResult) error {
	var signals []throttler.Throttler
	var monitors []*sql.DB
	for _, result := range results {
		signals = append(signals, result.Throttlers...)
		if result.MonitorDB != nil {
			monitors = append(monitors, result.MonitorDB)
		}
	}
	if len(signals) > 0 {
		composite := throttler.NewMultiThrottler(signals...)
		if err := composite.Open(ctx); err != nil {
			for _, result := range results {
				_ = result.Close()
			}
			return err
		}
		r.throttler.Set(composite)
		r.monitorDBs = monitors
	}
	return r.setupAutoscaling(ctx, groups, results)
}

// setupAutoscaling derives thread counts from the targets (concurrency.Engage).
// results holds each host group's probe from setupThrottling. All targets must
// supply a usable signal before we override the configured thread counts;
// move's only policy difference from migration is conservative, lockstep
// scaling across targets (#1212), which Engage derives from the host groups.
func (r *Runner) setupAutoscaling(ctx context.Context, groups []host.Group, results []throttler.AuroraResult) error {
	var targets []concurrency.Target
	if !r.move.SkipAutoscaling {
		for i, group := range groups {
			target := r.targets[group.Indices[0]]
			targets = append(targets, concurrency.Target{
				DB:     target.DB,
				Aurora: results[i],
				Shards: len(group.Indices),
				Name:   targetKey(target),
			})
		}
	}
	// The throttler watches the targets and the copy readers read the
	// sources, so the readers scale on the applier queue alone, and are bounded
	// by the sources rather than the targets, unless a source is also a target
	// server.
	sourceConfigs := make([]*mysql.Config, len(r.sources))
	for i := range r.sources {
		sourceConfigs[i] = r.sources[i].config
	}
	targetConfigs := make([]*mysql.Config, len(r.targets))
	for i, target := range r.targets {
		targetConfigs[i] = target.Config
	}
	independentReads := host.Disjoint(sourceConfigs, targetConfigs)
	req := concurrency.Request{
		Targets:     targets,
		Sources:     len(r.sources),
		VCPUs:       r.auroraVCPUs,
		SourceVCPUs: r.sourceVCPUs,
		NewHosts:    r.newHosts,
		Logger:      r.logger,
	}
	if independentReads {
		// Disjoint has already refused a nil config, so every source groups.
		// Schemas on one source server share its checksum read budget.
		for _, group := range host.GroupConfigs(sourceConfigs) {
			req.ReadSources = append(req.ReadSources, concurrency.Source{
				DB:      r.sources[group.Indices[0]].db,
				Handles: len(group.Indices),
			})
		}
	}
	plan, err := concurrency.Engage(ctx, &r.move.Common, req)
	if err != nil {
		return err
	}
	// Small-instance mode sets the thread counts in the flags, so the copier
	// takes its start from them like a disengaged plan does.
	r.copyThreads, r.maxChecksumThreads = r.move.Threads, r.move.Threads
	if !plan.Engaged && !plan.SmallInstance {
		return nil
	}
	// Small-instance mode sets only the flush shape: plan.Copier() is zero.
	r.autoscale = plan.Copier()
	if plan.Engaged {
		r.copyThreads, r.maxChecksumThreads = plan.CopyReadStart, plan.MaxReadThreads
	}
	r.autoscale.IndependentReads = independentReads
	r.flushConcurrency, r.flushBatchSize = plan.FlushConcurrency, plan.FlushBatchSize
	return nil
}

func (r *Runner) fitReadThreadsToPools() error {
	if r.move.MaxConnections <= 0 {
		return nil
	}
	reserve := minChecksumPhaseReserve + max(0, len(r.sourceTables)-1)
	// Usually each source/target owns a distinct *sql.DB, even when hosts are
	// shared. A checksum worker reads a chunk from every source and every
	// distinct target handle at once, so a handle that serves as both a source
	// and a target is held twice by each worker. Targets reusing one handle
	// count once: the checker reads each distinct target handle once.
	uses := make(map[*sql.DB]int)
	for _, source := range r.sources {
		uses[source.db]++
	}
	targetHandles := make(map[*sql.DB]bool)
	for _, target := range r.targets {
		if !targetHandles[target.DB] {
			targetHandles[target.DB] = true
			uses[target.DB]++
		}
	}
	copies := 1
	for db, n := range uses {
		if db != nil {
			copies = max(copies, n)
		}
	}
	// Autoscaling can have a ceiling above its starting count. Checksum
	// workers draw connections up to that ceiling, so fit it as well without
	// changing the fixed pool budget inherited from --max-connections.
	ceiling := r.move.Threads
	if r.autoscale.Enabled {
		ceiling = max(r.move.Threads, r.maxChecksumThreads)
	}
	// Preserve at least one reader, matching migration; advisory control-plane
	// queries may queue when the requested budget cannot cover all headroom.
	start, ceiling := dbconn.ReadBoundsForPool(r.move.Threads, ceiling, r.move.MaxConnections, reserve, copies)
	if start != r.move.Threads {
		r.logger.Info("fitting read threads to the connection pool", "threads", start, "max_connections", r.move.MaxConnections, "reserved", reserve)
	}
	if r.autoscale.Enabled {
		r.maxChecksumThreads = ceiling
	}
	r.move.Threads = start

	// A copy reader holds one connection, on its chunk's source pool: unlike a
	// checksum worker it never reads a target.
	copyCeiling := r.copyThreads
	if r.autoscale.Enabled {
		copyCeiling = max(r.copyThreads, r.autoscale.MaxReadThreads)
	}
	copyStart, copyCeiling := dbconn.ReadBoundsForPool(r.copyThreads, copyCeiling, r.move.MaxConnections, reserve, 1)
	if copyStart != r.copyThreads {
		r.logger.Info("fitting copy read threads to the connection pool", "threads", copyStart, "max_connections", r.move.MaxConnections, "reserved", reserve)
	}
	if r.autoscale.Enabled {
		r.autoscale.MaxReadThreads = copyCeiling
	}
	r.copyThreads = copyStart
	return nil
}

// copierConfig is the configuration both copier constructions use (a fresh
// copy and a resume), so the copy's read bounds reach them the same way.
// Extracted so that wiring can be asserted without running a copy.
func (r *Runner) copierConfig() *copier.CopierConfig {
	return &copier.CopierConfig{
		Concurrency: r.copyThreads,
		Logger:      r.logger,
		Throttler:   r.throttler.Get(),
		Autoscale:   r.autoscale,
		MetricsSink: r.metricsSink,
		Applier:     r.applier, // Use the shared applier
	}
}

// checksumAutoscale is the checksum's scaling config. Its ceiling is the
// checksum's own, not the copy's (autoscale.MaxReadThreads), because shards
// sharing a server divide only the checksum's read bounds.
func (r *Runner) checksumAutoscale() checksum.AutoscaleConfig {
	return checksum.AutoscaleConfig{Enabled: r.autoscale.Enabled, MaxThreads: r.maxChecksumThreads}
}

// resumeDecision is decideResume's verdict on a target that failed the
// new-copy (post-setup) checks.
type resumeDecision int

const (
	// resumeCheckpoint: a checkpoint row exists and the resume pre-checks
	// pass — continue the interrupted move from it.
	resumeCheckpoint resumeDecision = iota
	// resumeFreshOwned: the checkpoint table exists but holds no row. Its name
	// (checkpointTableName) is unique to move, so only a move creates it —
	// transiently, after the target tables passed the empty-target validation
	// and before any row is copied. An empty one therefore means everything on
	// the target is a prior move attempt's partial copy that died before its
	// first checkpoint dump: safe to wipe and start fresh without --force. (A
	// migration's shared _spirit_checkpoint has a different name and never lands
	// here, so it can't trick move into wiping unrelated data.)
	resumeFreshOwned
	// resumeNone: nothing proves spirit owns the target rows — no checkpoint
	// table at all, one written by an incompatible version, or failing resume
	// pre-checks. The operator decides via --force.
	resumeNone
)

// decideResume reports how setupUnderLocks should treat a target that failed
// the new-copy checks: resume from its checkpoint, wipe it and start fresh
// (the empty-checkpoint state a run canceled before its first checkpoint dump
// leaves behind), or hand the decision to the operator (--force). A non-nil
// error means the probe itself failed transiently (don't act on it).
//
// The checkpoint is read before the resume pre-checks so that the
// empty-checkpoint recovery also fires when the pre-checks would fail (e.g.
// the source schema changed since the dead attempt): the target tables are
// about to be dropped and recreated, so their state cannot matter. This
// mirrors datasync, whose checkpoint table is treated as spirit-owned by its
// mere existence rather than a written row. The unique table name is
// load-bearing for both: migration's shared _spirit_checkpoint is NOT proof of
// a move, so move keys ownership on its own name (see checkpointTableName).
func (r *Runner) decideResume(ctx context.Context) (resumeDecision, error) {
	if _, err := r.checkpointTbl().ReadLatest(ctx); err != nil {
		switch {
		case errors.Is(err, checkpoint.ErrNotFound):
			return resumeFreshOwned, nil
		case checkpoint.IsIncompatible(err):
			// No checkpoint table, or a layout this version can't read.
			return resumeNone, nil
		default:
			return resumeNone, fmt.Errorf("could not read checkpoint to decide resume: %w", err)
		}
	}
	if err := r.runChecks(ctx, check.PhaseResume); err != nil {
		r.logger.Info("resume pre-checks failed", "reason", err)
		return resumeNone, nil
	}
	return resumeCheckpoint, nil
}

// wipeTargets drops the move's target tables (on every target) and the
// checkpoint table, so a fresh copy can proceed. Used by --force when the target
// cannot resume, and by the empty-checkpoint fresh-start recovery
// (resumeFreshOwned). The source is left untouched; so is the sentinel on
// targets[0] (a fresh copy recreates it idempotently).
func (r *Runner) wipeTargets(ctx context.Context) error {
	for i := range r.targets {
		for _, t := range r.sourceTables {
			if err := dbconn.ExecKillOnCancel(ctx, r.targets[i].DB, r.logger, "DROP TABLE IF EXISTS %n", t.TableName); err != nil {
				return fmt.Errorf("drop target table %q on target %d: %w", t.TableName, i, err)
			}
		}
	}
	return r.checkpointTbl().Drop(ctx) // Transient → DROP TABLE IF EXISTS
}

// dropStaleRevertTables drops any leftover <table>_revert tables on every
// target. A reverse-window rollback retires the former targets to their
// _revert form (check.RevertRetiredName); a later fresh move — and the reverse
// cutover itself — must clear those first so the retire RENAME cannot collide
// with a leftover. Safe because only a revert ever creates a _revert table.
func (r *Runner) dropStaleRevertTables(ctx context.Context) error {
	if len(r.sourceTables) == 0 {
		return nil
	}
	names := make([]string, 0, len(r.sourceTables))
	for _, t := range r.sourceTables {
		names = append(names, sqlescape.MustEscapeSQL("%n", check.RevertRetiredName(t.TableName)))
	}
	// One statement per target, and the targets at the same time: with many
	// targets, one DROP per table per target adds up to a long wait before a
	// reverse cutover can lock anything.
	stmt := "DROP TABLE IF EXISTS " + strings.Join(names, ", ")
	g, gctx := errgroup.WithContext(ctx)
	for i := range r.targets {
		g.Go(func() error {
			if _, err := r.targets[i].DB.ExecContext(gctx, stmt); err != nil {
				return fmt.Errorf("drop stale revert tables on target %d: %w", i, err)
			}
			return nil
		})
	}
	return g.Wait()
}

// maybeResumeReverseWindow takes over the run when a prior attempt reached the
// reverse window, rather than falling through to discovery/copy (which would
// re-copy the source's now-_old tables — the reported failure mode). It reads
// the checkpoint before any locks or discovery. Returns handled=true when it
// owns the run.
//
// Not yet handled: an interrupted reverse *cutover* (phase "reverting") leaves
// an ambiguous half-renamed state, so that surfaces as an ownership-ambiguous
// error for manual completion rather than an unsafe auto-resume. Phase
// "reverse_finalized" is different: ownership is already definitively back on
// the source and only idempotent cleanup remains, so it is retried.
func (r *Runner) maybeResumeReverseWindow(ctx context.Context) (bool, error) {
	rec, err := r.checkpointTbl().ReadLatest(ctx)
	if err != nil {
		// No usable checkpoint (fresh move, empty, or a layout this version
		// can't read) — not a reverse resume; let the normal flow decide
		// copy-resume vs fresh.
		return false, nil //nolint:nilerr
	}
	if rec.Phase != "" {
		// The row is past cutover: this process did not write it, but it
		// must not overwrite it with a copy-phase dump either. See
		// checkpointOwnedByReverseWindow.
		r.checkpointMu.Lock()
		r.checkpointOwnedByReverseWindow = true
		r.checkpointMu.Unlock()
	}
	switch rec.Phase {
	case phaseReverseWindow:
		r.logger.Warn("resuming an interrupted reverse window from checkpoint", "cutover_at", rec.CutoverAt)
		return true, r.resumeReverseWindow(ctx, rec)
	case phaseReverting:
		return true, fmt.Errorf("%w: a reverse cutover was interrupted (checkpoint phase=%q); resuming a partial rollback is not yet supported — complete it manually",
			status.ErrOwnershipAmbiguous, rec.Phase)
	case phaseReverseFinalized:
		// Ownership is already definitive: every former target was retired
		// before this phase was written. Only the idempotent cleanup that
		// follows it can have failed, so repeat exactly that.
		r.logger.Warn("resuming cleanup of a completed reverse cutover", "cutover_at", rec.CutoverAt)
		r.cutoverAt = rec.CutoverAt
		return true, newReverseWindow(r).finalizeReverse(ctx)
	default:
		return false, nil // phase "" (copy) — the normal flow handles resume/fresh
	}
}

// resumeReverseWindow rebuilds the reverse-window state from the checkpoint and
// re-enters the window. The reverse feeds restart from the checkpointed
// positions (the window keeps them current; see
// reverseWindow.checkpointPositions) and catch up whatever the source missed
// while the process was down.
//
// v1 note: no advisory locks are re-acquired here (a concurrent second restart
// of the same move is an operator error).
func (r *Runner) resumeReverseWindow(ctx context.Context, rec checkpoint.Record) error {
	var positions map[string]string
	if err := json.Unmarshal([]byte(rec.Position), &positions); err != nil {
		return fmt.Errorf("resume reverse window: parse stored positions: %w", err)
	}
	r.reversePositions = positions
	r.cutoverAt = rec.CutoverAt

	logical, err := r.reverseWindowLogicalTables(ctx)
	if err != nil {
		return err
	}
	if len(logical) == 0 {
		return fmt.Errorf("resume reverse window: found no retired (_old) source tables to resume from")
	}
	// Rebuild every source's table list (all source shards hold the same
	// logical tables; sources[0] was the canonical one the names came from).
	for si := range r.sources {
		src := &r.sources[si]
		src.tables = make([]*table.TableInfo, 0, len(logical))
		for _, name := range logical {
			// Only the name is read downstream (buildFeed derives the _old source
			// and real target TableInfos itself), so no SetInfo — the logical table
			// no longer exists on the source under this name.
			src.tables = append(src.tables, table.NewTableInfo(src.db, src.config.DBName, name))
		}
	}
	r.sourceTables = r.sources[0].tables
	// This path runs no check scope, and the reverse feeds subscribe these
	// tables, so refuse unsupported names before starting them. (The source
	// schema objects check runs when the window is entered; see
	// reverseWindow.run.)
	if err := check.UnsupportedNameError(r.checkResources()); err != nil {
		return fmt.Errorf("resume reverse window: %w", err)
	}

	return newReverseWindow(r).run(ctx)
}

// reverseWindowLogicalTables recovers the logical names of the moved tables when
// resuming a reverse window: the forward cutover renamed each to <name>_old on
// the source, so it lists those (base tables only: a view named <name>_old is
// not a retired table) and strips the suffix. When an explicit table
// list was supplied it is used to filter (ignoring unrelated _old tables).
func (r *Runner) reverseWindowLogicalTables(ctx context.Context) ([]string, error) {
	src := &r.sources[0]
	rows, err := src.db.QueryContext(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE' AND table_name LIKE '%\\_old'",
		src.config.DBName)
	if err != nil {
		return nil, fmt.Errorf("resume reverse window: list retired source tables: %w", err)
	}
	defer utils.CloseAndLog(rows)
	wanted := make(map[string]bool, len(r.move.SourceTables))
	for _, t := range r.move.SourceTables {
		wanted[t] = true
	}
	var logical []string
	for rows.Next() {
		var oldName string
		if err := rows.Scan(&oldName); err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(oldName, "_old")
		if len(wanted) > 0 && !wanted[name] {
			continue // an unrelated _old table, not part of this move
		}
		logical = append(logical, name)
	}
	return logical, rows.Err()
}

// buildReplClients constructs one change source per source server, all
// sharing r.applier. resumePositions is the checkpoint's per-source position
// map when resuming (keyed by sourceKey), or nil for a fresh copy. Each
// source's client is selected by change.NewAutoClient: a resumed source stays
// in the coordinate scheme its checkpointed position was written in, and a
// fresh one uses GTIDs whenever that server has them enabled. The selection
// is per source, so an N:M move whose shards disagree on GTID support simply
// runs each shard's feed in that shard's own scheme.
func (r *Runner) buildReplClients(ctx context.Context, resumePositions map[string]string) error {
	r.logger.Debug("Setting up repl clients", "sourceCount", len(r.sources))
	for i := range r.sources {
		src := &r.sources[i]
		client, err := change.NewAutoClient(ctx, src.db, src.config.Addr, src.config.User, src.config.Passwd, r.applier, r.replClientConfig(src), resumePositions[src.sourceKey()])
		if err != nil {
			return fmt.Errorf("source %d: %w", i, err)
		}
		src.replClient = client
	}
	return nil
}

// replClientConfig is a source feed's change-client config, including the
// load signal and flush shape setupThrottling derived.
func (r *Runner) replClientConfig(src *sourceInfo) *change.ClientConfig {
	replConfig := change.NewClientDefaultConfig()
	replConfig.Logger = r.logger
	replConfig.CancelFunc = r.fatalError
	replConfig.DDLFilterSchema = src.config.DBName
	replConfig.DDLFilterTables = r.move.SourceTables
	replConfig.DBConfig = r.dbConfig
	replConfig.UnderLoad = func() bool { return throttler.GradualOnly(r.throttler.Get()).IsThrottled() }
	replConfig.FlushConcurrency, replConfig.BatchSize = r.flushConcurrency, r.flushBatchSize
	return replConfig
}

func (r *Runner) newCopy(ctx context.Context) error {
	// Starting fresh: build each source's change source by probing the server
	// (no checkpoint positions to inherit a coordinate scheme from).
	if err := r.buildReplClients(ctx, nil); err != nil {
		return err
	}
	// Clear any leftover _revert tables from an earlier
	// reverse-window rollback on these targets, so this run's own reverse
	// cutover can retire the targets without colliding (and so they don't
	// linger). Only on the fresh path — a resume must not drop tables.
	if err := r.dropStaleRevertTables(ctx); err != nil {
		return err
	}
	// For each table, fetch the CREATE TABLE statement from the source and run it on the target.
	if err := r.createTargetTables(ctx); err != nil {
		return err
	}

	// Create the sentinel on targets[0], alongside the checkpoint, so all of
	// move's coordination tables live in one place (the source tables are
	// renamed out of the way at cutover). Only the fresh-copy path creates it;
	// a resume never does, and does not need to — the sentinel lives on the
	// target, so it simply survives, and a resumed deferred move blocks on it
	// again in sentinel.Wait below (see flags.Cutover.WaitsOnSentinel). If the
	// operator dropped it before the resume, the resumed move cuts over
	// without waiting, matching migrate.
	// Creation is idempotent (CREATE IF NOT EXISTS) so that a concurrent
	// existence probe never sees it absent — see
	// TestCreateSentinelTableIdempotent.
	if r.move.DeferCutOver {
		if err := sentinel.Create(ctx, r.targets[0].DB); err != nil {
			return err
		}
	}

	// Create checkpoint on the first target
	if err := r.createCheckpointTable(ctx); err != nil {
		return err
	}

	if err := r.buildChunkers(); err != nil {
		return err
	}

	// Create a copier that reads from the multi chunker and uses the shared applier.
	var err error
	r.copier, err = copier.NewCopier(r.copyChunker, r.copierConfig())
	if err != nil {
		return err
	}

	// Then open the multi chunker.
	if err := r.copyChunker.Open(); err != nil {
		return err
	}

	// Start all replication clients.
	for i := range r.sources {
		if err := r.sources[i].replClient.Start(ctx); err != nil {
			return fmt.Errorf("failed to start repl client for source %d: %w", i, err)
		}
	}

	return nil
}

// buildChunkers builds the copy and checksum chunkers — one of each per source
// table, combined into a multi chunker — and subscribes each source's change
// feed to its copy chunker. Both the fresh and the resume path call it; the
// caller opens the copy chunker at its own position, and runChecksum opens the
// checksum chunker.
func (r *Runner) buildChunkers() error {
	copyChunkers := make([]table.Chunker, 0, len(r.sources)*len(r.sourceTables))
	checksumChunkers := make([]table.Chunker, 0, len(r.sources)*len(r.sourceTables))
	for i := range r.sources {
		for _, tbl := range r.sources[i].tables {
			// TargetChunkTime is left unset: the time signal is a constant
			// (table.ChunkerDefaultTarget), not a per-run knob.
			chunkerCfg := table.ChunkerConfig{
				Logger: r.logger,
			}
			// Move always uses the buffered copier, which reads rows into client
			// memory; size the copy chunker by an in-memory byte budget rather than
			// copy time, whose signal collapses under write-side backpressure. The
			// checksum runs server-side and keeps the time signal.
			copyChunkerCfg := chunkerCfg
			copyChunkerCfg.TargetChunkBytes = r.move.TargetChunkSize
			copyChunker, err := table.NewChunker(tbl, copyChunkerCfg)
			if err != nil {
				return err
			}
			if err := r.sources[i].replClient.AddSubscription(tbl, nil, copyChunker); err != nil {
				return err
			}
			checksumChunker, err := table.NewChunker(tbl, chunkerCfg)
			if err != nil {
				return err
			}
			copyChunkers = append(copyChunkers, copyChunker)
			checksumChunkers = append(checksumChunkers, checksumChunker)
		}
	}
	r.chunkerMu.Lock()
	r.copyChunker = table.NewMultiChunker(copyChunkers...)
	r.chunkerMu.Unlock()
	r.checksumChunker = table.NewMultiChunker(checksumChunkers...)
	return nil
}

// checkpointTbl returns a handle to the checkpoint table on the first target
// (targets[0]) by convention. Targets are sorted in Run() so targets[0] is
// stable across a stop and a later resume. Move uses a per-run (non-shared)
// table that it owns outright.
func (r *Runner) checkpointTbl() *checkpoint.Table {
	// targets[0].DB is connected to that target's schema, so the checkpoint
	// table lands there — no schema is threaded in.
	return checkpoint.NewTable(r.targets[0].DB, checkpointTableName, checkpoint.Transient)
}

// createCheckpointTable creates the checkpoint table on the first target
// (targets[0]) by convention. Targets are sorted in Run() so targets[0] is
// stable across a stop and a later resume.
func (r *Runner) createCheckpointTable(ctx context.Context) error {
	if err := r.checkpointTbl().Create(ctx); err != nil {
		return err
	}
	tgt0 := &r.targets[0]
	r.checkpointTable = table.NewTableInfo(tgt0.DB, tgt0.Config.DBName, checkpointTableName)
	return nil
}

func (r *Runner) Run(ctx context.Context) (retErr error) {
	ctx, end := r.lifecycle.Begin(ctx)
	defer end(&retErr)
	r.status.SetMetricsSink(r.metricsSink, r.logger)
	r.status.Begin()
	bi := buildinfo.Get()
	r.logger.Info("Starting table move",
		"version", bi.Version,
		"commit", bi.Commit,
		"build-date", bi.Date,
		"go", bi.GoVer,
		"dirty", bi.Modified,
	)

	if r.move.ReverseWindow > 0 && len(r.move.SourceDSNs) > 1 {
		// A sharded source reverses as an M:N feed: rows flowing back from the
		// targets are routed to the source shard whose key range contains the
		// row's hash. That routing needs the source shard layout and the source
		// keyspace's sharding metadata, so both are required up front — failing
		// here, before any copy, rather than after the forward cutover when the
		// reverse feed is actually built.
		if r.move.ReverseShardingProvider == nil {
			return fmt.Errorf("--reverse-window with a sharded source (%d source shards) requires a ReverseShardingProvider to route reverse writes", len(r.move.SourceDSNs))
		}
		if len(r.move.SourceKeyRanges) != len(r.move.SourceDSNs) {
			return fmt.Errorf("--reverse-window with a sharded source requires one SourceKeyRanges entry per source DSN, got %d ranges for %d sources", len(r.move.SourceKeyRanges), len(r.move.SourceDSNs))
		}
		if err := applier.ValidateKeyRanges(r.move.SourceKeyRanges); err != nil {
			return fmt.Errorf("--reverse-window source key ranges are invalid: %w", err)
		}
	}

	r.dbConfig = dbconn.NewDBConfig()
	// ForceKill is now true by default in NewDBConfig(), no need to set explicitly.
	// Worker counts do not grow the configured connection pools.
	r.move.Common.ApplyTo(r.dbConfig)
	r.move.Cutover.ApplyTo(r.dbConfig)

	// Build the list of source DSNs. If SourceDSNs is set (N:M), use it.
	// Otherwise, use SourceDSN as the single source (backward compat).
	sourceDSNs := r.move.SourceDSNs
	if len(sourceDSNs) == 0 {
		sourceDSNs = []string{r.move.SourceDSN}
	}
	// A DSN's own requirePQTLS is enforced by the driver on its SQL
	// connections, but the binlog clients (the forward feed reads the sources,
	// the reverse feed the target) take their TLS config from r.dbConfig, so
	// carry it there before any connection or client is built.
	if slices.ContainsFunc(slices.Concat(sourceDSNs, []string{r.move.TargetDSN}), dbconn.DSNRequiresPQTLS) {
		r.dbConfig.RequirePQTLS = true
	}

	// Open connections to all sources. The close is registered before the
	// first connect, so a failure at source i still closes sources 0..i-1.
	// A connection still checked out is logged, not returned: the move may
	// already have cut over, and the leak does not undo that.
	r.sources = make([]sourceInfo, len(sourceDSNs))
	defer func() {
		for i := range r.sources {
			if r.sources[i].db == nil {
				continue
			}
			if err := dbconn.ClosePool(r.sources[i].db, fmt.Sprintf("source %d", i)); err != nil {
				r.logger.Error("closing a source pool failed", "error", err)
			}
		}
	}()
	for i, dsn := range sourceDSNs {
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return fmt.Errorf("failed to parse source DSN %d: %w", i, err)
		}
		db, err := dbconn.New(dsn, r.dbConfig)
		if err != nil {
			return fmt.Errorf("failed to connect to source %d: %w", i, err)
		}
		r.sources[i] = sourceInfo{db: db, config: cfg, dsn: dsn}
		// Attach this shard's key range BEFORE the sort below, so it stays
		// with its DSN (SourceKeyRanges is parallel to the caller's SourceDSNs
		// order, not the sorted order).
		if i < len(r.move.SourceKeyRanges) {
			r.sources[i].keyRange = r.move.SourceKeyRanges[i]
		}
	}
	// Sort sources by sourceKey (addr/dbname) for deterministic ordering.
	// sources[0] is the canonical source we read the table list and SHOW
	// CREATE TABLE from and the db handle the copier is constructed with, so
	// its identity must be stable across runs even if the caller constructed
	// SourceDSNs from a map. Sorting by addr/dbname rather than raw DSN
	// ensures stability across credential rotations or DSN parameter
	// reordering. (The checkpoint itself now lives on targets[0].)
	slices.SortFunc(r.sources, func(a, b sourceInfo) int {
		return strings.Compare(a.sourceKey(), b.sourceKey())
	})

	// If targets are already configured (e.g., for resharding), use them.
	// Otherwise, create a single target from TargetDSN (for simple 1:1 moves).
	if len(r.move.Targets) > 0 {
		// Clone so the sort below does not reorder the caller's slice.
		r.targets = slices.Clone(r.move.Targets)
		r.logger.Info("Using pre-configured targets", "count", len(r.targets))
	} else {
		targetConfig, err := mysql.ParseDSN(r.move.TargetDSN)
		if err != nil {
			return err
		}
		db, err := dbconn.New(r.move.TargetDSN, r.dbConfig)
		if err != nil {
			return err
		}
		r.targets = []applier.Target{{
			KeyRange: "0",
			DB:       db,
			Config:   targetConfig,
		}}
		r.logger.Debug("Created single target from TargetDSN")
	}
	// Apply the same exact budget to caller-supplied target handles too.
	for _, target := range r.targets {
		if target.DB != nil {
			dbconn.SetPoolSize(target.DB, r.move.MaxConnections)
		}
	}
	// Sort targets by targetKey (addr/dbname/keyrange) for deterministic
	// ordering. The checkpoint is written to targets[0], so the order must be
	// stable across runs even if the caller constructed Targets from a map.
	// The applier routes by key range, so slice order is otherwise
	// irrelevant to which target a row lands on.
	slices.SortFunc(r.targets, func(a, b applier.Target) int {
		return strings.Compare(targetKey(a), targetKey(b))
	})

	sourceDBs := make([]*sql.DB, len(r.sources))
	for i := range r.sources {
		sourceDBs[i] = r.sources[i].db
	}
	targetDBs := make([]*sql.DB, len(r.targets))
	for i := range r.targets {
		targetDBs[i] = r.targets[i].DB
	}
	if err := dbconn.RequireDifferentDatabases(ctx, sourceDBs, targetDBs); err != nil {
		return err
	}

	// If a prior run reached the reverse window (or a reverse cutover), resume
	// that here instead of the normal discovery/copy path. The forward cutover
	// renamed the source tables to _old, so the normal path would otherwise
	// treat them as fresh data and re-copy them. This must run before the
	// revert-marker pre-flight guard, since a resumed window legitimately honors
	// a marker created before the crash.
	if handled, err := r.maybeResumeReverseWindow(ctx); err != nil {
		return err
	} else if handled {
		return nil
	}

	// Pre-flight: refuse to start if a revert marker is already present on
	// targets[0]. It means a prior reverse-window move on this target requested a
	// rollback and did not complete cleanly, so the target is in an unknown state
	// — starting a new move on top of it is unsafe. (The marker is otherwise
	// created only during a reverse window and dropped by its terminal action.)
	if err := r.assertNoRevertMarker(ctx, "pre-flight"); err != nil {
		return err
	}
	// Discovery is read-only: preflight checks plus building the per-source
	// table lists (which the advisory lock names below are derived from).
	if err := r.setupDiscovery(ctx); err != nil {
		return err
	}

	if len(r.sourceTables) == 0 {
		// Because this is called from orchestration, there might be a bug where
		// it is asked to move *no tables*. Since there are no tables,
		// there is no:
		// - copier, replication changes
		// - advisory lock
		// - cutover step
		//
		// But the caller will still want their cutoverFunc called. So we do that
		// and then exit.
		//
		// No post-setup or resume check runs on this path, so run the target
		// schema-objects check here: with no tables there is no table trigger
		// to match, but a target event (or a trigger on a leftover checkpoint
		// table) is still refused before the cutover callback.
		if err := check.TargetSchemaObjectsError(ctx, r.checkResources()); err != nil {
			return err
		}
		r.logger.Info("No tables to copy, proceeding directly to cutover")
		if err := r.status.DoContext(ctx, status.CutOver, func() error {
			if r.cutoverFunc == nil {
				return nil
			}
			return r.cutoverFunc(ctx)
		}); err != nil {
			return err
		}
		r.logger.Info("Move operation complete.")
		return nil
	}

	// Take an advisory lock on each source to prevent concurrent DDL.
	var advisoryLocks []*dbconn.AdvisoryLock
	for i := range r.sources {
		lock, err := dbconn.NewAdvisoryLock(ctx, r.sources[i].dsn, r.sources[i].tables, r.dbConfig, r.logger)
		if err != nil {
			for _, acquiredLock := range advisoryLocks {
				if closeErr := acquiredLock.Close(); closeErr != nil {
					r.logger.Error("failed to release advisory lock after acquisition failure", "error", closeErr)
				}
			}
			return fmt.Errorf("failed to acquire advisory lock on source %d: %w", i, err)
		}
		advisoryLocks = append(advisoryLocks, lock)
	}
	defer func() {
		for _, lock := range advisoryLocks {
			if err := lock.Close(); err != nil {
				r.logger.Error("failed to release advisory lock", "error", err)
			}
		}
	}()

	// Now that the locks are held, run the rest of setup. It includes steps
	// that modify the target (the resume path deletes rows above the
	// checkpointed watermark; --force drops the target tables), which must
	// never race with another spirit process moving the same sources: a
	// concurrent invocation has to die on the lock above before it can touch
	// the first run's target.
	if err := r.setupUnderLocks(ctx); err != nil {
		return err
	}

	r.startBackgroundRoutines(ctx)
	defer r.stopStatisticsUpdates()
	// A resume after the copy never turns the watermark optimization on: the
	// copier does not run, so no key is above its position and every change
	// must be applied.
	if !r.copyComplete.Load() {
		if err := r.setWatermarkOptimizationAll(ctx, true); err != nil {
			return err
		}
		if err := r.runCopy(ctx); err != nil {
			return err
		}
	}
	r.stopStatisticsUpdates()

	// Disable both watermark optimizations so that all changes can be flushed.
	// For non-memory-comparable PKs this also drains the buffered map and
	// switches the subscription into FIFO queue mode (see
	// pkg/change/subscription_buffered.go), so the call can return an error.
	if err := r.setWatermarkOptimizationAll(ctx, false); err != nil {
		return err
	}
	if err := r.flushAllReplClients(ctx); err != nil {
		return err
	}

	r.logger.Info("All tables copied successfully")

	// Post-copy phase: drain the binlog, restore secondary indexes,
	// ANALYZE TABLE, run the initial checksum. While the sentinel blocks
	// cutover, waitOnSentinelTable runs a continuous checksum loop in the
	// background — see docs/move.md for the two-checksum model.
	if err := r.postCopyPhase(ctx); err != nil {
		return err
	}
	r.logger.Info("Initial checksum completed successfully")

	// Block on the sentinel via the shared sentinel.Wait (poll/timeout timing
	// lives in the sentinel package). The continuous-checksum lifecycle and
	// watermark invalidation are move-specific (multi-source feeds;
	// invalidateChecksumWatermark blanks the whole per-move checkpoint table),
	// so they are injected as callbacks. See pkg/sentinel. Whether to wait at
	// all is shared with migrate (flags.Cutover.WaitsOnSentinel): only a
	// deferred move waits, so a sentinel left behind by another run never
	// holds a cutover nobody deferred.
	sentinelExists := func(ctx context.Context) (bool, error) { return sentinel.Exists(ctx, r.targets[0].DB) }
	if !r.move.WaitsOnSentinel() {
		sentinel.WarnIfIgnored(ctx, sentinelExists, r.logger)
	} else {
		if err := r.status.DoContext(ctx, status.WaitingOnSentinelTable, func() error {
			return sentinel.Wait(ctx, sentinel.WaitConfig{
				Exists:              sentinelExists,
				RunChecksum:         r.runContinuousChecksum,
				InvalidateWatermark: r.invalidateChecksumWatermark,
				Logger:              r.logger,
			})
		}); err != nil {
			return err
		}
		r.logger.Info("Sentinel released, starting cutover")
	}

	if r.move.ReverseWindow > 0 {
		// From here the reverse window is the sole writer of the checkpoint row,
		// so stop the periodic checkpoint dumper first — otherwise it would
		// clobber the reverse-window phase / revert flag with a copy-phase row.
		r.stopWatchTask()
	}
	// Create a cutover.
	if err := r.status.DoContext(ctx, status.CutOver, func() error {
		cutoverSources := make([]CutOverSource, len(r.sources))
		for i := range r.sources {
			cutoverSources[i] = CutOverSource{
				DB:         r.sources[i].db,
				ReplClient: r.sources[i].replClient,
				Tables:     r.sources[i].tables,
			}
		}
		cutover, err := NewCutOver(cutoverSources, nil, r.dbConfig, r.logger)
		if err != nil {
			return err
		}
		cutover.SetLockTimeout(r.move.CutoverLockTimeout)
		cutover.renameRetryWait = cmp.Or(r.tunables.renameRetryWait, defaultRenameRetryWait)
		if r.cutoverResultFunc != nil || r.cutoverFunc != nil {
			cutover.SetCutoverWithResult(r.runForwardCutoverCallback)
		}
		// The change feeds do not see every schema change (for example DDL run
		// with sql_log_bin=0), so check the source schemas again under the
		// cutover's table locks, before traffic is switched.
		cutover.SetChecksUnderLock(func(ctx context.Context) error {
			return r.runChecks(ctx, check.PhaseCutoverLocked)
		})
		cutover.SetPreSwitch(func(ctx context.Context) error {
			// Carry the counters over before the reverse-feed positions are
			// captured, so a reverse feed never reads spirit's own ALTER.
			if err := r.carryAutoIncrementsToTargets(ctx); err != nil {
				return err
			}
			if r.move.ReverseWindow > 0 {
				// Capture before the switch can accept target writes.
				return captureReverseWindow(ctx, r)
			}
			return nil
		})
		if r.move.ReverseWindow > 0 {
			// Persist the captured positions once the traffic switch succeeds.
			cutover.SetPostSwitch(func(ctx context.Context) error { return persistReverseWindow(ctx, r) })
		}
		// Pre-cutover: refuse to switch traffic if a revert has been requested (a
		// marker appeared on targets[0] during the copy). Cutting over only to
		// immediately roll back is pointless — abort while the source is still live.
		if err := r.assertNoRevertMarker(ctx, "pre-cutover"); err != nil {
			return err
		}
		if err := cutover.Run(ctx); err != nil {
			return err
		}
		r.lifecycle.MarkDurableMutation()
		return nil
	}); err != nil {
		return err
	}

	if r.move.ReverseWindow > 0 {
		// Hold the reverse window keeping the source current, then complete
		// forward (retire the source) or roll back. The checkpoint is dropped by
		// the terminal action, not here.
		err := newReverseWindow(r).run(ctx)
		return err
	}

	// Delete checkpoint table from targets[0]. The cutover has committed, so
	// the move has succeeded even if ctx is cancelled from here on. Drop on a
	// detached, bounded context: with ctx, a cancel that arrived during the
	// cutover would report the committed move as failed and leave a
	// checkpoint for a move that is already done (issue #1338).
	cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), postCutoverCleanupTimeout)
	defer cancelCleanup()
	tgt0 := &r.targets[0]
	if err := dbconn.Exec(cleanupCtx, tgt0.DB, "DROP TABLE IF EXISTS %n", checkpointTableName); err != nil {
		return err
	}
	r.logger.Info("Move operation complete.")
	return nil
}

// carryAutoIncrementsToTargets raises each target table's AUTO_INCREMENT
// counter to at least the source's, so the target does not reissue ids the
// source has already issued once traffic moves to it. It runs under the source
// locks, after the final flush and before the traffic switch. See
// carryAutoIncrement.
func (r *Runner) carryAutoIncrementsToTargets(ctx context.Context) error {
	for _, t := range r.sourceTables {
		from := make([]autoIncrementTable, len(r.sources))
		for i, src := range r.sources {
			from[i] = autoIncrementTable{db: src.db, schema: src.config.DBName, name: t.TableName}
		}
		to := make([]autoIncrementTable, len(r.targets))
		for i, target := range r.targets {
			to[i] = autoIncrementTable{db: target.DB, schema: target.Config.DBName, name: t.TableName}
		}
		if err := carryAutoIncrement(ctx, r.logger, from, to); err != nil {
			return fmt.Errorf("carry AUTO_INCREMENT of %s to the targets: %w", t.TableName, err)
		}
	}
	return nil
}

// startBackgroundRoutines starts the background routines needed for monitoring.
// This includes table statistics updates and periodic binlog flushing.
func (r *Runner) startBackgroundRoutines(ctx context.Context) {
	// Start routines in table and replication packages to
	// Continuously update the min/max and estimated rows
	// and to flush the binary log position periodically.
	// The statistics updates are stopped when the copier
	// finishes (see stopStatisticsUpdates).
	statsCtx, statsCancel := context.WithCancel(ctx)
	var stats sync.WaitGroup
	for i := range r.sources {
		for _, tbl := range r.sources[i].tables {
			stats.Go(func() {
				tbl.AutoUpdateStatistics(statsCtx, cmp.Or(r.tunables.tableStatUpdateInterval, defaultTableStatUpdateInterval), r.logger)
			})
		}
		r.sources[i].replClient.StartPeriodicFlush(ctx, change.DefaultFlushInterval)
	}
	r.stopStats = func() {
		statsCancel()
		stats.Wait()
	}

	// Start go routines for checkpointing and dumping status. The returned
	// wait function is invoked from Close() so we can be sure no late
	// checkpoint INSERT lands after teardown begins. They run under a child
	// context so reverse-window mode can stop them independently of Run's ctx
	// (see stopWatchTask).
	bgCtx, bgCancel := context.WithCancel(ctx)
	r.bgCancel = bgCancel
	r.watchTaskWait = status.WatchTask(bgCtx, r, r.logger)
}

// stopStatisticsUpdates stops the source tables' statistics updates and waits
// for them to exit. Idempotent. Run stops them once the copy completes, as
// migration does when its checksum starts. The optimistic chunker refreshes
// stale statistics itself when it reaches the end of a table; the composite
// chunker does not, so its progress after the copy is against the estimate
// the copy ended with. The forward cutover renames the source tables away,
// and in reverse-window mode Run does not return until the window closes, so
// updates left running would fail against the renamed tables for the whole
// window. Run also defers a call, so that on an early return no update is
// still running when it closes the source pools.
func (r *Runner) stopStatisticsUpdates() {
	if r.stopStats != nil {
		r.stopStats()
		r.stopStats = nil
	}
}

// stopWatchTask stops the background status/checkpoint dumper and waits for it
// to exit. Idempotent. Reverse-window mode calls it before cutover so the
// reverse window owns the checkpoint row exclusively — no periodic dump can
// clobber the reverse-window phase or the revert flag. Close() then skips the
// dumper because watchTaskWait is cleared.
func (r *Runner) stopWatchTask() {
	if r.bgCancel != nil {
		r.bgCancel()
		r.bgCancel = nil
	}
	if r.watchTaskWait != nil {
		r.watchTaskWait()
		r.watchTaskWait = nil
	}
}

// assertNoRevertMarker fails if the revert marker is present on targets[0].
// Called at pre-flight and pre-cutover (phase names the caller): a marker there
// means a reverse-window rollback is pending, or a prior reverse-window move did
// not complete, so neither starting a move nor cutting over makes sense.
func (r *Runner) assertNoRevertMarker(ctx context.Context, phase string) error {
	present, err := revertMarkerExists(ctx, r.targets[0].DB)
	if err != nil {
		return fmt.Errorf("%s: could not check for revert marker on targets[0]: %w", phase, err)
	}
	if present {
		return fmt.Errorf("%s: revert marker %q is present on targets[0]; a reverse-window rollback is pending or a prior move did not complete — investigate and drop it before proceeding", phase, revertMarkerName)
	}
	return nil
}

// fatalError is the callback provided to the replication client.
// It is called when a DDL change is detected on a subscribed table
// (contract.FatalReasonSchemaChange), when a fatal stream error occurs
// (contract.FatalReasonStreamError), or when the periodic flush fails to apply
// changes (contract.FatalReasonFlushError). The replication client may perform
// its own logging either before or after invoking this callback, and DDL
// logging may be skipped entirely if this callback returns false.
//
// The return value indicates whether the replication client should treat
// the condition as fatal and stop the replication stream. It returns true
// when the error should be treated as fatal (and replication should be
// terminated and cleaned up), and false when the error should not be treated
// as fatal (in which case the client may continue without logging the DDL).
//
// The policy (cutover guard, checkpoint invalidation, abort cause) is shared
// with migration: see runtime.FatalGate.Trip. fatalError is safe to call
// concurrently — every source's repl client is wired to this same callback.
func (r *Runner) fatalError(reason contract.FatalReason) bool {
	return r.fatal.Trip(reason, runtime.FatalTarget{
		Noun:    "move",
		Tracker: &r.status,
		Logger:  r.logger,
		DropCheckpoint: func(ctx context.Context) error {
			// checkpointTable is nil if the feed fails during early setup,
			// before createCheckpointTable runs.
			if r.checkpointTable == nil || len(r.targets) == 0 || r.targets[0].DB == nil {
				return nil
			}
			return r.checkpointTbl().Drop(ctx)
		},
		Lifecycle: &r.lifecycle,
	})
}

// Status returns the periodic report on the whole move: a header line plus one
// indented row per subsystem (see runtime.Snapshot.Status).
func (r *Runner) Status() string {
	return r.snapshot(r.status.Get()).Status()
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

// checkResources describes this move for both full and pre-wipe validation.
func (r *Runner) checkResources() check.Resources {
	sources := make([]check.Endpoint, len(r.sources))
	for i := range r.sources {
		sources[i] = check.Endpoint{
			DB:     r.sources[i].db,
			Config: r.sources[i].config,
			Tables: r.sources[i].tables,
		}
	}
	return check.Resources{
		Runtime:         check.Move,
		Sources:         sources,
		Targets:         r.targets,
		SourceTables:    r.sourceTables,
		CheckpointTable: checkpointTableName,
		Options:         check.Options{MoveEverything: len(r.move.SourceTables) == 0},
	}
}

func (r *Runner) runChecks(ctx context.Context, scope check.Phase, exclude ...string) error {
	return check.RunChecks(ctx, r.checkResources(), r.logger, scope, exclude...)
}

// restoreSecondaryIndexes restores any secondary indexes that were deferred during table creation.
// This function is always called (on serving hosts too) to handle
// checkpoint resume scenarios. A resume keeps whichever indexes the target
// has and never drops any: a checkpoint has no checksum watermark during the
// copy, while this function runs, after it finishes until the checksum
// records one, and during the sentinel wait (which clears it), so a resume
// cannot tell a copy in progress from indexes already restored.
// It uses statement.GetMissingSecondaryIndexes to compare source and target
// schemas and generate a single ALTER TABLE statement for all missing indexes per table.
// Targets are processed in parallel, grouped by hostname to avoid overloading any single MySQL instance.
func (r *Runner) restoreSecondaryIndexes(ctx context.Context) error {
	r.logger.Info("Checking for deferred secondary indexes to restore")

	hostGroups := r.targetHosts()

	r.logger.Info("Parallelizing index restoration across hosts",
		"hostCount", len(hostGroups),
		"targetCount", len(r.targets))

	if err := host.Each(ctx, hostGroups, func(ctx context.Context, group host.Group) error {
		return r.restoreIndexesForTargets(ctx, group.Host.String(), group.Indices)
	}); err != nil {
		return err
	}
	r.logger.Info("Completed restoring all secondary indexes")
	return nil
}

// analyzeTargetTables runs ANALYZE TABLE on every moved table of every target.
// The target servers are analyzed at the same time, and the targets that
// share a server one after another, like restoreSecondaryIndexes: a move with
// many shards issues one statement per table per shard, so running them all
// in one sequence made this phase scale with the shard count rather than with
// the shards on one server.
func (r *Runner) analyzeTargetTables(ctx context.Context) error {
	hosts := r.targetHosts()
	r.logger.Info("Running ANALYZE TABLE",
		"tables", len(r.sourceTables),
		"targets", len(r.targets),
		"hosts", len(hosts),
	)
	started := time.Now()
	if err := host.Each(ctx, hosts, func(ctx context.Context, group host.Group) error {
		for _, i := range group.Indices {
			for _, tbl := range r.sourceTables {
				// Unqualified on the target's DB: the source schema does not
				// exist on a cross-cluster target (and breaks through a
				// vtgate). See dbconn.AnalyzeTable.
				// The servers run at once, so the target goes in the retry and
				// non-OK warnings too, not only in the final error.
				if err := dbconn.AnalyzeTable(ctx, r.targets[i].DB, r.logger.With("target", i), "", tbl.TableName); err != nil {
					return fmt.Errorf("failed to analyze table %s on target %d: %w", tbl.TableName, i, err)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	r.logger.Info("Completed ANALYZE TABLE on every target", "duration", time.Since(started))
	return nil
}

// restoreIndexesForTargets restores secondary indexes for a group of targets on the same host.
// This is called as part of parallel processing in restoreSecondaryIndexes.
func (r *Runner) restoreIndexesForTargets(ctx context.Context, host string, targetIndices []int) error {
	r.logger.Debug("Starting index restoration for host",
		"host", host,
		"targetCount", len(targetIndices))
	// For each source table, compare with targets on this host and restore missing indexes
	for _, tbl := range r.sourceTables {
		// Get CREATE TABLE statement from source
		var sourceCreateStmt string
		// All sources have identical schemas (enforced by the source_schema_consistency
		// check at PhasePostSetup), so use sources[0].
		row := r.sources[0].db.QueryRowContext(ctx, fmt.Sprintf("SHOW CREATE TABLE %s", tbl.QuotedTableName))
		var tableName string
		if err := row.Scan(&tableName, &sourceCreateStmt); err != nil {
			return fmt.Errorf("failed to get CREATE TABLE for source %s: %w", tbl.TableName, err)
		}

		// Process each target on this host sequentially
		// We re-evaluate what is missing per-target, because in resume scenarios we could have a failure
		// in this restore function. We need to be able to pick up where we left off,
		// which includes that some work may already be complete.
		for _, targetIdx := range targetIndices {
			target := r.targets[targetIdx]

			// Get CREATE TABLE statement from target
			var targetCreateStmt, targetTableName string
			targetRow := target.DB.QueryRowContext(ctx, fmt.Sprintf("SHOW CREATE TABLE %s", tbl.QuotedTableName))
			if err := targetRow.Scan(&targetTableName, &targetCreateStmt); err != nil {
				return fmt.Errorf("failed to get CREATE TABLE for target %d table %s: %w", targetIdx, tbl.TableName, err)
			}

			// Compare and get ALTER TABLE statement for missing indexes
			alterStmt, err := statement.GetMissingSecondaryIndexes(sourceCreateStmt, targetCreateStmt, tbl.TableName)
			if err != nil {
				return fmt.Errorf("failed to compare indexes for table %s (target %d): %w", tbl.TableName, targetIdx, err)
			}

			// If no missing indexes, skip this target
			// this is going to be typical for most cases.
			if alterStmt == "" {
				r.logger.Debug("no missing secondary indexes",
					"table", tbl.TableName,
					"target", targetIdx,
					"database", target.Config.DBName,
					"host", host)
				continue
			}

			r.logger.Info("restoring secondary indexes",
				"table", tbl.TableName,
				"target", targetIdx,
				"database", target.Config.DBName,
				"host", host,
				"stmt", alterStmt)

			// Execute the ALTER TABLE statement to add all missing indexes at once
			if _, err := target.DB.ExecContext(ctx, alterStmt); err != nil {
				return fmt.Errorf("failed to restore indexes on target %d (host %s): %w", targetIdx, host, err)
			}
		}
	}
	r.logger.Debug("Completed index restoration for host",
		"host", host,
		"targetCount", len(targetIndices))
	return nil
}

// postCopyPhase runs the work that happens between copy-rows and the
// sentinel wait: drain the binlog backlog, restore secondary indexes
// (if deferred), run ANALYZE TABLE, and perform the initial checksum.
// When defer-cutover is not in use this is also the last phase
// before cutover.
func (r *Runner) postCopyPhase(ctx context.Context) error {
	// Flush all pending events, but leave the periodic flush running until
	// just before the checksum. On new hosts,
	// restoreSecondaryIndexes issues one giant ALTER per table that can run
	// for hours, and both it and ANALYZE TABLE permit concurrent DML on the
	// target: adding a regular secondary index is online (INPLACE) DDL in
	// InnoDB, so the applier can keep draining deltas while they run
	// (mirroring pkg/datasync's restoreSecondaryIndexes). If flushing
	// stopped here instead, deltas would accumulate until the buffered
	// subscription parks the binlog reader on its soft memory limit (see
	// pkg/change/subscription_buffered.go), unread binlog would pile up
	// server-side, and a source purging binlogs past the reader's position
	// during an hours-long index build would fail the move fatally.
	if err := r.status.DoContext(ctx, status.ApplyChangeset, func() error {
		return r.flushAllReplClients(ctx)
	}); err != nil {
		return err
	}

	// Restore secondary indexes if they were deferred during table creation.
	// This is always called (not only on new hosts) to handle
	// checkpoint resume scenarios where indexes may have been deferred in a previous run.
	if err := r.status.DoContext(ctx, status.RestoreSecondaryIndexes, func() error {
		return r.restoreSecondaryIndexes(ctx)
	}); err != nil {
		return err
	}

	// Run ANALYZE TABLE to update the statistics on the new table.
	// This is required so on cutover plans don't go sideways, which
	// is at elevated risk because the batch loading can cause statistics
	// to be out of date.
	if err := r.status.DoContext(ctx, status.AnalyzeTable, func() error {
		return r.analyzeTargetTables(ctx)
	}); err != nil {
		return err
	}

	// Now stop the periodic flush: the checker owns each feed's periodic
	// flush for the duration of a run (it starts one per feed and stops it
	// when it finishes), so ours must not be running alongside it.
	r.stopPeriodicFlushAll()

	// On resume from checkpoint, the checksum watermark carries verification
	// evidence from a previous run, and the factory opens the chunker there.
	// The chunker is not closed here: the sentinel wait reuses r.checker (and
	// so this chunker) for continuous verification. Close owns it.
	checksumWatermark := r.checksumResumeWatermark()
	if checksumWatermark == "" {
		if err := r.checksumChunker.Open(); err != nil {
			return err
		}
	}

	// Perform a checksum operation
	// Collect all source DBs and repl clients for the checksum.
	sourceDBs := make([]*sql.DB, len(r.sources))
	feeds := make([]change.Source, len(r.sources))
	for i := range r.sources {
		sourceDBs[i] = r.sources[i].db
		feeds[i] = r.sources[i].replClient
	}
	var err error
	// Repair policy is not configured: the checker repairs in Run (the
	// initial checksum) and reports in RunContinuous (the sentinel wait).
	r.checker, err = checksum.NewChecker(sourceDBs, r.checksumChunker, feeds, &checksum.CheckerConfig{
		Watermark:   checksumWatermark,
		Concurrency: r.move.Threads,
		DBConfig:    r.dbConfig,
		Logger:      r.logger,
		Applier:     r.applier,
		Throttler:   r.throttler.Get(),
		Autoscale:   r.checksumAutoscale(),
		MetricsSink: r.metricsSink,
	})
	if err != nil {
		return err
	}
	// On a checker error we just propagate. The DumpCheckpoint invariant
	// guarantees that any persisted checksum_watermark describes only
	// verified-clean chunks, so a resumed run either replays the checksum
	// from scratch (empty watermark, set whenever the failing pass had any
	// repair) or resumes safely from a watermark that came from a clean
	// pass. See pkg/migration/runner.go DumpCheckpoint for the full
	// rationale.
	return r.status.DoContext(ctx, status.Checksum, func() error {
		return r.checker.Run(ctx)
	})
}

// runForwardCutoverCallback invokes whichever mutually exclusive callback was
// configured and converts the legacy form into the result-bearing contract.
func (r *Runner) runForwardCutoverCallback(ctx context.Context) (CutoverResult, error) {
	var result CutoverResult
	var err error
	switch {
	case r.cutoverResultFunc != nil:
		result, err = r.cutoverResultFunc(ctx)
	case r.cutoverFunc != nil:
		err = r.cutoverFunc(ctx)
		if err != nil {
			// The legacy callback cannot report whether it mutated before
			// failing. Treat its ownership outcome as unknown and never retry.
			result.OwnershipAmbiguous = true
		}
	}
	if result.DurableMutation {
		r.lifecycle.MarkDurableMutation()
	}
	if result.OwnershipAmbiguous {
		r.lifecycle.SetTerminalOwnership(status.WorkflowTerminalOwnershipAmbiguous)
	}
	return result, err
}

// Result returns correctness evidence retained from the most recent Run
// invocation. It is intentionally separate from phase metrics.
func (r *Runner) Result() status.WorkflowResult {
	return r.lifecycle.Result()
}

// SetCutover installs the caller-owned forward traffic switch. It runs under
// the source table locks and, together with the final flush, must complete
// within 10 minutes (see CutoverResultCallback).
func (r *Runner) SetCutover(cutover func(ctx context.Context) error) {
	r.cutoverResultFunc = nil
	r.cutoverFunc = cutover
}

// SetCutoverWithResult installs a result-bearing forward cutover callback.
// It is mutually exclusive with SetCutover; the most recent setter wins.
func (r *Runner) SetCutoverWithResult(cutover CutoverResultCallback) {
	r.cutoverFunc = nil
	r.cutoverResultFunc = cutover
}

// SetReverseCutover registers the legacy rollback traffic switch used if a
// revert is requested during the reverse window. It runs under the target
// table locks and, together with the reverse feed's final flush and the
// source renames, must complete within 10 minutes (see CutoverResultCallback).
func (r *Runner) SetReverseCutover(fn func(ctx context.Context) error) {
	r.reverseCutoverResultFunc = nil
	r.reverseCutoverFunc = fn
}

// SetReverseCutoverWithResult installs the result-bearing reverse cutover
// callback. It is mutually exclusive with SetReverseCutover.
func (r *Runner) SetReverseCutoverWithResult(fn CutoverResultCallback) {
	r.reverseCutoverFunc = nil
	r.reverseCutoverResultFunc = fn
}

// copyTables snapshots the published copy chunker and returns the per-table
// progress. Progress and Status both derive their copy figures from it, so
// the API and the log block report one measure: settled rows against the
// tables' cardinality estimates, kept past the end of the copy. The copier's
// own progress is not used for either, because on a dense auto_increment key it
// measures keyspace distance, not rows. The chunker is read under chunkerMu
// because setup and checkpoint resume may publish it while a caller polls.
func (r *Runner) copyTables() []status.TableProgress {
	r.chunkerMu.RLock()
	copyChunker := r.copyChunker
	r.chunkerMu.RUnlock()
	return status.TablesFromChunker(copyChunker)
}

// checksumResumeWatermark is the checksum watermark the initial checksum
// opens at: the checkpoint's, or "" for a full pass.
//
// With several sources it is always "". Their feeds resume from positions
// checkpointed independently, so replaying one source's changes can remove a
// row another source already finished writing: a REPLACE that claims a
// secondary UNIQUE value the other source's row holds on the target deletes
// that row, and the other feed has no later event that restores it. The row
// may sit below the checksum watermark, where only a full pass finds and
// repairs it. With one source every such conflict is resolved by a later
// event of the same feed, which the replay also applies.
//
// r.checksumWatermark itself is kept: it is what proves the copy finished,
// and DumpCheckpoint writes it back until the checksum phase starts.
func (r *Runner) checksumResumeWatermark() string {
	if len(r.sources) > 1 && r.checksumWatermark != "" {
		r.logger.Info("multi-source resume: running a full checksum pass instead of resuming at the checksum watermark",
			"reason", "replaying independently checkpointed feeds can remove a row of another source below the watermark",
			"sources", len(r.sources))
		return ""
	}
	return r.checksumWatermark
}

// snapshot captures what Status and Progress report on, for the given state.
func (r *Runner) snapshot(state status.State) *runtime.Snapshot {
	return &runtime.Snapshot{
		Noun:       "move",
		State:      state,
		Tracker:    &r.status,
		Tables:     r.copyTables(),
		Checkpoint: &r.lastCheckpoint,
		Resumed:    r.usedResumeFromCheckpoint.Load(),
		Source: runtime.Source{
			Copier:    func() copier.Copier { return r.copier },
			Applier:   func() applier.Applier { return r.applier },
			Checker:   func() checksum.Checker { return r.checker },
			Feeds:     r.feeds,
			Throttler: r.throttler.Get,
		},
	}
}

func (r *Runner) Progress() status.Progress {
	return r.snapshot(r.status.Get()).Progress()
}

// targetHosts is the common host view for monitoring and DDL scheduling.
func (r *Runner) targetHosts() []host.Group {
	configs := make([]*mysql.Config, len(r.targets))
	for i, target := range r.targets {
		configs[i] = target.Config
	}
	return host.GroupConfigs(configs)
}

// invalidateChecksumWatermark blanks the checksum_watermark on the persisted
// checkpoint rows, so a resumed run re-verifies from the start of the checksum
// phase. It runs before continuous verification starts (so a hard crash during
// the sentinel wait cannot resume on stale evidence) and again after it stops.
// Serialized against the dumper via checkpointMu, so an in-flight dump cannot
// write an older watermark back after it. Unlike pkg/migration there is no
// statement scoping: a move owns its target's checkpoint table outright
// (resume reads the latest row unfiltered). Mirrors pkg/migration/runner.go.
func (r *Runner) invalidateChecksumWatermark(ctx context.Context) error {
	r.checkpointMu.Lock()
	defer r.checkpointMu.Unlock()
	return dbconn.Exec(ctx, r.targets[0].DB, "UPDATE %n SET checksum_watermark = %?",
		r.checkpointTable.TableName,
		"",
	)
}

// runContinuousChecksum re-verifies the tables in the background for as long
// as ctx is alive. It is the "continuous" half of the two-checksum model (see
// docs/move.md) and is only called while the move is blocked in
// WaitingOnSentinelTable. It reuses r.checker, as pkg/migration does: pacing
// between passes (including the wait before the first one), feed flushing and
// safe cancellation are the checker's, and RunContinuous never repairs — a
// confirmed divergence returns checksum.ErrPermanentDivergence and aborts the
// move, and the resumed move's initial checksum repairs it.
func (r *Runner) runContinuousChecksum(ctx context.Context) error {
	// Clear evidence before background work, including on a hard crash.
	if err := r.invalidateChecksumWatermark(context.WithoutCancel(ctx)); err != nil {
		return err
	}
	return r.checker.RunContinuous(ctx)
}

// DumpCheckpoint is called approximately every minute.
// It writes the current state of the migration to the checkpoint table,
// which can be used in recovery. Previously resuming from checkpoint
// would always restart at the copier, but it can now also resume at
// the checksum phase.
func (r *Runner) DumpCheckpoint(ctx context.Context) error {
	// Serialize the whole dump (condition evaluation + INSERT) against
	// invalidateChecksumWatermark, so an in-flight dump cannot overwrite the
	// cleared watermark with one it read before. See checkpointMu.
	r.checkpointMu.Lock()
	defer r.checkpointMu.Unlock()
	if r.checkpointOwnedByReverseWindow {
		// Should never happen: the dumper is joined before cutover, and a
		// resumed post-cutover run starts none. Log it so a dumper running
		// after cutover shows up instead of being absorbed silently.
		r.logger.Warn("checkpoint dump skipped: the reverse window owns the checkpoint row")
		return nil
	}
	// Collect per-source positions (opaque strings owned by the source
	// implementation), keyed by sourceKey (addr/dbname).
	positions := make(map[string]string)
	for i := range r.sources {
		positions[r.sources[i].sourceKey()] = r.sources[i].replClient.Position()
	}
	positionsJSON, err := json.Marshal(positions)
	if err != nil {
		return fmt.Errorf("failed to marshal binlog positions: %w", err)
	}

	copierWatermark, err := r.copyChunker.GetLowWatermark()
	if err != nil {
		return status.ErrWatermarkNotReady // it might not be ready, we can try again.
	}
	// The checker excludes repaired or otherwise unverified ranges from its
	// resume evidence. Sentinel waiting discards checksum evidence before the
	// background checker starts, including the gap between invalidating the
	// watermark and RunContinuous marking the checker continuous, so a restart
	// during the sentinel wait rechecks the whole range.
	//
	// A resume that skipped the copy writes back the checksum watermark it
	// resumed from until its checksum phase starts. That watermark is still
	// evidence: the chunks below it were verified, the optimization stays off,
	// and the position written with it is the feeds' current one, so every
	// change since is replayed. Without it, stopping again during the index
	// restore or ANALYZE TABLE would fall back to the delete and recopy.
	var checksumWatermark string
	switch state := r.status.Get(); {
	case state >= status.Checksum && state < status.WaitingOnSentinelTable && r.checker != nil:
		wm, wmErr := r.checker.ResumeWatermark()
		if wmErr != nil {
			return status.ErrWatermarkNotReady
		}
		checksumWatermark = wm
	case state < status.Checksum && r.copyComplete.Load():
		checksumWatermark = r.checksumWatermark
	}
	// Debug, not Info: the status block's ckpt row reports it instead —
	// see pkg/migration's DumpCheckpoint (#329).
	//
	// Note: when we dump the lowWatermark to the log, we are exposing the PK values,
	// when using the composite chunker are based on actual user-data.
	// We believe this is OK but may change it in the future. Please do not
	// add any other fields to this log line.
	r.logger.Debug("checkpoint",
		"low-watermark", copierWatermark,
		"binlog-positions", string(positionsJSON))
	// Statement and OriginalTableName are unused by move; Position carries the
	// JSON map of per-source change-feed positions.
	if err := r.checkpointTbl().Write(ctx, checkpoint.Record{
		CopierWatermark:   copierWatermark,
		ChecksumWatermark: checksumWatermark,
		Position:          string(positionsJSON),
	}); err != nil {
		// Keep the cause: the WatchTask dumper distinguishes a benign
		// canceled-mid-write (it is being stopped) from a genuinely broken
		// checkpoint table, which is fatal.
		return fmt.Errorf("%w: %w", status.ErrCouldNotWriteCheckpoint, err)
	}
	r.lastCheckpoint.Record(renderCheckpointPosition(positions))
	return nil
}

// renderCheckpointPosition turns the per-source position map that gets
// persisted as JSON into something readable on a single status row. A
// single-source move (the common case) renders the bare position, so it reads
// exactly like pkg/migration's; a multi-source move renders key=position for
// every source, sorted, because the sources advance independently and the
// question the field answers — is any of these too far behind to still be
// resumable? — has to be asked of each one.
func renderCheckpointPosition(positions map[string]string) string {
	if len(positions) == 1 {
		for _, pos := range positions {
			return pos
		}
	}
	parts := make([]string, 0, len(positions))
	for _, key := range slices.Sorted(maps.Keys(positions)) {
		parts = append(parts, key+"="+positions[key])
	}
	return strings.Join(parts, ",")
}

// Cancel stops a running move. It is an operator cancellation: Run returns
// context.Canceled.
func (r *Runner) Cancel() {
	r.lifecycle.Cancel(nil)
}

// Abort stops a running move with cause (see status.Aborter). The checkpoint
// dumper calls it when it cannot write a checkpoint, so Run returns the write
// error instead of context.Canceled.
func (r *Runner) Abort(cause error) {
	r.lifecycle.Cancel(cause)
}

// createApplier creates the applier that writes to the targets. With several
// targets it routes each row to the target whose key range contains its hash.
// Note: The applier is NOT started here. The copier will start it when it begins copying.
func (r *Runner) createApplier() (applier.Applier, error) {
	appl, err := applier.New(r.targets, &applier.ApplierConfig{
		DBConfig:    r.dbConfig,
		Logger:      r.logger,
		Threads:     r.move.WriteThreads,
		MetricsSink: r.metricsSink,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create applier: %w", err)
	}
	r.logger.Debug("created applier", "targetCount", len(r.targets))
	return appl, nil
}

// flushAllReplClients flushes all replication clients.
func (r *Runner) flushAllReplClients(ctx context.Context) error {
	for i := range r.sources {
		if err := r.sources[i].replClient.Flush(ctx); err != nil {
			return fmt.Errorf("failed to flush repl client for source %d: %w", i, err)
		}
	}
	return nil
}

// deleteRecopyRange deletes rows at or above the copier's resume position
// — the watermark chunk's LOWER bound — from all target tables. The deleted
// range deliberately coincides with the range the resumed copier re-copies
// (the chunkers restart from the watermark chunk's lower bound, inclusive),
// which closes two races with the keyAboveWatermark optimization:
//
// During normal copying, the keyAboveWatermark optimization discards binlog
// events for keys the copier "hasn't reached yet" — these rows don't exist
// in the target, so deletes/updates for them can be safely ignored. But after
// a crash, rows at or above the resume position may have already been copied
// to the target:
//
//   - a row above the watermark chunk's upper bound was copied before the
//     crash; a DELETE for it arrives after resume and is discarded, leaving a
//     phantom row on the target (the classic race).
//   - subtler: a row INSIDE the watermark chunk was copied, and its source
//     DELETE committed in the unflushed window just before the crash. After
//     resume the row no longer exists on the source, so the recopy (which
//     reads the current source snapshot) never touches it, and its replayed
//     DELETE can be discarded — the key sits above the post-crash source max
//     that seeds checkpointHighPtr (see OpenAtWatermark). Deleting only rows
//     above the chunk's upper bound resurrects such rows at cutover.
//
// In the migration path, this is solved by reading the target table's max
// value and temporarily disabling the optimization up to that point. In the
// move path, the target is on a different server, so we can't cheaply read
// its max value. Instead, we delete exactly what the resumed copy is about to
// re-copy: afterwards a target row exists iff it is below the resume position,
// and every deleted row is re-created iff it still exists on the source.
// Deleting already-copied rows inside the watermark chunk is safe — the
// copier re-copies that range from the current source snapshot before the
// checksum and cutover, and binlog replay converges concurrent changes.
//
// For a table with a watermark, the range is usually about as many rows as
// the copy wrote since the last checkpoint. A table that was not ready when
// the checkpoint was written is emptied on every target, and with several
// sources a DELETE can also remove other sources' rows (see below). The
// resume waits for all of it with no status reports and no change feed
// running. Like restoreSecondaryIndexes, the
// target servers are deleted from at the same time, and the targets that
// share a server one after another.
func (r *Runner) deleteRecopyRange(ctx context.Context, copierWatermark string) error {
	// The checkpoint watermark format depends on how many chunkers the copy
	// chunker wraps: a single (source, table) pair stores that chunker's own
	// watermark (raw chunk JSON for auto-inc PKs, or the composite chunker's
	// envelope), while multiple pairs store a JSON map keyed by
	// table.QualifiedName(). WatermarkPerTable normalizes every format into
	// a per-table map of raw chunk JSON.
	allTables := make([]*table.TableInfo, 0, len(r.sources)*len(r.sourceTables))
	for i := range r.sources {
		allTables = append(allTables, r.sources[i].tables...)
	}
	watermarks, err := table.WatermarkPerTable(copierWatermark, allTables...)
	if err != nil {
		return fmt.Errorf("failed to parse copier watermark: %w", err)
	}
	type recopyDelete struct {
		table     *table.TableInfo
		watermark string
		stmt      string
	}
	deletes := make([]recopyDelete, 0, len(allTables))
	for _, src := range allTables {
		// A table without a watermark entry was not ready when the
		// checkpoint was written. On resume the chunker restarts it from
		// scratch (multiChunker.OpenAtWatermark falls back to Open()), so
		// the recopy range is the whole table and every row already copied
		// to the target must be deleted before the recopy.
		recopyClause := "1=1"
		watermark, hasWatermark := watermarks[src.QualifiedName()]
		if hasWatermark {
			recopyClause, err = table.WatermarkRecopyClause(src, watermark)
			if err != nil {
				return fmt.Errorf("failed to parse watermark for table %s: %w", src.TableName, err)
			}
		}
		// With multiple sources, tables with the same name from different
		// sources interleave in the same target table, so each source's
		// DELETE may also remove another source's rows below that source's
		// own watermark. Those rows are NOT recopied (each source's chunker
		// resumes from its own watermark), so this is only safe because the
		// initial checksum (which repairs) then runs a FULL pass that
		// detects and repairs the missing rows before cutover. That pass is
		// full because this function runs only when the checkpoint has no
		// checksum watermark: one with a checksum watermark sets
		// copyComplete, and resumeFromCheckpoint skips this delete. Deleting
		// too little would leave phantom rows, which is the race this
		// function exists to prevent.
		deletes = append(deletes, recopyDelete{
			table:     src,
			watermark: watermark,
			stmt:      fmt.Sprintf("DELETE FROM %s WHERE %s", src.QuotedTableName, recopyClause),
		})
	}

	hosts := r.targetHosts()
	r.logger.Info("deleting rows at/above the copier resume position from every target",
		"tables", len(deletes),
		"targets", len(r.targets),
		"hosts", len(hosts),
	)
	started := time.Now()
	if err := host.Each(ctx, hosts, func(ctx context.Context, group host.Group) error {
		for _, i := range group.Indices {
			for _, d := range deletes {
				result, err := r.targets[i].DB.ExecContext(ctx, d.stmt)
				if err != nil {
					return fmt.Errorf("failed to delete the recopy range on target %d table %s: %w", i, d.table.TableName, err)
				}
				rowsDeleted, _ := result.RowsAffected()
				if rowsDeleted > 0 {
					r.logger.Info("deleted rows at/above the copier resume position from target",
						"target", i,
						"table", d.table.TableName,
						"rowsDeleted", rowsDeleted,
						"watermark", d.watermark,
					)
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	r.logger.Info("deleted rows at/above the copier resume position from every target",
		"duration", time.Since(started))
	return nil
}

// setWatermarkOptimizationAll sets watermark optimization on all replication
// clients. Each subscription may drain its outgoing store on the toggle (see
// pkg/change/subscription_buffered.go), so this can return the drain error.
func (r *Runner) setWatermarkOptimizationAll(ctx context.Context, enabled bool) error {
	for i := range r.sources {
		if err := r.sources[i].replClient.SetWatermarkOptimization(ctx, enabled); err != nil {
			return err
		}
	}
	return nil
}

// feeds returns every source's change feed.
func (r *Runner) feeds() []change.Source {
	srcs := make([]change.Source, 0, len(r.sources))
	for i := range r.sources {
		srcs = append(srcs, r.sources[i].replClient)
	}
	return srcs
}

// stopPeriodicFlushAll stops periodic flushing on all replication clients.
func (r *Runner) stopPeriodicFlushAll() {
	for i := range r.sources {
		r.sources[i].replClient.StopPeriodicFlush()
	}
}
