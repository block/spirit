package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/check"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"github.com/block/spirit/pkg/utils"
)

// maxTableNameLength is MySQL's limit on the length of a table name.
const maxTableNameLength = 64

// DBConnFunc opens the connection pool for dsn. Set it to wrap the pool, for
// example with tracing. The default is dbconn.New.
type DBConnFunc func(dsn string, cfg *dbconn.DBConfig) (*sql.DB, error)

// Config is an archive of the rows Query matches.
type Config struct {
	Host     string
	Username string
	Password string
	// Database is the schema of the source, staging and destination tables.
	Database string
	// Query is a SELECT from the source table. The rows its WHERE clause
	// matches are archived. Calls such as NOW() are evaluated when the run
	// starts.
	Query string
	// DestTable receives the archived rows. It must not exist: the archive
	// creates it when it finishes, by renaming the staging table.
	DestTable       string
	Threads         int
	TargetChunkTime time.Duration
	LockWaitTimeout time.Duration
	// ReplicaDSN, when set, throttles the archive while the replica lags more
	// than ReplicaMaxLag.
	ReplicaDSN    string
	ReplicaMaxLag time.Duration
	DBConnFunc    DBConnFunc
	Logger        *slog.Logger
}

// Runner moves the rows the query matches into the staging table
// _<dest>_stage, chunk by chunk, then renames it to the destination. It
// checkpoints how far it got in _<table>_archive_chkpnt, so that a run of the
// same query after a failure skips the ranges already moved. The checkpoint
// only saves time: without it, a run walks those ranges again and finds them
// empty.
type Runner struct {
	cfg        Config
	srcTable   string
	chkpntName string
	stage      *stageTable
	dsn        string
	db         *sql.DB
	replica    *sql.DB
	chkpnt     *checkpoint.Table
	logger     *slog.Logger
	cancel     context.CancelCauseFunc
	state      atomic.Int32 // a status.State
	mover      atomic.Pointer[mover]
}

var (
	_ status.Task    = (*Runner)(nil)
	_ status.Aborter = (*Runner)(nil)
)

// NewRunner validates cfg and returns a Runner for it.
func NewRunner(cfg Config) (*Runner, error) {
	srcTable, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.DBConnFunc == nil {
		cfg.DBConnFunc = dbconn.New
	}
	return &Runner{
		cfg:        cfg,
		srcTable:   srcTable,
		chkpntName: checkpointName(srcTable),
		stage:      &stageTable{database: cfg.Database, name: stageName(cfg.DestTable), dest: cfg.DestTable},
		dsn:        (&mysql.Config{User: cfg.Username, Passwd: cfg.Password, Net: "tcp", Addr: cfg.Host, DBName: cfg.Database}).FormatDSN(),
		logger:     cfg.Logger.With("table", srcTable, "dest_table", cfg.DestTable),
	}, nil
}

func checkpointName(srcTable string) string { return "_" + srcTable + "_archive_chkpnt" }
func stageName(destTable string) string     { return "_" + destTable + "_stage" }

// validate checks cfg, and returns the source table its query reads.
func (cfg Config) validate() (string, error) {
	if cfg.Threads < 1 {
		return "", errors.New("threads must be at least 1")
	}
	stmt, err := ParseQuery(cfg.Query)
	if err != nil {
		return "", err
	}
	srcTable, _ := queryTable(stmt) // ParseQuery checked it
	if cfg.DestTable == "" {
		return "", errors.New("a destination table is required")
	}
	if strings.EqualFold(cfg.DestTable, srcTable) {
		return "", errors.New("the destination table must not be the source table")
	}
	for _, name := range []string{checkpointName(srcTable), stageName(cfg.DestTable)} {
		if len(name) > maxTableNameLength {
			return "", fmt.Errorf("table name %s is longer than %d characters", name, maxTableNameLength)
		}
	}
	return srcTable, nil
}

// Run archives the rows. It blocks until every matching row is moved, or the
// run fails or is canceled.
func (r *Runner) Run(ctx context.Context) error {
	ctx, r.cancel = context.WithCancelCause(ctx)
	defer r.cancel(nil)
	return status.AbortCause(ctx, r.run(ctx))
}

func (r *Runner) run(ctx context.Context) error {
	if err := r.connect(); err != nil {
		return err
	}
	src, err := r.sourceTable(ctx)
	if err != nil {
		return err
	}
	// Spirit takes the same lock to alter a table, so an archive and a schema
	// change never run on one table at once, and neither do two archives.
	lock, err := dbconn.NewAdvisoryLock(ctx, r.dsn, []*table.TableInfo{src}, dbconn.NewDBConfig(), r.logger)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(lock)
	m, err := r.newMover(ctx, src)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(m.throttler)
	r.mover.Store(m)
	r.state.Store(int32(status.CopyRows))
	r.logger.Info("starting archive", "threads", r.cfg.Threads)
	watchCtx, stopWatch := context.WithCancel(ctx)
	waitWatch := status.WatchTask(watchCtx, r, r.logger)
	moveErr := m.run(ctx)
	stopWatch()
	waitWatch()
	r.state.Store(int32(status.Close))
	if moveErr != nil {
		r.saveCheckpoint(ctx)
		return moveErr
	}
	// Drop the checkpoint first: a run that stops before the rename then
	// walks the source again, finds nothing left to move, and renames.
	if err := r.chkpnt.Drop(ctx); err != nil {
		return err
	}
	if err := r.stage.publish(ctx); err != nil {
		return err
	}
	r.logger.Info("archive succeeded", "progress", m.progress())
	return nil
}

func (r *Runner) sourceTable(ctx context.Context) (*table.TableInfo, error) {
	src := table.NewTableInfo(r.db, r.cfg.Database, r.srcTable)
	return src, src.SetInfo(ctx)
}

// connect opens the connection pools, and binds the checkpoint and staging
// tables to the main one.
func (r *Runner) connect() error {
	cfg := dbconn.NewDBConfig()
	cfg.MaxOpenConnections = r.cfg.Threads + 1 // +1 for the checkpoint writes
	cfg.LockWaitTimeout = int(r.cfg.LockWaitTimeout.Seconds())
	var err error
	if r.db, err = r.cfg.DBConnFunc(r.dsn, cfg); err != nil {
		return fmt.Errorf("could not connect to %s: %w", r.cfg.Host, err)
	}
	r.chkpnt = checkpoint.NewTable(r.db, r.chkpntName, checkpoint.Persistent)
	r.stage.db = r.db
	if r.cfg.ReplicaDSN == "" {
		return nil
	}
	if r.replica, err = r.cfg.DBConnFunc(r.cfg.ReplicaDSN, cfg); err != nil {
		return fmt.Errorf("could not connect to replica: %w", err)
	}
	return nil
}

// newMover runs the checks, prepares the staging table and the checkpoint
// table, and returns a mover positioned at the checkpoint of an earlier run of
// the same query.
func (r *Runner) newMover(ctx context.Context, src *table.TableInfo) (*mover, error) {
	if err := check.RunChecks(ctx, r.checkResources(src), r.logger, check.PhasePreflight); err != nil {
		return nil, err
	}
	where, key, err := r.planQuery(ctx)
	if err != nil {
		return nil, err
	}
	stage, tryNum, err := r.stage.prepare(ctx, src)
	if err != nil {
		return nil, err
	}
	if err := check.RunChecks(ctx, r.checkResources(src), r.logger, check.PhasePostSetup); err != nil {
		return nil, err
	}
	watermark, err := r.resumeWatermark(ctx)
	if err != nil {
		return nil, err
	}
	thr, err := r.newThrottler(ctx)
	if err != nil {
		return nil, err
	}
	m, err := newMover(ctx, moverConfig{
		db: r.db, src: src, stage: stage, tryNum: tryNum, key: key, where: where, watermark: watermark,
		threads: r.cfg.Threads, targetChunkTime: r.cfg.TargetChunkTime, throttler: thr, logger: r.logger,
	})
	if err != nil {
		utils.CloseAndLog(thr)
		return nil, err
	}
	return m, nil
}

// planQuery folds the query's time functions, and returns its WHERE clause
// and the index the archive walks.
func (r *Runner) planQuery(ctx context.Context) (where, key string, err error) {
	folded, err := foldQuery(ctx, r.db, r.cfg.Query)
	if err != nil {
		return "", "", err
	}
	if where, err = whereClause(ctx, r.db, folded); err != nil {
		return "", "", err
	}
	key, _, err = QueryIndex(ctx, r.db, folded)
	return where, key, err
}

func (r *Runner) checkResources(src *table.TableInfo) check.Resources {
	res := check.Resources{
		Runtime:      check.Archive,
		Sources:      []check.Endpoint{{DB: r.db, Tables: []*table.TableInfo{src}}},
		SourceTables: []*table.TableInfo{src},
		Options:      check.Options{Threads: r.cfg.Threads, ReplicaMaxLag: r.cfg.ReplicaMaxLag},
	}
	if r.replica != nil {
		res.Replicas = []*sql.DB{r.replica}
	}
	return res
}

// resumeWatermark returns the watermark of an earlier run of the same query,
// or "" to start from the beginning.
func (r *Runner) resumeWatermark(ctx context.Context) (string, error) {
	rec, err := r.chkpnt.ReadLatest(ctx)
	switch {
	case errors.Is(err, checkpoint.ErrNotFound):
		return "", r.chkpnt.Create(ctx)
	case checkpoint.IsIncompatible(err):
		// Missing, or written by another version: start over in a new table.
		if err := r.chkpnt.Drop(ctx); err != nil {
			return "", err
		}
		return "", r.chkpnt.Create(ctx)
	case err != nil:
		return "", fmt.Errorf("could not read checkpoint: %w", err)
	case rec.Statement != r.cfg.Query:
		r.logger.Warn("ignoring the checkpoint of an archive with another query", "checkpoint_query", rec.Statement)
		return "", nil
	}
	r.logger.Info("resuming from checkpoint", "checkpoint_age", rec.Age().Round(time.Second))
	return rec.CopierWatermark, nil
}

// newThrottler returns a replication throttler when a replica is configured.
func (r *Runner) newThrottler(ctx context.Context) (throttler.Throttler, error) {
	var thr throttler.Throttler = &throttler.Noop{}
	if r.replica != nil {
		var err error
		if thr, err = throttler.NewReplicationThrottler(r.replica, r.cfg.ReplicaMaxLag, r.logger); err != nil {
			return nil, err
		}
	}
	return thr, thr.Open(ctx)
}

// saveCheckpoint records how far a failed run got, so the next run of the
// query does not walk those ranges again.
func (r *Runner) saveCheckpoint(ctx context.Context) {
	err := r.DumpCheckpoint(context.WithoutCancel(ctx))
	if err != nil && !errors.Is(err, status.ErrWatermarkNotReady) {
		r.logger.Error("could not write checkpoint", "error", err)
	}
}

// Progress reports the run's state, and how many rows it has moved.
func (r *Runner) Progress() status.Progress {
	p := status.Progress{CurrentState: status.State(r.state.Load())}
	if m := r.mover.Load(); m != nil {
		p.Summary = m.progress()
	}
	return p
}

// Status describes the run's progress, for the periodic status log.
func (r *Runner) Status() string {
	m := r.mover.Load()
	if m == nil || status.State(r.state.Load()) != status.CopyRows {
		return ""
	}
	return "archive status: " + m.progress()
}

// DumpCheckpoint records how far the run has got.
func (r *Runner) DumpCheckpoint(ctx context.Context) error {
	m := r.mover.Load()
	if m == nil {
		return status.ErrWatermarkNotReady
	}
	watermark, err := m.lowWatermark()
	if errors.Is(err, table.ErrWatermarkNotReady) {
		return status.ErrWatermarkNotReady
	}
	if err != nil {
		return err
	}
	return r.chkpnt.Write(ctx, checkpoint.Record{CopierWatermark: watermark, Statement: r.cfg.Query})
}

// Cancel stops the run.
func (r *Runner) Cancel() {
	r.Abort(nil)
}

// Abort stops the run, and makes Run return cause.
func (r *Runner) Abort(cause error) {
	if r.cancel != nil {
		r.cancel(cause)
	}
}

// Close closes the runner's connections.
func (r *Runner) Close() error {
	var errs []error
	for _, db := range []*sql.DB{r.db, r.replica} {
		if db != nil {
			errs = append(errs, db.Close())
		}
	}
	return errors.Join(errs...)
}
