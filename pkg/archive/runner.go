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
	chkpntDB   *sql.DB // in UTC, unlike db
	chkpnt     *checkpoint.Table
	walk       *walk // set before mover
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
	name, _ := queryTable(stmt) // ParseQuery checked it
	// The archive reads, stages and writes tables in cfg.Database only. The
	// schema is compared as written, as MySQL does when
	// lower_case_table_names is 0. With 1 or 2, MySQL would also accept
	// another case, but validate runs before the archive connects, so it
	// cannot read the setting: it refuses, which moves nothing.
	if name.Schema.O != "" && name.Schema.O != cfg.Database {
		return "", fmt.Errorf("query reads %s.%s, but the archive's database is %q: it can only archive a table in its own database, spelled as the database is spelled", name.Schema.O, name.Name.O, cfg.Database)
	}
	if cfg.DestTable == "" {
		return "", errors.New("a destination table is required")
	}
	return name.Name.O, checkTableNames(name.Name.O, cfg.DestTable)
}

// checkTableNames checks the names of the tables the archive of srcTable to
// destTable uses.
func checkTableNames(srcTable, destTable string) error {
	if strings.EqualFold(destTable, srcTable) {
		return errors.New("the destination table must not be the source table")
	}
	// The staging table is created, and the destination renamed to, while the
	// source and its checkpoint table exist.
	for _, name := range []string{destTable, stageName(destTable)} {
		if strings.EqualFold(name, srcTable) || strings.EqualFold(name, checkpointName(srcTable)) {
			return fmt.Errorf("destination table %s needs table %s, which is the source or its checkpoint table", destTable, name)
		}
	}
	for _, name := range []string{checkpointName(srcTable), stageName(destTable)} {
		if len(name) > maxTableNameLength {
			return fmt.Errorf("table name %s is longer than %d characters", name, maxTableNameLength)
		}
	}
	return nil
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
	// Spirit takes the same lock to alter a table, so an archive and a schema
	// change never run on one table at once. Locking the destination too keeps
	// two archives from sharing its staging table.
	src := table.NewTableInfo(r.db, r.cfg.Database, r.srcTable)
	dest := table.NewTableInfo(r.db, r.cfg.Database, r.cfg.DestTable)
	lock, err := dbconn.NewAdvisoryLock(ctx, r.dsn, []*table.TableInfo{src, dest}, dbconn.NewDBConfig(), r.logger)
	if err != nil {
		return err
	}
	defer utils.CloseAndLog(lock)
	// Read the columns under the lock: a schema change that finished before
	// it could otherwise add a column the copy and the checksum leave out.
	if err := src.SetInfo(ctx); err != nil {
		return err
	}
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

// connect opens the connection pools. The main pool keeps the server's time
// zone, so that NOW() and the literals in the query mean what they mean in a
// default session, for the folding and for every chunk statement alike. The
// checkpoint and the replica each get a pool of their own, in UTC as spirit
// expects.
func (r *Runner) connect() error {
	cfg := dbconn.NewDBConfig()
	cfg.LockWaitTimeout = int(r.cfg.LockWaitTimeout.Seconds())
	cfg.MaxOpenConnections = 2
	var err error
	if r.chkpntDB, err = r.cfg.DBConnFunc(r.dsn, cfg); err != nil {
		return fmt.Errorf("could not connect to %s: %w", r.cfg.Host, err)
	}
	r.chkpnt = checkpoint.NewTable(r.chkpntDB, r.chkpntName, checkpoint.Persistent)
	if r.cfg.ReplicaDSN != "" {
		if r.replica, err = r.cfg.DBConnFunc(r.cfg.ReplicaDSN, cfg); err != nil {
			return fmt.Errorf("could not connect to replica: %w", err)
		}
	}
	main := *cfg
	main.MaxOpenConnections = r.cfg.Threads + 1 // +1 for the setup and progress queries
	main.ServerTimeZone = true
	if r.db, err = r.cfg.DBConnFunc(r.dsn, &main); err != nil {
		return fmt.Errorf("could not connect to %s: %w", r.cfg.Host, err)
	}
	r.stage.db = r.db
	return nil
}

// newMover runs the checks, prepares the staging table and the checkpoint
// table, and returns a mover positioned at the checkpoint of an earlier run of
// the same query.
func (r *Runner) newMover(ctx context.Context, src *table.TableInfo) (*mover, error) {
	if err := check.RunChecks(ctx, r.checkResources(src), r.logger, check.PhasePreflight); err != nil {
		return nil, err
	}
	w, watermark, err := r.resumeWalk(ctx, src)
	if err != nil {
		return nil, err
	}
	if err := checkSource(ctx, r.db, src, w); err != nil {
		return nil, err
	}
	stage, tryNum, err := r.setUp(ctx, src)
	if err != nil {
		return nil, err
	}
	thr, err := r.newThrottler(ctx)
	if err != nil {
		return nil, err
	}
	m, err := newMover(ctx, moverConfig{
		db: r.db, src: src, stage: stage, tryNum: tryNum, key: w.Key, where: w.where, watermark: r.usableWatermark(watermark),
		threads: r.cfg.Threads, targetChunkTime: r.cfg.TargetChunkTime, throttler: thr, logger: r.logger,
	})
	if err != nil {
		utils.CloseAndLog(thr)
		return nil, err
	}
	r.walk = w
	return m, nil
}

// setUp prepares the staging table, runs the post-setup checks, and creates
// the checkpoint table. It returns the staging table and this run's try number.
func (r *Runner) setUp(ctx context.Context, src *table.TableInfo) (*table.TableInfo, int, error) {
	stage, tryNum, err := r.stage.prepare(ctx, src)
	if err != nil {
		return nil, 0, err
	}
	if err := check.RunChecks(ctx, r.checkResources(src), r.logger, check.PhasePostSetup); err != nil {
		return nil, 0, err
	}
	return stage, tryNum, r.chkpnt.Create(ctx)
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
	statement, err := r.walk.checkpointStatement()
	if err != nil {
		return err
	}
	return r.chkpnt.Write(ctx, checkpoint.Record{CopierWatermark: watermark, Statement: statement})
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

// Close closes the runner's connections, and reports a connection of theirs
// still checked out (see dbconn.ClosePool).
func (r *Runner) Close() error {
	var errs []error
	for _, pool := range []struct {
		db   *sql.DB
		name string
	}{{r.db, "source"}, {r.chkpntDB, "checkpoint"}, {r.replica, "replica"}} {
		if pool.db != nil {
			errs = append(errs, dbconn.ClosePool(pool.db, pool.name))
		}
	}
	return errors.Join(errs...)
}
