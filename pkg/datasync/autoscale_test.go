package datasync

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/autoscale"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/concurrency"
	"github.com/block/spirit/pkg/copier"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/throttler"
	"github.com/stretchr/testify/require"
)

func TestSyncAutoscaleDisabled(t *testing.T) {
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}})
	require.NoError(t, err)
	var logs bytes.Buffer
	r.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, r.setupThrottling(t.Context())) // No target config: nothing to probe.
	require.Contains(t, logs.String(), "level=INFO msg=\"sync Aurora throttling and autoscaling disabled: target connection config unavailable\"")
	require.False(t, r.TargetUnderLoad())
	require.False(t, r.autoscale.Enabled)
	require.Equal(t, 3, r.sync.Threads)
	require.Equal(t, 5, r.sync.WriteThreads)
}

func TestSyncAutoscaleNonAurora(t *testing.T) {
	tt := testutils.NewTestTable(t, "sync_autoscale_probe", "CREATE TABLE sync_autoscale_probe (id INT PRIMARY KEY)")
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}})
	require.NoError(t, err)
	r.target = applier.Target{DB: tt.DB, Config: cfg}
	require.NoError(t, r.setupThrottling(t.Context()))
	require.False(t, r.autoscale.Enabled)
	require.Nil(t, r.monitorDB)
	require.Equal(t, 3, r.sync.Threads)
	require.Equal(t, 5, r.sync.WriteThreads)
}

type syncTestLoad struct {
	throttler.Noop
	loaded bool
}

func (s *syncTestLoad) IsThrottled() bool { return s.loaded }
func (s *syncTestLoad) Utilization() float64 {
	if s.loaded {
		return 1.2
	}
	return 0.2
}

func TestSyncTargetLoadAndProgress(t *testing.T) {
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	callback := r.TargetUnderLoad // Can be captured before Run, by an injected feed.
	require.False(t, callback())
	r.loadSignal = &syncTestLoad{loaded: true}
	require.True(t, callback())
	for _, state := range []status.State{status.CopyRows, status.ApplyChangeset} {
		r.status.Set(state)
		require.True(t, r.Progress().Throttle.Throttled)
	}
	r.status.Set(status.RestoreSecondaryIndexes)
	require.False(t, r.Progress().Throttle.Throttled)
	// Binary throttlers must not prevent the change feed from catching up.
	r.loadSignal = &throttler.Mock{}
	require.False(t, callback())
}

func TestSyncAutoscaleUnsupportedApplier(t *testing.T) {
	r, err := NewRunner(&Sync{Common: flags.Common{}, Applier: &applier.MockApplier{}})
	require.NoError(t, err)
	require.NoError(t, r.setupThrottling(context.Background()))
	require.False(t, r.autoscale.Enabled)
}

type syncOwnedSignal struct {
	syncTestLoad
	openErr       error
	opens, closes int
}

func (s *syncOwnedSignal) Open(context.Context) error { s.opens++; return s.openErr }
func (s *syncOwnedSignal) Close() error               { s.closes++; return nil }

// The sync throttles on its target while the copy readers read the source,
// so the readers scale on the applier queue alone (IndependentReads) unless
// the source is on the target server or either endpoint is unknown.
func TestSyncCopyReadsIndependentOfTargetLoad(t *testing.T) {
	target := &mysql.Config{Net: "tcp", Addr: "target-host:3306", DBName: "target"}
	for _, tc := range []struct {
		name           string
		source, target *mysql.Config
		want           bool
	}{
		{"source on its own server", &mysql.Config{Net: "tcp", Addr: "source-host:3306", DBName: "source"}, target, true},
		{"source on the target server", &mysql.Config{Net: "tcp", Addr: "target-host:3306", DBName: "source"}, target, false},
		{"target endpoint unknown", &mysql.Config{Net: "tcp", Addr: "source-host:3306", DBName: "source"}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRunner(&Sync{})
			require.NoError(t, err)
			r.source.config = tc.source
			r.target.Config = tc.target
			r.auroraVCPUs = func(context.Context, *sql.DB) (int, error) { return 16, nil }
			// The source is not Aurora, so readers that read only it are
			// capped by --threads instead of growing to the target's bounds.
			r.sourceVCPUs = func(context.Context, *sql.DB) (int, error) { return 0, nil }
			require.NoError(t, r.setupAutoscaling(t.Context(), throttler.AuroraResult{Throttlers: []throttler.Throttler{&syncOwnedSignal{}}}))
			require.True(t, r.autoscale.Enabled)
			require.Equal(t, tc.want, r.autoscale.IndependentReads)
			targetStart, targetCeiling := autoscale.ReadBounds(16)
			wantStart, wantCeiling := targetStart, targetCeiling
			if tc.want {
				wantStart, wantCeiling = min(targetStart, flags.DefaultThreads), min(targetCeiling, flags.DefaultThreads)
			}
			require.Equal(t, wantStart, r.sync.Threads)
			require.Equal(t, wantCeiling, r.autoscale.MaxReadThreads)
		})
	}
}

// A sync from a separate Aurora source sizes its readers from the source when
// the source is the smaller server.
func TestSyncCopyReadsBoundedBySourceInstance(t *testing.T) {
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	r.source.config = &mysql.Config{Net: "tcp", Addr: "source-host:3306", DBName: "source"}
	r.target.Config = &mysql.Config{Net: "tcp", Addr: "target-host:3306", DBName: "target"}
	r.auroraVCPUs = func(context.Context, *sql.DB) (int, error) { return 64, nil }
	r.sourceVCPUs = func(context.Context, *sql.DB) (int, error) { return 8, nil }
	require.NoError(t, r.setupAutoscaling(t.Context(), throttler.AuroraResult{Throttlers: []throttler.Throttler{&syncOwnedSignal{}}}))
	start, ceiling := autoscale.ReadBounds(8)
	require.Equal(t, start, r.sync.Threads)
	require.Equal(t, ceiling, r.autoscale.MaxReadThreads)
	require.Equal(t, autoscale.WriteStart(64), r.sync.WriteThreads, "the write side is the target's")
}

func TestSyncAutoscaleMonitorOwnership(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}})
			require.NoError(t, err)
			r.auroraVCPUs = func(context.Context, *sql.DB) (int, error) { return 16, nil }
			monitor, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
			require.NoError(t, err)
			t.Cleanup(func() { _ = monitor.Close() })
			signal := &syncOwnedSignal{}
			if fail {
				signal.openErr = errors.New("monitor failed")
			}
			err = r.applyAuroraResult(t.Context(), throttler.AuroraResult{MonitorDB: monitor, Throttlers: []throttler.Throttler{signal}})
			require.Equal(t, 1, signal.opens)
			if fail {
				require.ErrorIs(t, err, signal.openErr)
				require.Nil(t, r.monitorDB)
				require.False(t, r.autoscale.Enabled)
				require.Equal(t, 3, r.sync.Threads)
				require.Equal(t, 5, r.sync.WriteThreads)
			} else {
				require.NoError(t, err)
				require.True(t, r.autoscale.Enabled)
				require.Equal(t, r.autoscale.StartThreads, r.sync.WriteThreads)
				require.LessOrEqual(t, r.sync.Threads, r.autoscale.MaxReadThreads)
				require.NoError(t, monitor.PingContext(t.Context()))
				require.NoError(t, r.Close())
			}
			require.Equal(t, 1, signal.closes)
			require.Error(t, monitor.PingContext(t.Context()))
		})
	}
}

func TestSyncAutoscaleInjectedApplierResume(t *testing.T) {
	sourceName, source := testutils.CreateUniqueTestDatabase(t)
	targetName, targetDB := testutils.CreateUniqueTestDatabase(t)
	_, err := source.ExecContext(t.Context(), "CREATE TABLE t (id INT PRIMARY KEY)")
	require.NoError(t, err)
	_, err = source.ExecContext(t.Context(), "INSERT INTO t VALUES (1),(2),(3)")
	require.NoError(t, err)
	targetConfig, err := mysql.ParseDSN(testutils.DSNForDatabase(targetName))
	require.NoError(t, err)
	target := applier.Target{DB: targetDB, Config: targetConfig}
	for attempt := range 2 {
		cfg := applier.NewApplierDefaultConfig()
		cfg.Threads = 16 // GAP's injected pool starts at an unrelated fixed count.
		a, err := applier.New([]applier.Target{target}, cfg)
		require.NoError(t, err)
		r, err := NewRunner(&Sync{SourceDSN: testutils.DSNForDatabase(sourceName), TargetDSN: targetConfig.FormatDSN(), Target: &target, Applier: a, FlushInterval: 10 * time.Millisecond})
		require.NoError(t, err)
		// Real MySQL supplies all data paths; a stable load signal stands in for
		// Aurora monitoring so this test runs in the standard MySQL CI matrix.
		signal := &syncOwnedSignal{}
		require.NoError(t, r.openLoadSignal(t.Context(), throttler.AuroraResult{Throttlers: []throttler.Throttler{signal}}))
		engageAutoscaling(r, 2, copier.AutoscaleConfig{Enabled: true, StartThreads: 3, MaxThreads: 3, MaxReadThreads: 2})
		h := startRunner(t, r)
		func() {
			defer h.stop()
			h.await(r.FirstCleanPass(), 30*time.Second, "FirstCleanPass")
			require.Eventually(t, func() bool { return a.ActiveWriteWorkers() == 3 }, time.Second, time.Millisecond)
			require.Equal(t, attempt == 1, r.Progress().Resume)
			require.Equal(t, r.currentLoadSignal(), r.copier.GetThrottler())
			var count int
			require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM t").Scan(&count))
			require.Equal(t, 3, count)
		}()
		require.Equal(t, 1, signal.closes)
		require.Zero(t, a.ActiveWriteWorkers())
	}
}

func TestInjectedApplierMustUseMonitoredTarget(t *testing.T) {
	a, err := applier.New([]applier.Target{{DB: &sql.DB{}}}, applier.NewApplierDefaultConfig())
	require.NoError(t, err)
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}, Applier: a})
	require.NoError(t, err)
	var logs bytes.Buffer
	r.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	const dsn = "u:p@tcp(127.0.0.1:1)/monitored"
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	db, err := sql.Open(dbconn.DriverName, dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	r.target = applier.Target{DB: db, Config: cfg}
	require.NoError(t, r.setupThrottling(t.Context()))
	require.False(t, r.autoscale.Enabled)
	require.Contains(t, logs.String(), "level=INFO msg=\"sync Aurora throttling and autoscaling disabled: injected applier must use the monitored single target\"")
}

func TestAutoscalingPreservesCallerConfig(t *testing.T) {
	cfg := &Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}}
	original := *cfg
	r, err := NewRunner(cfg)
	require.NoError(t, err)
	signal := &syncOwnedSignal{}
	require.NoError(t, r.openLoadSignal(t.Context(), throttler.AuroraResult{Throttlers: []throttler.Throttler{signal}}))
	engageAutoscaling(r, 2, copier.AutoscaleConfig{Enabled: true, StartThreads: 6})
	require.Equal(t, original, *cfg)
	next, err := NewRunner(cfg)
	require.NoError(t, err)
	require.Equal(t, 3, next.sync.Threads)
	require.Equal(t, 5, next.sync.WriteThreads)
	require.NoError(t, r.Close())
}

// Verification reads share the target pool with the change-feed flush, the
// checkpoint and metadata queries and the repair writes, so the read bounds are
// fitted to what is left, with dbconn.ReadBoundsForPool as in migration and move.
func TestSyncFitReadThreadsToPool(t *testing.T) {
	fit := func(connections int, plan concurrency.Plan) *Runner {
		r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5, MaxConnections: connections}})
		require.NoError(t, err)
		if plan.Engaged {
			engageAutoscaling(r, plan.ReadStart, plan.Copier())
			r.flushConcurrency, r.flushBatchSize = plan.FlushConcurrency, plan.FlushBatchSize
		}
		r.fitReadThreadsToPool()
		return r
	}
	for _, cores := range []int{4, 16, 192} {
		for _, client := range []int{1, 4, 64, 256} {
			for _, connections := range []int{8, 16, 128, 256} {
				plan, ok := concurrency.Derive(concurrency.Topology{VCPUs: []int{cores}}, client, true, true)
				require.True(t, ok)
				r := fit(connections, plan)
				reserve := plan.FlushConcurrency + targetMetadataConns + plan.WriteStart
				require.Positive(t, r.sync.Threads)
				require.LessOrEqual(t, r.sync.Threads, r.autoscale.MaxReadThreads)
				require.LessOrEqual(t, r.autoscale.MaxReadThreads, max(1, connections-reserve))
				require.LessOrEqual(t, r.autoscale.MaxReadThreads, plan.MaxReadThreads)
				require.Equal(t, plan.MaxWriteThreads, r.autoscale.MaxThreads, "the write ceiling is not fitted")
			}
		}
	}
	// A pool large enough not to bind leaves the derived bounds alone.
	plan, ok := concurrency.Derive(concurrency.Topology{VCPUs: []int{16}}, 64, true, true)
	require.True(t, ok)
	r := fit(128, plan)
	require.Equal(t, plan.ReadStart, r.sync.Threads)
	require.Equal(t, plan.MaxReadThreads, r.autoscale.MaxReadThreads)

	// Without autoscaling the configured --threads is fitted too, against the
	// change package's default flush width.
	r = fit(change.DefaultFlushConcurrency+targetMetadataConns+5+2, concurrency.Plan{})
	require.Equal(t, 2, r.sync.Threads)
	require.False(t, r.autoscale.Enabled)
	// A pool too small for the reserve keeps one reader so the sync progresses.
	r = fit(8, concurrency.Plan{})
	require.Equal(t, 1, r.sync.Threads)
	// The default pool leaves the configured count alone.
	r = fit(dbconn.DefaultMaxConnections, concurrency.Plan{})
	require.Equal(t, 3, r.sync.Threads)
}

// The Aurora load throttlers pace the sync whether or not autoscaling is
// enabled, matching migration. Before this, sync built them only when
// autoscaling engaged, so a sync onto Aurora without autoscaling ran unthrottled.
func TestSyncThrottlesWithoutAutoscaling(t *testing.T) {
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5, SkipAutoscaling: true}})
	require.NoError(t, err)
	signal := &syncOwnedSignal{syncTestLoad: syncTestLoad{loaded: true}}
	require.NoError(t, r.applyAuroraResult(t.Context(), throttler.AuroraResult{Throttlers: []throttler.Throttler{signal}}))
	require.Equal(t, 1, signal.opens)
	require.True(t, r.TargetUnderLoad())
	require.True(t, r.currentLoadSignal().IsThrottled())
	require.False(t, r.autoscale.Enabled)
	require.Equal(t, 3, r.sync.Threads)
	require.Equal(t, 5, r.sync.WriteThreads)
	require.Zero(t, r.flushConcurrency)
	require.NoError(t, r.Close())
	require.Equal(t, 1, signal.closes)
}

// fakeAurora stands in for the Aurora probes, which CI cannot run.
func fakeAurora(r *Runner, vcpus int, result throttler.AuroraResult) {
	r.buildAurora = func(context.Context, throttler.AuroraSetup) (throttler.AuroraResult, error) { return result, nil }
	r.auroraVCPUs = func(context.Context, *sql.DB) (int, error) { return vcpus, nil }
}

// setupThrottling end to end, from the probe to the source feed's config.
func TestSyncSetupThrottling(t *testing.T) {
	config, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	newRunner := func(t *testing.T, s *Sync, redoAware bool) *Runner {
		r, err := NewRunner(s)
		require.NoError(t, err)
		r.target = applier.Target{Config: config}
		r.source = sourceInfo{config: config}
		signal := &syncOwnedSignal{syncTestLoad: syncTestLoad{loaded: true}}
		fakeAurora(r, 8, throttler.AuroraResult{Throttlers: []throttler.Throttler{signal}, RedoAware: redoAware})
		t.Cleanup(func() { require.NoError(t, r.Close()) })
		return r
	}

	// With --skip-autoscaling, an Aurora target still throttles the sync, and the
	// feed narrows its flush on the same signal.
	r := newRunner(t, &Sync{Common: flags.Common{Threads: 3, WriteThreads: 5, MaxCommitLatency: 100 * time.Millisecond, SkipAutoscaling: true}}, false)
	require.NoError(t, r.setupThrottling(t.Context()))
	require.True(t, r.currentLoadSignal().IsThrottled())
	require.True(t, r.replClientConfig().UnderLoad())
	require.False(t, r.autoscale.Enabled)
	require.Equal(t, 3, r.sync.Threads)
	require.Equal(t, 5, r.sync.WriteThreads)
	require.Zero(t, r.replClientConfig().FlushConcurrency)

	// By default, a redo-aware target and no commit-latency throttler hold
	// write threads at their start.
	r = newRunner(t, &Sync{Common: flags.Common{MaxConnections: 1000}}, true)
	require.NoError(t, r.setupThrottling(t.Context()))
	require.True(t, r.autoscale.Enabled)
	require.Equal(t, r.autoscale.StartThreads, r.autoscale.MaxThreads)
	feed := r.replClientConfig()
	require.Positive(t, r.flushConcurrency)
	require.Equal(t, r.flushConcurrency, feed.FlushConcurrency)
	require.Equal(t, r.flushBatchSize, feed.BatchSize)

	// With the commit-latency backstop, they may grow.
	r = newRunner(t, &Sync{Common: flags.Common{MaxConnections: 1000, MaxCommitLatency: 100 * time.Millisecond}}, true)
	require.NoError(t, r.setupThrottling(t.Context()))
	require.True(t, r.autoscale.Enabled)
	require.Greater(t, r.autoscale.MaxThreads, r.autoscale.StartThreads)
}

// A target below autoscale.MinVCPUs (2 vCPUs, too small to autoscale)
// runs the sync at one reader, one writer and one flush, with small copy
// chunks.
func TestSyncSmallInstance(t *testing.T) {
	config, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}})
	require.NoError(t, err)
	r.target = applier.Target{Config: config}
	r.source = sourceInfo{config: config}
	fakeAurora(r, 2, throttler.AuroraResult{Throttlers: []throttler.Throttler{&syncOwnedSignal{}}})
	t.Cleanup(func() { require.NoError(t, r.Close()) })

	require.NoError(t, r.setupThrottling(t.Context()))
	require.False(t, r.autoscale.Enabled)
	require.Equal(t, 1, r.sync.Threads)
	require.Equal(t, 1, r.sync.WriteThreads)
	require.Equal(t, uint64(autoscale.SmallInstanceTargetChunkBytes), r.sync.TargetChunkSize)
	feed := r.replClientConfig()
	require.Equal(t, autoscale.SmallInstanceFlushConcurrency, feed.FlushConcurrency)
	require.Zero(t, feed.BatchSize, "the change package's default batch size")
}

// A probe that failed disables autoscaling, with a warning, and leaves the
// configured counts; it never engages scaling against a signal it lacks.
func TestSyncAutoscaleProbeFailure(t *testing.T) {
	r, err := NewRunner(&Sync{Common: flags.Common{Threads: 3, WriteThreads: 5}})
	require.NoError(t, err)
	var logs bytes.Buffer
	r.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, r.applyAuroraResult(t.Context(), throttler.AuroraResult{ProbeErr: errors.New("probe failed")}))
	require.False(t, r.autoscale.Enabled)
	require.Equal(t, 3, r.sync.Threads)
	require.Equal(t, 5, r.sync.WriteThreads)
	require.Contains(t, logs.String(), "could not determine whether the target is Aurora")
	require.False(t, r.TargetUnderLoad())
}

// --max-commit-latency matches migrate: the Go-API zero value is not
// replaced with the CLI default, so zero disables the throttler here too.
func TestSyncMaxCommitLatencyZero(t *testing.T) {
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	require.Zero(t, r.sync.MaxCommitLatency)
}

// engageAutoscaling stands in for a concurrency.Engage that engaged, for tests
// that need fixed bounds rather than ones derived from an instance.
func engageAutoscaling(r *Runner, readStart int, config copier.AutoscaleConfig) {
	r.autoscale = config
	r.sync.Threads, r.sync.WriteThreads = readStart, config.StartThreads
}
