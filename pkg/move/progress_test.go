package move

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/checksum"
	"github.com/block/spirit/pkg/copier/copiertest"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

type progressChecker struct{ checksum.Checker }

func (progressChecker) GetProgress() status.ChecksumProgress {
	return status.ChecksumProgress{RowsChecked: 25, RowsTotal: 100}
}

func (progressChecker) ContinuousActive() bool { return false }

func (c progressChecker) ChecksumStatus() checksum.ChecksumStatus {
	return checksum.ChecksumStatus{Progress: c.GetProgress()}
}

func TestMoveProgress(t *testing.T) {
	t.Parallel()
	r := &Runner{}
	require.Empty(t, r.Progress().Tables)
	require.Empty(t, r.Progress().Copy)
	a := table.NewMockChunker("a", 100)
	b := table.NewMockChunker("b", 200)
	a.Feedback(nil, 0, 50) // rows settled by the applier
	b.Feedback(nil, 0, 20)
	r.copyChunker = table.NewMultiChunker(a, b)
	p := r.Progress()
	require.Len(t, p.Tables, 2)
	var total uint64
	for _, row := range p.Tables {
		total += row.RowsTotal
		require.False(t, row.IsComplete)
	}
	require.EqualValues(t, 300, total)
	require.Equal(t, status.CopyProgress{RowsCopied: 70, RowsTotal: 300}, p.Copy) // Both counters summed across Tables, before any state is set.
	r.copyChunker = a
	require.Equal(t, []status.TableProgress{{TableName: "a", RowsCopied: 50, RowsTotal: 100}}, r.Progress().Tables)
	r.copier = copiertest.Stub{
		ETA: status.ETA{State: status.ETAReady, Duration: time.Minute},
		// The copier's own measure, which Copy must never report.
		Copy: status.CopyProgress{RowsCopied: 7, RowsTotal: 9},
	}
	r.status.Set(status.CopyRows)
	p = r.Progress()
	require.Equal(t, status.ETA{State: status.ETAReady, Duration: time.Minute}, p.ETA)
	require.Equal(t, status.CopyProgress{RowsCopied: 50, RowsTotal: 100}, p.Copy)
	require.Equal(t, "50/100 50.00% copyRows ETA 1m0s", p.Summary)
	// The log block reports the same copy measure as the API, percentage
	// included, on the same tick.
	block := r.Status()
	require.Contains(t, block, " 50.00%  50/100  chunk-size=0  eta=1m0s  throttled=false")
	require.NotContains(t, block, "7/9")
	r.checker = progressChecker{}
	r.status.Set(status.Checksum)
	p = r.Progress()
	require.Equal(t, status.ChecksumProgress{RowsChecked: 25, RowsTotal: 100}, p.Checksum)
	require.Equal(t, p.Checksum.String(), p.Summary)
	require.Empty(t, p.ETA)
	require.Equal(t, status.CopyProgress{RowsCopied: 50, RowsTotal: 100}, p.Copy) // The copy reading outlives the copy phase.
	r.usedResumeFromCheckpoint.Store(true)
	r.status.Set(status.WaitingOnSentinelTable)
	p = r.Progress()
	require.True(t, p.Resume)
	require.Equal(t, "Waiting on Sentinel Table", p.Summary) // No logging or target access.
	require.Empty(t, p.ETA)
	require.Equal(t, status.CopyProgress{RowsCopied: 50, RowsTotal: 100}, p.Copy)
	require.Empty(t, p.Checksum)
}

func TestMoveProgressChunkerPublication(t *testing.T) {
	t.Parallel()
	r := &Runner{}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			r.chunkerMu.Lock()
			r.copyChunker = table.NewMockChunker("a", 100)
			r.chunkerMu.Unlock()
		}
	})
	for range 100 {
		_ = r.Progress()
	}
	wg.Wait()
}

func TestMoveProgressPolledConcurrently(t *testing.T) {
	t.Parallel()
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)

	src := cfg.Clone()
	src.DBName = "progress_source"
	dest := cfg.Clone()
	dest.DBName = "progress_dest"

	// Convert src and dest back to DSNs.
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	// create some data to copy.
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS progress_source`)
	testutils.RunSQL(t, `CREATE DATABASE progress_source`)
	testutils.RunSQL(t, `CREATE TABLE progress_source.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `CREATE TABLE progress_source.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO progress_source.t1 (id, val) VALUES (1, 'one'), (2, 'two'), (3, 'three')`)
	testutils.RunSQL(t, `INSERT INTO progress_source.t2 (id, val) VALUES (4, 'four'), (5, 'five'), (6, 'six')`)

	// reset the target database.
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS progress_dest`)
	testutils.RunSQL(t, `CREATE DATABASE progress_dest`)

	// test
	move := &Move{
		SourceDSN: sourceDSN,
		TargetDSN: targetDSN,
		Common:    flags.Common{Threads: 2, WriteThreads: 2},
	}
	runner, err := NewRunner(move)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runner.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	var pollers sync.WaitGroup
	pollers.Go(func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = runner.Progress()
			}
		}
	})
	runErr := runner.Run(t.Context())
	cancel()
	pollers.Wait()
	require.NoError(t, runErr)
}

// TestSnapshotSourceIsComplete pins that the move runner fills in every
// runtime.Source function but SentinelSchema, which a move leaves nil because
// its sources can span several schemas. With Source a struct, a field left nil
// compiles and panics only when a report reads it.
func TestSnapshotSourceIsComplete(t *testing.T) {
	t.Parallel()
	src := reflect.ValueOf((&Runner{}).snapshot(status.Initial).Source)
	for i := range src.NumField() {
		name := src.Type().Field(i).Name
		if name == "SentinelSchema" {
			require.True(t, src.Field(i).IsNil(), "a move reports no sentinel schema")
			continue
		}
		require.False(t, src.Field(i).IsNil(), "runtime.Source.%s is not set", name)
	}
}
