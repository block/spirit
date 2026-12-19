package applier

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// contentionTables creates src and dst, each with a UNIQUE secondary index,
// in a database of the test's own, and returns the target connection (opened
// through dbconn.New, so it runs READ COMMITTED like spirit's own pools) and
// a chunk mapping src onto dst.
func contentionTables(t *testing.T, dbConfig *dbconn.DBConfig) (*sql.DB, *table.Chunk) {
	t.Helper()
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	for _, name := range []string{"src", "dst"} {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf(`CREATE TABLE %s (
			id INT NOT NULL PRIMARY KEY,
			b INT NOT NULL,
			pad VARCHAR(100) NOT NULL DEFAULT '',
			UNIQUE KEY b (b)
		)`, name))
		require.NoError(t, err)
	}
	targetDB, err := dbconn.New(testutils.DSNForDatabase(dbName), dbConfig)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(targetDB) })

	src := table.NewTableInfo(db, dbName, "src")
	require.NoError(t, src.SetInfo(t.Context()))
	dst := table.NewTableInfo(db, dbName, "dst")
	require.NoError(t, dst.SetInfo(t.Context()))
	return targetDB, &table.Chunk{
		Table:         src,
		NewTable:      dst,
		ColumnMapping: table.NewColumnMapping(src, dst, nil),
	}
}

func contentionRows(ids ...int) [][]any {
	rows := make([][]any, len(ids))
	for i, id := range ids {
		rows[i] = []any{int64(id), int64(id), "copied"}
	}
	return rows
}

// applyChunkAndWait applies rows through the copy path and returns the callback's
// result.
func applyChunkAndWait(t *testing.T, a *MySQLApplier, chunk *table.Chunk, rows [][]any) (int64, error) {
	t.Helper()
	type result struct {
		affected int64
		err      error
	}
	done := make(chan result, 1)
	require.NoError(t, a.Apply(t.Context(), chunk, rows, func(affected int64, err error) {
		done <- result{affected, err}
	}))
	require.NoError(t, a.Wait(t.Context()))
	r := <-done
	return r.affected, r.err
}

// TestChunkletSurvivesFeedDeadlocks is the production shape: the copier's
// INSERT IGNORE chunklets run against concurrent change-feed REPLACE batches
// on a table with a UNIQUE secondary index. The two take next-key locks on
// that index in different row orders, so they deadlock (1213). MaxRetries is
// 1, so before the copy path tolerated contention, the first deadlock a
// chunklet lost failed the copy. Now every Apply must succeed, and the test
// requires the contention path to have run so it cannot pass vacuously.
func TestChunkletSurvivesFeedDeadlocks(t *testing.T) {
	dbConfig := dbconn.NewDBConfig()
	dbConfig.MaxRetries = 1
	targetDB, chunk := contentionTables(t, dbConfig)

	const numRows = 4000 // four chunklets of chunkletMaxRows
	ids := make([]int, numRows)
	for i := range ids {
		ids[i] = i + 1
	}
	rows := contentionRows(ids...)

	cfg := NewApplierDefaultConfig()
	cfg.Threads = 4
	cfg.DBConfig = dbConfig
	a, err := New([]Target{{DB: targetDB}}, cfg)
	require.NoError(t, err)
	require.NoError(t, a.Start(t.Context()))
	defer func() { require.NoError(t, a.Stop()) }()

	// The feed: 8 writers REPLACE 250-row batches of the same keys, each in a
	// shuffled order. Their own deadlocks and lock waits are expected and
	// ignored; they only exist to contend with the copy.
	feedCtx, stopFeed := context.WithCancel(t.Context())
	var feed sync.WaitGroup
	var feedBatches atomic.Int64
	for range 8 {
		feed.Go(func() {
			batch := make([]string, 250)
			for feedCtx.Err() == nil {
				for i := range batch {
					id := rand.IntN(numRows) + 1
					batch[i] = fmt.Sprintf("(%d, %d, 'feed')", id, id)
				}
				_, err := targetDB.ExecContext(feedCtx, "REPLACE INTO dst (id, b, pad) VALUES "+strings.Join(batch, ", "))
				if err == nil {
					feedBatches.Add(1)
				}
			}
		})
	}
	defer func() {
		stopFeed()
		feed.Wait()
	}()

	// Keep copying the same rows until a chunklet has lost to contention at
	// least once. INSERT IGNORE of rows that already exist still takes the
	// shared locks duplicate detection needs, so every round contends.
	deadline := time.Now().Add(60 * time.Second)
	for round := 0; a.contendedAttempts.Load() == 0; round++ {
		require.True(t, time.Now().Before(deadline),
			"no chunklet hit lock contention in %d rounds (%d feed batches committed)", round, feedBatches.Load())
		_, err := applyChunkAndWait(t, a, chunk, rows)
		require.NoError(t, err, "round %d", round)
	}
	t.Logf("contended chunklet writes: %d, feed batches committed: %d", a.contendedAttempts.Load(), feedBatches.Load())

	// Every key is present exactly once in the UNIQUE index.
	stopFeed()
	feed.Wait()
	var count, distinctB int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*), COUNT(DISTINCT b) FROM dst").Scan(&count, &distinctB))
	require.Equal(t, numRows, count)
	require.Equal(t, numRows, distinctB)
}

// stagedDeadlock is a chunklet of rows 1-16 that is sure to lose a deadlock,
// with the transaction it lost to still holding row 12 afterwards.
type stagedDeadlock struct {
	targetDB *sql.DB
	applier  *MySQLApplier
	holder   *sql.Tx
	done     chan applyResult
}

type applyResult struct {
	affected int64
	err      error
}

// stageDeadlock builds the cycle. Another transaction modifies many rows of a
// filler table (so it is heavier, and InnoDB rolls back the chunklet rather
// than it) and locks existing row 12. The chunklet INSERT IGNORE of rows 1-16
// inserts 1-11, then waits on row 12 for duplicate detection. The other
// transaction then locks row 3, which the chunklet holds: a cycle, broken by
// rolling the chunklet back with 1213. MaxRetries is 1, so
// RetryableTransaction gives up on it at once. It returns once the chunklet
// has lost the deadlock; the holder still holds row 12.
func stageDeadlock(t *testing.T, dbConfig *dbconn.DBConfig) *stagedDeadlock {
	t.Helper()
	dbConfig.MaxRetries = 1
	targetDB, chunk := contentionTables(t, dbConfig)
	dbName := chunk.NewTable.SchemaName

	_, err := targetDB.ExecContext(t.Context(), "INSERT INTO dst (id, b, pad) VALUES (12, 12, 'existing')")
	require.NoError(t, err)
	_, err = targetDB.ExecContext(t.Context(), "CREATE TABLE filler (id INT NOT NULL PRIMARY KEY, v INT NOT NULL)")
	require.NoError(t, err)
	_, err = targetDB.ExecContext(t.Context(), `INSERT INTO filler (id, v)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 1000) SELECT n, 0 FROM seq`)
	require.NoError(t, err)

	holder, err := targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	_, err = holder.ExecContext(t.Context(), "UPDATE filler SET v = v + 1")
	require.NoError(t, err)
	var held int
	require.NoError(t, holder.QueryRowContext(t.Context(), "SELECT id FROM dst WHERE id = 12 FOR UPDATE").Scan(&held))

	cfg := NewApplierDefaultConfig()
	cfg.Threads = 1
	cfg.DBConfig = dbConfig
	a, err := New([]Target{{DB: targetDB}}, cfg)
	require.NoError(t, err)
	require.NoError(t, a.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, a.Stop()) })

	ids := make([]int, 16)
	for i := range ids {
		ids[i] = i + 1
	}
	done := make(chan applyResult, 1)
	require.NoError(t, a.Apply(t.Context(), chunk, contentionRows(ids...), func(affected int64, err error) {
		done <- applyResult{affected, err}
	}))

	// Wait until the chunklet is blocked on row 12.
	require.Eventually(t, func() bool {
		var waiting int
		err := targetDB.QueryRowContext(t.Context(), `SELECT COUNT(*)
			FROM performance_schema.data_lock_waits w
			JOIN performance_schema.data_locks l ON l.ENGINE = w.ENGINE AND l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
			WHERE l.OBJECT_SCHEMA = ? AND l.OBJECT_NAME = 'dst'`, dbName).Scan(&waiting)
		return err == nil && waiting > 0
	}, 10*time.Second, 5*time.Millisecond)

	// Close the cycle. The chunklet is the lighter transaction, so it is the
	// one rolled back, and this lock request then goes through (row 3 no
	// longer exists, so it matches nothing and keeps no lock).
	_, err = holder.ExecContext(t.Context(), "SELECT id FROM dst WHERE id = 3 FOR UPDATE")
	require.NoError(t, err, "the chunklet, not the holder, must lose the deadlock")
	// The holder can proceed before the chunklet's session has returned the
	// error to the applier.
	require.Eventually(t, func() bool { return a.contendedAttempts.Load() == 1 }, 10*time.Second, time.Millisecond)
	return &stagedDeadlock{targetDB: targetDB, applier: a, holder: holder, done: done}
}

// TestChunkletSplitsAfterDeadlock: after the chunklet loses the staged
// deadlock, its first half (rows 1-8) must commit while row 12 is still held,
// which only a split can do: a retry of all 16 rows would wait on row 12. Once
// the holder releases row 12 the second half commits, and the affected rows
// are summed across both statements.
func TestChunkletSplitsAfterDeadlock(t *testing.T) {
	s := stageDeadlock(t, dbconn.NewDBConfig())

	require.Eventually(t, func() bool {
		var firstHalf int
		err := s.targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dst WHERE id BETWEEN 1 AND 8").Scan(&firstHalf)
		return err == nil && firstHalf == 8
	}, 10*time.Second, 5*time.Millisecond, "the first half must commit while row 12 is still held")
	require.NoError(t, s.holder.Rollback())

	r := <-s.done
	require.NoError(t, r.err)
	require.Equal(t, int64(15), r.affected, "row 12 already existed; the other 15 are new")
	require.Equal(t, int64(1), s.applier.contendedAttempts.Load(), "only the full chunklet deadlocked")

	var count int
	require.NoError(t, s.targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dst").Scan(&count))
	require.Equal(t, 16, count)
	var pad string
	require.NoError(t, s.targetDB.QueryRowContext(t.Context(), "SELECT pad FROM dst WHERE id = 12").Scan(&pad))
	require.Equal(t, "existing", pad, "INSERT IGNORE must not overwrite the existing row")
}

// TestChunkletDeadlockGiveUpKeepsCause: the chunklet splits after the staged
// deadlock, and its time bound then ends during the second half's first lock
// wait on row 12, before that half has seen any contention of its own. The
// error must still name the deadlock that caused the split, not just the
// deadline.
func TestChunkletDeadlockGiveUpKeepsCause(t *testing.T) {
	SetChunkTaskTimeoutForTest(t, 2*time.Second)
	dbConfig := dbconn.NewDBConfig()
	dbConfig.InnodbLockWaitTimeout = 10 // the deadline, not a 1205, must end the wait
	s := stageDeadlock(t, dbConfig)

	r := <-s.done
	require.ErrorContains(t, r.err, "Error 1213")
	require.ErrorIs(t, r.err, context.DeadlineExceeded)
	require.NotContains(t, r.err.Error(), "\n", "the error is one line")
}

// TestChunkletRetryStopsOnCancel: Stop while a chunklet is retrying lock
// contention must end the retry promptly with context.Canceled.
func TestChunkletRetryStopsOnCancel(t *testing.T) {
	dbConfig := dbconn.NewDBConfig()
	dbConfig.MaxRetries = 1
	dbConfig.InnodbLockWaitTimeout = 1
	targetDB, chunk := contentionTables(t, dbConfig)
	_, err := targetDB.ExecContext(t.Context(), "INSERT INTO dst (id, b, pad) VALUES (1, 1, 'existing')")
	require.NoError(t, err)
	holder, err := targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback() }()
	var held int
	require.NoError(t, holder.QueryRowContext(t.Context(), "SELECT id FROM dst WHERE id = 1 FOR UPDATE").Scan(&held))

	cfg := NewApplierDefaultConfig()
	cfg.Threads = 1
	cfg.DBConfig = dbConfig
	a, err := New([]Target{{DB: targetDB}}, cfg)
	require.NoError(t, err)
	require.NoError(t, a.Start(t.Context()))
	defer func() { require.NoError(t, a.Stop()) }()

	done := make(chan applyResult, 1)
	require.NoError(t, a.Apply(t.Context(), chunk, contentionRows(1, 2), func(affected int64, err error) {
		done <- applyResult{affected, err}
	}))
	require.Eventually(t, func() bool { return a.contendedAttempts.Load() >= 1 }, 10*time.Second, time.Millisecond)
	stopped := time.Now()
	require.NoError(t, a.Stop())

	select {
	case r := <-done:
		require.ErrorIs(t, r.err, context.Canceled)
		require.Less(t, time.Since(stopped), 5*time.Second)
	case <-time.After(10 * time.Second):
		t.Fatal("the chunklet kept retrying after Stop")
	}
}

// TestChunkletRetriesLockWaitTimeout: another session holds one row of the
// chunklet locked for longer than MaxRetries lock waits. The chunklet must
// keep retrying past MaxRetries, without splitting, and succeed once the lock
// is released.
func TestChunkletRetriesLockWaitTimeout(t *testing.T) {
	dbConfig := dbconn.NewDBConfig()
	dbConfig.MaxRetries = 1
	dbConfig.InnodbLockWaitTimeout = 1
	targetDB, chunk := contentionTables(t, dbConfig)

	_, err := targetDB.ExecContext(t.Context(), "INSERT INTO dst (id, b, pad) VALUES (7, 7, 'existing')")
	require.NoError(t, err)

	// INSERT IGNORE needs a shared lock on row 7 to detect the duplicate, so
	// every attempt waits innodb_lock_wait_timeout and fails with 1205.
	holder, err := targetDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback() }()
	var held int
	require.NoError(t, holder.QueryRowContext(t.Context(), "SELECT id FROM dst WHERE id = 7 FOR UPDATE").Scan(&held))

	cfg := NewApplierDefaultConfig()
	cfg.Threads = 1
	cfg.DBConfig = dbConfig
	a, err := New([]Target{{DB: targetDB}}, cfg)
	require.NoError(t, err)
	require.NoError(t, a.Start(t.Context()))
	defer func() { require.NoError(t, a.Stop()) }()

	ids := make([]int, 16)
	for i := range ids {
		ids[i] = i + 1
	}
	done := make(chan applyResult, 1)
	require.NoError(t, a.Apply(t.Context(), chunk, contentionRows(ids...), func(affected int64, err error) {
		done <- applyResult{affected, err}
	}))

	// Release only after the chunklet has timed out more often than
	// MaxRetries allows.
	require.Eventually(t, func() bool { return a.contendedAttempts.Load() >= 2 }, 30*time.Second, 10*time.Millisecond)
	require.NoError(t, holder.Rollback())

	r := <-done
	require.NoError(t, r.err)
	require.Equal(t, int64(15), r.affected, "row 7 already existed; the other 15 are new")

	var count int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dst").Scan(&count))
	require.Equal(t, 16, count)
}

// countingHandler counts records by message, at every level.
type countingHandler struct {
	mu     *sync.Mutex
	counts map[string]int
	slog.Handler
}

func newCountingHandler() *countingHandler {
	return &countingHandler{
		mu:      &sync.Mutex{},
		counts:  make(map[string]int),
		Handler: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}),
	}
}

func (h *countingHandler) Handle(ctx context.Context, rec slog.Record) error {
	h.mu.Lock()
	h.counts[rec.Message]++
	h.mu.Unlock()
	return h.Handler.Handle(ctx, rec)
}

func (h *countingHandler) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[msg]
}

// TestChunkletErrorSiblingsNotUnknownWork checks that once one chunklet's
// error has failed a piece of work, the completions of its sibling chunklets
// are recognised as that failure's tail (Debug) rather than logged as an
// anomalous "unknown work" at Error, and that their bookkeeping is released.
func TestChunkletErrorSiblingsNotUnknownWork(t *testing.T) {
	dbConfig := dbconn.NewDBConfig()
	targetDB, chunk := contentionTables(t, dbConfig)

	logs := newCountingHandler()
	cfg := NewApplierDefaultConfig()
	cfg.Threads = 1 // chunklets complete in order, so the failing first one claims the work before its siblings arrive
	cfg.DBConfig = dbConfig
	cfg.Logger = slog.New(logs)
	a, err := New([]Target{{DB: targetDB}}, cfg)
	require.NoError(t, err)
	require.NoError(t, a.Start(t.Context()))
	defer func() { require.NoError(t, a.Stop()) }()

	ids := make([]int, 3*chunkletMaxRows)
	for i := range ids {
		ids[i] = i + 1
	}
	rows := contentionRows(ids...)
	rows[0] = []any{int64(1)} // column count mismatch: the first chunklet fails before writing
	_, err = applyChunkAndWait(t, a, chunk, rows)
	require.ErrorContains(t, err, "column count mismatch")

	require.Eventually(t, func() bool {
		return logs.count("feedbackCoordinator received completion for work that already failed") == 2
	}, 10*time.Second, 10*time.Millisecond)
	require.Zero(t, logs.count("feedbackCoordinator received completion for unknown work"))
	a.pendingMutex.Lock()
	defer a.pendingMutex.Unlock()
	require.Empty(t, a.abandonedWork)
}
