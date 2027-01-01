package checksum

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/throttler"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// newTestChunker returns an open mock chunker that hands out n chunks of
// 1000 ids each, the same chunks again after Reset.
func newTestChunker(n int) *table.MockChunker {
	chunks := make([]*table.Chunk, n)
	for i := range n {
		chunks[i] = newTestChunk(uint64(i*1000), uint64((i+1)*1000))
	}
	return table.NewMockChunkerFromChunks(chunks...)
}

func newTestChunk(lo, hi uint64) *table.Chunk {
	loDatum, err := table.NewDatumFromValue(lo, "bigint unsigned")
	if err != nil {
		panic(err)
	}
	hiDatum, err := table.NewDatumFromValue(hi, "bigint unsigned")
	if err != nil {
		panic(err)
	}
	return &table.Chunk{
		Key:        []string{"id"},
		ChunkSize:  hi - lo,
		LowerBound: &table.Boundary{Value: []table.Datum{loDatum}, Inclusive: true},
		UpperBound: &table.Boundary{Value: []table.Datum{hiDatum}, Inclusive: false},
		Table:      &table.TableInfo{SchemaName: "test", TableName: "t"},
		NewTable:   &table.TableInfo{SchemaName: "test", TableName: "t"},
	}
}

// declineHotSnapshot stubs out the hot-range snapshot fallback. These tests
// swap readChunk for a hook, so their chunks are synthetic: no TableInfo, no
// ColumnMapping, and sentinel *sql.DB values. Declining the capture is what
// the real one does for a range it cannot freeze, and it keeps the fallback
// out of tests that are about something else. Tests that are about the
// snapshot itself install their own hook over this one.
func declineHotSnapshot(c *LocklessChecker) {
	c.snapshotChunk = func(context.Context, *table.Chunk) (*hotSnapshot, error) { return nil, nil }
}

// newTestChecker builds a checker with a swapped readChunk hook. The hook
// receives the chunk and an attempt counter (incremented each call for the
// same chunk pointer) so tests can express "fail twice, then pass" etc.
//
// We pass nil DB pointers (allowed because readChunk is swapped) but the
// constructor requires non-nil, so use minimal sentinel values.
func newTestChecker(t *testing.T, chunker table.Chunker, cfg CheckerConfig,
	read func(ctx context.Context, chunk *table.Chunk, attempt int) (srcCRC, tgtCRC int64, tgtCount uint64, err error),
) *LocklessChecker {
	t.Helper()
	// Empty *sql.DB pointers: they are never used, because readChunk (and the
	// snapshot/split hooks) are swapped before Run.
	srcDB, tgtDB := &sql.DB{}, &sql.DB{}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{srcDB}, []*sql.DB{tgtDB}, chunker, nil, nil, &cfg)
	declineHotSnapshot(c)

	attempts := sync.Map{}
	c.readChunk = func(ctx context.Context, chunk *table.Chunk) (int64, int64, uint64, uint64, error) {
		var n int
		if v, ok := attempts.Load(chunk); ok {
			n = v.(int) + 1
		} else {
			n = 1
		}
		attempts.Store(chunk, n)
		srcCRC, tgtCRC, count, err := read(ctx, chunk, n)
		// The legacy 3-value read hook supplies a single row count that
		// applies to BOTH source and target — these tests exercise CRC-only
		// divergence with matching counts. Tests that need divergent counts
		// use newTestCheckerSig below.
		return srcCRC, tgtCRC, count, count, err
	}
	return c
}

// newTestCheckerSig is like newTestChecker but the read hook returns full
// signatures (CRC + count) for source and target independently, so tests can
// exercise row-count divergence with matching CRCs (the defense-in-depth gap
// this comparison closes).
func newTestCheckerSig(t *testing.T, chunker table.Chunker, cfg CheckerConfig,
	read func(ctx context.Context, chunk *table.Chunk, attempt int) (srcCRC, tgtCRC int64, srcCount, tgtCount uint64, err error),
) *LocklessChecker {
	t.Helper()
	srcDB, tgtDB := &sql.DB{}, &sql.DB{}
	applySharedDefaults(&cfg)
	c := newLocklessChecker([]*sql.DB{srcDB}, []*sql.DB{tgtDB}, chunker, nil, nil, &cfg)
	declineHotSnapshot(c)

	attempts := sync.Map{}
	c.readChunk = func(ctx context.Context, chunk *table.Chunk) (int64, int64, uint64, uint64, error) {
		var n int
		if v, ok := attempts.Load(chunk); ok {
			n = v.(int) + 1
		} else {
			n = 1
		}
		attempts.Store(chunk, n)
		return read(ctx, chunk, n)
	}
	return c
}

// runUntil starts ctr.Run in a goroutine and returns:
//   - a stop function that cancels and waits for Run to exit
//   - a channel that receives Run's return value
func runUntil(t *testing.T, c *LocklessChecker) (stop func() error, errCh <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan error, 1)
	go func() {
		// RunContinuous is the unbounded pass loop: these tests drive the
		// checker until they cancel it. It filters cancellation to nil, so the
		// helper reports ctx.Err() instead — the tests assert on it.
		if err := c.RunContinuous(ctx); err != nil {
			out <- err
			return
		}
		out <- ctx.Err()
	}()
	return func() error {
		cancel()
		select {
		case err := <-out:
			return err
		case <-time.After(5 * time.Second):
			return errors.New("Run did not return within 5s of cancel")
		}
	}, out
}

// runUntilClean is runUntil for the finite contract: it drives RunUntilClean,
// which keeps passing until a pass needs nothing (or MaxPasses gives up).
func runUntilClean(t *testing.T, c *LocklessChecker) (stop func() error, errCh <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan error, 1)
	go func() { out <- c.RunUntilClean(ctx) }()
	return func() error {
		cancel()
		select {
		case err := <-out:
			return err
		case <-time.After(5 * time.Second):
			return errors.New("RunUntilClean did not return within 5s of cancel")
		}
	}, out
}

// waitFirstPassDecided waits until pass 1 has completed and Run has decided
// whether to signal FirstCleanPass. PassesCompleted is incremented before that
// decision, so waiting on it alone lets a non-blocking FirstCleanPass read land
// in the gap. NextPassAt is set at the top of the next iteration, after the
// decision, but only while waiting between passes, so the checker must use a
// long minPassInterval (e.g. time.Hour).
func waitFirstPassDecided(t *testing.T, c *LocklessChecker, timeout time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool {
		s := c.Stats()
		return s.PassesCompleted == 1 && !s.NextPassAt.IsZero()
	}, timeout, time.Millisecond)
}

// fastConfig is a default config tuned for fast tests: 50ms retry delay,
// silent logger.
func fastConfig() CheckerConfig {
	return CheckerConfig{
		Concurrency: 4,
		RetryDelay:  50 * time.Millisecond,
		// Back-to-back passes. A zero here means "let the mode pick", which in
		// continuous mode is an hour.
		minPassInterval: time.Millisecond,
		MaxQueueSize:    16,
		Logger:          slog.New(slog.NewTextHandler(testWriter{}, &slog.HandlerOptions{Level: slog.LevelError})),
	}
}

// testWriter discards log output unless a test wants to read it.
type testWriter struct{}

func (testWriter) Write(p []byte) (int, error) { return len(p), nil }

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestLocklessMinPassIntervalPacesPasses verifies minPassInterval throttles
// the gap between passes: the first pass runs immediately, then each subsequent
// pass waits until minPassInterval has elapsed since the previous pass started.
// With an always-clean table, reaching 3 passes therefore cannot happen before
// 2*minPassInterval. Only the lower bound is asserted (the upper bound would be
// timing-flaky).
func TestLocklessMinPassIntervalPacesPasses(t *testing.T) {
	const interval = 100 * time.Millisecond
	cfg := fastConfig()
	cfg.minPassInterval = interval
	chunker := newTestChunker(1)
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 7, 7, 100, nil // always match
		},
	)

	start := time.Now()
	stop, _ := runUntil(t, c)
	t.Cleanup(func() { _ = stop() })

	require.Eventually(t, func() bool { return c.Stats().PassesCompleted >= 3 },
		5*time.Second, 5*time.Millisecond, "expected at least 3 passes")
	require.GreaterOrEqual(t, time.Since(start), 2*interval,
		"three passes must span at least two inter-pass intervals; pacing not applied")
}

// TestCleanPassQuietTable: every chunk matches on first read; first clean
// pass should fire promptly and counters should reflect the pass.
func TestCleanPassQuietTable(t *testing.T) {
	chunker := newTestChunker(10)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 42, 42, 1000, nil
		},
	)

	stop, _ := runUntil(t, c)

	select {
	case <-c.FirstCleanPass():
		// good — fired
	case <-time.After(2 * time.Second):
		t.Fatal("FirstCleanPass did not fire within 2s on quiet table")
	}

	stats := c.Stats()
	require.GreaterOrEqual(t, stats.PassesCompleted, uint64(1))
	require.Equal(t, uint64(0), stats.MismatchesDetected)
	require.Equal(t, 0, stats.RetryQueueDepth)
	require.Equal(t, uint64(0), stats.PermanentFailures)
	require.False(t, stats.FirstCleanPassAt.IsZero())

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil, "expected cancellation, got %v", err)
}

// TestTargetCatchesUpToOriginal: chunk mismatches on first read; on retry,
// the target CRC matches the *original* source CRC (i.e. target caught up
// to the version we first saw on the source). Counts as a pass.
func TestTargetCatchesUpToOriginal(t *testing.T) {
	chunker := newTestChunker(3)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if attempt == 1 {
				// First read: target lags; src=100, target=99
				return 100, 99, 1000, nil
			}
			// Retry: target has caught up to original src=100; src may
			// also still be 100. tgtCRC == originalSrcCRC ⇒ pass.
			return 100, 100, 1000, nil
		},
	)

	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatal("FirstCleanPass did not fire")
	}
	stats := c.Stats()
	require.Equal(t, uint64(3), stats.MismatchesDetected, "every chunk first-read mismatched")
	require.Equal(t, uint64(0), stats.PermanentFailures)
	require.Equal(t, 0, stats.RetryQueueDepth)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestTargetCatchesUpToNewSource: source ALSO advanced during retry
// window, but target matches the new source CRC. tgtCRC == newSrcCRC ⇒
// pass without entering hot-chunk path.
func TestTargetCatchesUpToNewSource(t *testing.T) {
	chunker := newTestChunker(2)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if attempt == 1 {
				return 100, 99, 1000, nil // src=100, tgt=99
			}
			// On retry: src moved to 200, target also at 200 (target
			// applied the same change). tgtCRC == newSrcCRC ⇒ pass.
			return 200, 200, 1000, nil
		},
	)
	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatal("FirstCleanPass did not fire")
	}
	stats := c.Stats()
	require.Equal(t, uint64(2), stats.MismatchesDetected)
	require.Equal(t, uint64(0), stats.PermanentFailures)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestHotChunkConverges: source CRC keeps changing for a few retries, then
// settles. Chunk eventually passes; pass completes; FirstCleanPass fires.
// HotChunkCount briefly observable mid-test.
func TestHotChunkConverges(t *testing.T) {
	chunker := newTestChunker(1)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			switch attempt {
			case 1:
				return 100, 99, 1000, nil // mismatch
			case 2:
				return 200, 99, 1000, nil // src changed, tgt unchanged ⇒ hot, re-queue
			case 3:
				return 300, 200, 1000, nil // src changed AGAIN, tgt matches PREVIOUS src ⇒ hot per current code (tgt != originalSrc which is now 200, tgt != newSrc=300, src != original=200 ⇒ hot, replace original with 300)
			case 4:
				return 300, 300, 1000, nil // pass
			default:
				return 300, 300, 1000, nil
			}
		},
	)
	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire; stats=%+v", c.Stats())
	}
	stats := c.Stats()
	require.Equal(t, uint64(1), stats.MismatchesDetected)
	require.Equal(t, uint64(0), stats.PermanentFailures)
	require.Equal(t, 0, stats.RetryQueueDepth, "queue should drain to empty after convergence")
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestPermanentlyHotChunkDefersToNextPass covers the tail-stall case: one
// continuously changing chunk cannot grow the retry queue, so without a
// per-chunk bound it would keep pass 1 open forever. Deferral completes the
// pass without claiming the chunk was verified or firing FirstCleanPass.
func TestPermanentlyHotChunkDefersToNextPass(t *testing.T) {
	chunker := newTestChunker(1)
	cfg := fastConfig()
	cfg.MaxHotAttempts = 3
	cfg.minPassInterval = time.Hour
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return int64(attempt), 0, 1000, nil
		},
	)

	stop, _ := runUntil(t, c)
	waitFirstPassDecided(t, c, 2*time.Second)
	stats := c.Stats()
	require.Equal(t, uint64(1), stats.HotChunksDeferredThisPass)
	require.Equal(t, uint64(0), stats.ChunksPassedThisPass)
	select {
	case <-c.FirstCleanPass():
		t.Fatal("FirstCleanPass fired for a pass that deferred a hot chunk")
	default:
	}
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestPermanentDivergence: chunk mismatches initially; on retry, source CRC
// unchanged but target CRC still wrong ⇒ ErrPermanentDivergence.
func TestPermanentDivergence(t *testing.T) {
	chunker := newTestChunker(1)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			// src always 100, tgt always 99 — target diverged for real.
			return 100, 99, 1000, nil
		},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrPermanentDivergence, "expected ErrPermanentDivergence, got %v", err)
	stats := c.Stats()
	require.Equal(t, uint64(1), stats.PermanentFailures)
	require.Equal(t, uint64(0), stats.PassesCompleted, "no pass should have completed")
	// FirstCleanPass should NOT have fired.
	select {
	case <-c.FirstCleanPass():
		t.Fatal("FirstCleanPass fired despite permanent divergence")
	default:
	}
}

// TestQueueCapBackpressure: many chunks mismatch, retry delay is long,
// queue fills up to MaxQueueSize. The walker should be back-pressured —
// not aborted — so Run blocks until ctx cancels, with WalkerStalls > 0
// in the stats snapshot and RetryQueueDepth capped at MaxQueueSize.
func TestQueueCapBackpressure(t *testing.T) {
	chunker := newTestChunker(20)
	cfg := fastConfig()
	cfg.MaxQueueSize = 4
	cfg.RetryDelay = 10 * time.Second // retries won't fire during test
	cfg.Concurrency = 1               // serialize so the walker outpaces retry drain

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 100, 99, 1000, nil // every chunk mismatches
		},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx)
	// Clean back-pressure now: ctx cancellation is the only exit.
	require.ErrorIs(t, err, context.DeadlineExceeded,
		"expected context.DeadlineExceeded, got %v", err)
	stats := c.Stats()
	require.GreaterOrEqual(t, stats.WalkerStalls, uint64(1),
		"expected at least one walker stall while queue was at MaxQueueSize")
	// Queue can briefly exceed MaxQueueSize. Three sources of work have
	// already passed the back-pressure gate (which only throttles fresh
	// walker intake) by the time the queue reaches MaxQueueSize, and each
	// becomes a retry when its result is serviced:
	//   - in-flight workers              (up to Concurrency)
	//   - results buffered in resultCh   (up to Concurrency)
	//   - the single-slot pendingFresh prefetch the dispatcher stages
	//     one-ahead of itself             (1)
	// so the worst-case overshoot is 2*Concurrency+1, not 2*Concurrency.
	// (Concurrency=1 here => bound 7; the +1 slot is what made the old
	// 2*Concurrency bound flake at depth 7.) The test cares that the queue
	// stays bounded near MaxQueueSize, not unbounded — anything dramatically
	// larger would be the symptom of a real back-pressure failure. See
	// enqueueRetry's doc comment in lockless.go.
	require.LessOrEqual(t, stats.RetryQueueDepth, cfg.MaxQueueSize+2*cfg.Concurrency+1,
		"queue depth should stay bounded under back-pressure")
}

// TestFirstCleanPassMonotonic: after first clean pass, subsequent drift
// MUST NOT close/re-open the signal. We verify by stopping after observing
// the close and checking again post-stop.
func TestFirstCleanPassMonotonic(t *testing.T) {
	chunker := newTestChunker(2)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 42, 42, 1000, nil
		},
	)
	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatal("FirstCleanPass did not fire")
	}
	// Channel must remain closed for the lifetime of the checker.
	for range 5 {
		select {
		case _, ok := <-c.FirstCleanPass():
			require.False(t, ok, "FirstCleanPass channel re-opened — signal not monotonic")
		default:
			t.Fatal("FirstCleanPass channel reverted to open")
		}
	}
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestReadError: a read error from the source/target read function should
// propagate out of Run.
func TestReadError(t *testing.T) {
	chunker := newTestChunker(1)
	readErr := errors.New("connection refused")
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 0, 0, 0, readErr
		},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, readErr, "expected wrapped read error, got %v", err)
}

// ---------------------------------------------------------------------------
// Recopier tests
// ---------------------------------------------------------------------------

// fakeRecopier is a Recopier used by tests. recopyFn is what fires when
// the checker decides to recopy; calls increments per invocation so tests
// can assert "the recopier was called N times".
type fakeRecopier struct {
	mu       sync.Mutex
	calls    int
	chunks   []*table.Chunk
	recopyFn func(ctx context.Context, chunk *table.Chunk) error
}

func (r *fakeRecopier) Recopy(ctx context.Context, chunk *table.Chunk) error {
	r.mu.Lock()
	r.calls++
	r.chunks = append(r.chunks, chunk)
	fn := r.recopyFn
	r.mu.Unlock()
	if fn != nil {
		return fn(ctx, chunk)
	}
	return nil
}

func (r *fakeRecopier) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

// TestRecopyOnStableDivergence: a chunk mismatches twice with the source
// CRC unchanged. Under Run, the checker calls Recopy
// instead of returning ErrPermanentDivergence; the pass completes with
// the chunk counted in the recopies bucket, and FirstCleanPass fires on
// the follow-up pass that re-verifies the repaired chunks.
func TestRecopyOnStableDivergence(t *testing.T) {
	chunker := newTestChunker(2)
	// The fake recopier "fixes" the chunk so subsequent reads pass. We
	// gate behavior on whether the chunk has been recopied: after recopy,
	// the readChunk hook returns (42, 42); before recopy it returns (100, 99).
	var recopied sync.Map // chunk pointer → recopied? (bool)
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			recopied.Store(chunk, true)
			return nil
		},
	}
	cfg := fastConfig()

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if _, ok := recopied.Load(chunk); ok {
				return 42, 42, 1000, nil // post-recopy reads match
			}
			return 100, 99, 1000, nil // pre-recopy mismatch (stable: src always 100)
		},
	)
	c.recopier = recopier

	stop, _ := runUntilClean(t, c) // Run repairs; RunContinuous does not
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire; stats=%+v calls=%d", c.Stats(), recopier.callCount())
	}
	stats := c.Stats()
	require.Equal(t, uint64(0), stats.PermanentFailures, "with a Recopier, no permanent failures")
	require.GreaterOrEqual(t, recopier.callCount(), 2, "both chunks should have been recopied")

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestFatalDivergenceReconcilesApplyLag is the regression test for the
// false-positive cutover abort: a chunk that is merely behind on applying
// buffered changes (apply lag) must NOT be reported as a fatal divergence.
// Before declaring a stable divergence on the fatal path, the checker drains
// the change feed and re-reads; once the feed flushes, the target catches up
// and the chunk verifies clean — the same reconciliation the cutover performs
// under its table lock.
func TestFatalDivergenceReconcilesApplyLag(t *testing.T) {
	chunker := newTestChunker(1)
	var drained atomic.Bool
	feed := &change.MockSource{
		FlushFn: func(context.Context) error { drained.Store(true); return nil },
	}
	cfg := fastConfig()
	// No recopier: the migration cutover gate's policy is that a confirmed
	// divergence is fatal rather than something to heal.

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			// Source is stable at 100. The target lags at 99 (a buffered change
			// not yet flushed) until the feed drains, after which it matches.
			if drained.Load() {
				return 100, 100, 1000, nil
			}
			return 100, 99, 1000, nil
		},
	)
	c.feeds = []change.Source{feed} // attach a feed so the drain-and-confirm path engages

	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire — apply lag misclassified as divergence; stats=%+v", c.Stats())
	}
	require.Equal(t, uint64(0), c.Stats().PermanentFailures, "apply lag must not count as permanent divergence")
	require.True(t, drained.Load(), "the checker must drain the feed before judging divergence")
	require.GreaterOrEqual(t, feed.Flushes(), 1, "feed.Flush must be called to confirm divergence")

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

func TestHotChunkDuringFeedDrainIsBounded(t *testing.T) {
	var sourceCRC atomic.Int64
	sourceCRC.Store(100)
	feed := &change.MockSource{FlushFn: func(context.Context) error {
		sourceCRC.Add(1)
		return nil
	}}
	cfg := fastConfig() // no recopier: a confirmed divergence is fatal
	cfg.MaxHotAttempts = 3
	cfg.minPassInterval = time.Hour
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
			// Stable between retries, changing only inside Flush. Every retry
			// must take the post-drain hot-chunk branch.
			return sourceCRC.Load(), 99, 1000, nil
		})
	c.feeds = []change.Source{feed}
	stop, _ := runUntil(t, c)
	t.Cleanup(func() { _ = stop() })
	waitFirstPassDecided(t, c, 2*time.Second)
	stats := c.Stats()
	require.Equal(t, 2, feed.Flushes())
	require.Equal(t, uint64(1), stats.HotChunksDeferredThisPass)
	require.Zero(t, stats.ChunksPassedThisPass)
	require.Zero(t, stats.PermanentFailures)
	require.Zero(t, stats.RetryQueueDepth)
	select {
	case <-c.FirstCleanPass():
		t.Fatal("a deferred chunk must not establish a clean pass")
	default:
	}
}

// TestFatalDivergenceStillAbortsAfterDrain guards the fix above: a genuine
// divergence — one the feed drain does NOT reconcile — must still return
// ErrPermanentDivergence. The drain rules out apply lag; it must not mask real
// corruption.
func TestFatalDivergenceStillAbortsAfterDrain(t *testing.T) {
	chunker := newTestChunker(1)
	feed := &change.MockSource{} // Flush is a no-op: draining changes nothing
	cfg := fastConfig()          // no recopier: a confirmed divergence is fatal

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 100, 99, 1000, nil // stable, real divergence; a drain won't fix it
		},
	)
	c.feeds = []change.Source{feed}

	err := c.Run(t.Context())
	require.ErrorIs(t, err, ErrPermanentDivergence,
		"a divergence that survives a feed drain must still be fatal")
	require.GreaterOrEqual(t, feed.Flushes(), 1, "the checker must attempt a drain before the fatal verdict")
	require.Positive(t, c.Stats().PermanentFailures)
}

// TestRecopyPassDoesNotFireFirstCleanPass: a chunk stably diverges and is
// recopied. The pass containing the recopy must NOT fire FirstCleanPass —
// a recopy is a repair, not a verification (the rewritten rows were never
// observed equal, and the recopy itself can race the live replication
// feed). The signal must fire only after the following pass re-reads
// every chunk clean with zero recopies.
func TestRecopyPassDoesNotFireFirstCleanPass(t *testing.T) {
	chunker := newTestChunker(1)
	var recopied sync.Map
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			recopied.Store(chunk, true)
			return nil
		},
	}
	cfg := fastConfig()

	// gate blocks the first post-recopy read (pass 2's fresh read) until
	// the test has asserted that pass 1 completed without firing the
	// signal. Without it there would be a race between "pass 1 done" and
	// "pass 2 instantly completes and legitimately fires".
	gate := make(chan struct{})
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if _, ok := recopied.Load(chunk); ok {
				select {
				case <-gate:
				case <-ctx.Done():
					return 0, 0, 0, ctx.Err()
				}
				return 42, 42, 1000, nil // post-recopy reads verify clean
			}
			return 100, 99, 1000, nil // stable divergence: src constant, tgt wrong
		},
	)
	c.recopier = recopier

	stop, _ := runUntilClean(t, c) // Run repairs; RunContinuous does not

	// Wait for pass 1 — the pass containing the recopy — to complete.
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		stats := c.Stats()
		assert.GreaterOrEqualf(collect, stats.PassesCompleted, uint64(1), "pass 1 did not complete in time; stats=%+v", stats)
	}, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, recopier.callCount(), "chunk should have been recopied in pass 1")

	// Pass 1 contained a recopy, so it must not satisfy the
	// first-clean-pass criterion. Pass 2's read is parked on the gate, so
	// this check cannot race a legitimate later signal.
	select {
	case <-c.FirstCleanPass():
		t.Fatal("FirstCleanPass fired in the pass containing the recopy — recopied data was never read-verified")
	default:
	}

	// Release pass 2's read: the recopied chunk re-verifies equal, the
	// pass completes with zero recopies, and the signal fires.
	close(gate)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire on the follow-up clean pass; stats=%+v", c.Stats())
	}
	stats := c.Stats()
	require.GreaterOrEqual(t, stats.PassesCompleted, uint64(2),
		"signal requires the follow-up pass, so at least 2 passes must have completed")
	require.Equal(t, uint64(0), stats.PermanentFailures)

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestRecopiedChunkReverifiedBeforeCleanPass: by the time FirstCleanPass
// fires, the recopied chunk's range must have been re-read and observed
// equal. The re-read happens on the next pass's fresh walk; the signal
// cannot fire before that pass completes, so observing the signal
// guarantees the re-read happened (happens-before via the pass barrier).
func TestRecopiedChunkReverifiedBeforeCleanPass(t *testing.T) {
	chunker := newTestChunker(2)
	divergent := chunker.Chunks()[0] // only this chunk diverges
	var recopied sync.Map
	var readAfterRecopy atomic.Bool
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			recopied.Store(chunk, true)
			return nil
		},
	}
	cfg := fastConfig()

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if _, ok := recopied.Load(chunk); ok {
				readAfterRecopy.Store(true)
				return 42, 42, 1000, nil // post-recopy read verifies clean
			}
			if chunk == divergent {
				return 100, 99, 1000, nil // stable divergence until recopied
			}
			return 42, 42, 1000, nil
		},
	)
	c.recopier = recopier

	stop, _ := runUntilClean(t, c) // Run repairs; RunContinuous does not
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire; stats=%+v calls=%d", c.Stats(), recopier.callCount())
	}
	require.Equal(t, 1, recopier.callCount(), "exactly one chunk should have been recopied")
	require.True(t, readAfterRecopy.Load(),
		"recopied chunk was never re-read before FirstCleanPass fired")

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestRecopyFailurePropagates: when the Recopier returns an error, the
// checker propagates it out of Run rather than retrying or silently
// continuing.
func TestRecopyFailurePropagates(t *testing.T) {
	chunker := newTestChunker(1)
	recopyErr := errors.New("simulated recopy failure")
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			return recopyErr
		},
	}
	cfg := fastConfig()

	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 100, 99, 1000, nil // stable mismatch
		},
	)
	c.recopier = recopier
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, recopyErr, "expected wrapped recopy error, got %v", err)
	// PermanentFailures must NOT be bumped — the recopy attempt is the
	// alternative to permanent failure, not an additional outcome.
	require.Equal(t, uint64(0), c.Stats().PermanentFailures)
}

// TestRecopyNotCalledForHotChunk: a hot chunk (source CRC keeps changing
// across retries) must NOT trigger recopy. Recopy only fires when the
// source CRC is stable across the retry window.
func TestRecopyNotCalledForHotChunk(t *testing.T) {
	chunker := newTestChunker(1)
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			return nil
		},
	}
	cfg := fastConfig()

	// Source CRC keeps changing on each read; target lags. Eventually
	// (on attempt 4) the target catches up and the chunk passes via the
	// retry path — never a recopy.
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			switch attempt {
			case 1:
				return 100, 99, 1000, nil
			case 2:
				return 200, 99, 1000, nil // src changed, tgt unchanged → hot
			case 3:
				return 300, 200, 1000, nil // src changed, tgt matches *previous* src
				// On the dispatcher side this is: tgt(200) != originalSrc(200)? wait
				// originalSrc was updated to 200 last time. tgt==originalSrc → pass.
			default:
				return 300, 300, 1000, nil
			}
		},
	)
	c.recopier = recopier
	stop, _ := runUntil(t, c)
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire; stats=%+v calls=%d", c.Stats(), recopier.callCount())
	}
	require.Equal(t, 0, recopier.callCount(), "hot chunks must not trigger recopy")
	require.Equal(t, uint64(0), c.Stats().PermanentFailures)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestRecopyOnRowCountMismatch is the lockless-checker analog of the
// defense-in-depth fix: the source and target CRCs MATCH on every read, but
// the row counts differ and stay stable. Before the fix this passed silently
// (CRC equality alone). Now the count divergence is treated like a checksum
// mismatch: it enqueues a retry, the retry sees stable divergence (source
// signature unchanged, target signature still wrong), and the configured
// Recopier is invoked. After recopy the signatures match and the pass
// completes cleanly.
func TestRecopyOnRowCountMismatch(t *testing.T) {
	chunker := newTestChunker(2)
	var recopied sync.Map // chunk pointer → recopied? (bool)
	recopier := &fakeRecopier{
		recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
			recopied.Store(chunk, true)
			return nil
		},
	}
	cfg := fastConfig()

	c := newTestCheckerSig(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, uint64, error) {
			if _, ok := recopied.Load(chunk); ok {
				// Post-recopy: CRCs AND counts match.
				return 42, 42, 10, 10, nil
			}
			// Pre-recopy: CRCs are IDENTICAL (the checksum-only check would
			// pass!) but the source has one more row than the target. Stable
			// across the retry window so it becomes a recopy, not a hot chunk.
			return 42, 42, 11, 10, nil
		},
	)
	c.recopier = recopier

	stop, _ := runUntilClean(t, c) // Run repairs; RunContinuous does not
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("FirstCleanPass did not fire; stats=%+v calls=%d", c.Stats(), recopier.callCount())
	}
	stats := c.Stats()
	require.Equal(t, uint64(0), stats.PermanentFailures)
	require.Equal(t, uint64(2), stats.MismatchesDetected, "both chunks mismatch on row count despite equal CRC")
	require.GreaterOrEqual(t, recopier.callCount(), 2, "both row-count-divergent chunks should have been recopied")

	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// TestPermanentDivergenceOnRowCount: with matching CRCs but a stable row-count
// difference and NO Recopier, the lockless checker must surface
// ErrPermanentDivergence — the count mismatch is a real divergence, not a
// silent pass.
func TestPermanentDivergenceOnRowCount(t *testing.T) {
	chunker := newTestChunker(1)
	c := newTestCheckerSig(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, uint64, error) {
			// CRCs always match; source always has one extra row.
			return 100, 100, 6, 5, nil
		},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrPermanentDivergence, "expected ErrPermanentDivergence, got %v", err)
	require.Equal(t, uint64(1), c.Stats().PermanentFailures)
}

// TestMultiplePassesResetCounters: after a clean pass, counters reset for
// the next pass (ChunksThisPass, ChunksPassedThisPass) while lifetime
// counters (PassesCompleted) accumulate.
func TestMultiplePassesResetCounters(t *testing.T) {
	chunker := newTestChunker(3)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 42, 42, 1000, nil
		},
	)
	stop, _ := runUntil(t, c)

	// Wait for at least 2 passes
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		stats := c.Stats()
		assert.GreaterOrEqualf(collect, stats.PassesCompleted, uint64(2), "did not reach 2 passes in time; stats=%+v", stats)
	}, 3*time.Second, 10*time.Millisecond)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)

	// Chunker should have been Reset() at least once.
	resets := chunker.ResetCount()
	require.GreaterOrEqual(t, resets, 1, "chunker should have been reset between passes")
}

func TestStatsReportsChunkerProgress(t *testing.T) {
	chunker := newTestChunker(4)
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 42, 42, 1000, nil
		},
	)

	_, err := chunker.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(2500), c.Stats().ProgressBasisPoints)

	for range 3 {
		_, err = chunker.Next()
		require.NoError(t, err)
	}
	require.Equal(t, uint64(10000), c.Stats().ProgressBasisPoints)
}

func TestStatsReportsInFlightWork(t *testing.T) {
	chunker := newTestChunker(1)
	started := make(chan struct{})
	release := make(chan struct{})
	cfg := fastConfig()
	cfg.minPassInterval = time.Hour
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			close(started)
			select {
			case <-ctx.Done():
				return 0, 0, 0, ctx.Err()
			case <-release:
				return 42, 42, 1000, nil
			}
		},
	)

	stop, _ := runUntil(t, c)
	<-started
	// The dispatcher publishes InFlight after its send on the buffered work
	// channel completes, so a worker can start the chunk first. Wait for it.
	require.Eventually(t, func() bool { return c.Stats().InFlight == 1 }, time.Second, time.Millisecond)
	close(release)
	require.Eventually(t, func() bool { return c.Stats().InFlight == 0 }, time.Second, time.Millisecond)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
}

// Distinct units ensure progress cannot accidentally use emitted chunks.
type estimateChunker struct {
	*table.MockChunker
	progress, emitted, total uint64
}

func (c *estimateChunker) Progress() (uint64, uint64, uint64) {
	return c.progress, c.emitted, c.total
}

func TestProgressEstimateUnitsAndBounds(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		progress, total, want uint64
	}{
		{"quarter", 250, 1000, 2500},
		{"overestimate", 1500, 1000, 10000},
		{"unknown total", 250, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunker := &estimateChunker{newTestChunker(4), tc.progress, 3, tc.total}
			c := newTestChecker(t, chunker, fastConfig(), nil)
			require.Equal(t, tc.want, c.Stats().ProgressBasisPoints)
		})
	}
}

func TestDeferredHotChunkDoesNotBlockLaterCleanPass(t *testing.T) {
	cfg := fastConfig()
	cfg.MaxHotAttempts = 3
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if attempt <= 3 {
				return int64(attempt), 0, 1000, nil
			}
			return 42, 42, 1000, nil
		})
	stop, _ := runUntil(t, c)
	t.Cleanup(func() { _ = stop() })
	select {
	case <-c.FirstCleanPass():
	case <-time.After(2 * time.Second):
		t.Fatalf("no clean pass after hot chunk settled: %+v", c.Stats())
	}
	require.GreaterOrEqual(t, c.Stats().PassesCompleted, uint64(2))
	require.Zero(t, c.Stats().HotChunksDeferredThisPass)
}

func TestHotChunkExactAttemptLimit(t *testing.T) {
	for _, limit := range []int{1, 2, 3, 5} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			cfg := fastConfig()
			cfg.MaxHotAttempts = limit
			cfg.minPassInterval = time.Hour
			var reads atomic.Int64
			c := newTestChecker(t, newTestChunker(1), cfg,
				func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
					return reads.Add(1), 0, 1000, nil
				})
			stop, _ := runUntil(t, c)
			t.Cleanup(func() { _ = stop() })
			require.Eventually(t, func() bool { return c.Stats().PassesCompleted == 1 }, 2*time.Second, time.Millisecond)
			require.Equal(t, int64(max(2, limit)), reads.Load())
			stats := c.Stats()
			require.Equal(t, uint64(1), stats.HotChunksDeferredThisPass)
			require.Equal(t, stats.MismatchesThisPass, stats.PassedSecondAttemptThisPass+stats.PassedUnder5AttemptsThisPass+stats.PassedUnder10AttemptsThisPass+stats.RecopiesThisPass+stats.HotChunksDeferredThisPass)
		})
	}
}

func TestLocklessAutoscaleConcurrency(t *testing.T) {
	old := csTick
	csTick = 2 * time.Millisecond
	defer func() { csTick = old }()
	cfg := fastConfig()
	cfg.Concurrency = 1
	cfg.Autoscale = AutoscaleConfig{Enabled: true, MaxThreads: 3}
	cfg.Throttler = &gradualStub{util: 0.1}
	entered := make(chan struct{}, 10)
	release := make(chan struct{})
	c := newTestChecker(t, newTestChunker(20), cfg, func(ctx context.Context, _ *table.Chunk, _ int) (int64, int64, uint64, error) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return 1, 1, 1, ctx.Err()
	})
	stop, _ := runUntil(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()
	for range 3 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("controller did not grow checksum concurrency")
		}
	}
	select {
	case <-entered:
		t.Fatal("exceeded checksum ceiling")
	case <-time.After(20 * time.Millisecond):
	}
}

// blockingLocklessLoad is a load throttler whose BlockWait never returns. It
// reports Utilization because the factory narrows a checker's throttler to the
// ones with a continuous load signal (loadOnlyThrottler), so a stub without one
// would be replaced by a Noop and never consulted.
type blockingLocklessLoad struct {
	throttler.Noop
	entered chan struct{}
}

var _ throttler.GradualThrottler = (*blockingLocklessLoad)(nil)

func (*blockingLocklessLoad) Utilization() float64 { return 0 }

func (b *blockingLocklessLoad) BlockWait(ctx context.Context) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
}

func TestLocklessThrottleCancellation(t *testing.T) {
	cfg := fastConfig()
	load := &blockingLocklessLoad{entered: make(chan struct{}, 1)}
	cfg.Throttler = load
	var reads atomic.Int64
	c := newTestChecker(t, newTestChunker(10), cfg, func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		reads.Add(1)
		return 1, 1, 1, nil
	})
	stop, _ := runUntil(t, c)
	select {
	case <-load.entered:
	case <-time.After(time.Second):
		t.Fatal("checker did not consult throttler")
	}
	require.ErrorIs(t, stop(), context.Canceled)
	require.Zero(t, reads.Load())
}

// The permit must cover the read, not only dispatch to a ceiling-sized pool.
func TestChecksumLimiterBoundsInFlightReads(t *testing.T) {
	old := csTick
	csTick = 2 * time.Millisecond
	defer func() { csTick = old }()
	cfg := fastConfig()
	cfg.Concurrency = 1
	cfg.Autoscale = AutoscaleConfig{Enabled: true, MaxThreads: 3}
	cfg.Throttler = &gradualStub{util: 1.5}
	entered := make(chan struct{}, 10)
	c := newTestChecker(t, newTestChunker(20), cfg, func(ctx context.Context, _ *table.Chunk, _ int) (int64, int64, uint64, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return 1, 1, 1, ctx.Err()
	})
	stop, _ := runUntil(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no chunk was read")
	}
	select {
	case <-entered:
		t.Fatal("second read started with limit 1")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestScanCompleteWithOutstandingRetry(t *testing.T) {
	cfg := fastConfig()
	cfg.RetryDelay = time.Hour
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
			return 1, 2, 100, nil
		})
	require.False(t, c.Stats().ScanComplete)
	stop, _ := runUntil(t, c)
	defer func() { _ = stop() }()
	require.Eventually(t, func() bool {
		s := c.Stats()
		return s.ScanComplete && s.RetryQueueDepth == 1 && s.InFlight == 0
	}, 5*time.Second, time.Millisecond)
	require.Zero(t, c.Stats().PassesCompleted)
	select {
	case <-c.FirstCleanPass():
		t.Fatal("finishing the scan with an unresolved range must not verify the pass")
	default:
	}
}

type blockedFailingScan struct {
	table.Chunker
	started chan struct{}
	release chan struct{}
}

func (c *blockedFailingScan) IsRead() bool { return false }
func (c *blockedFailingScan) Next() (*table.Chunk, error) {
	close(c.started)
	<-c.release
	return nil, errors.New("scan failed")
}

func TestScanCompleteResetsAndExcludesWalkerFailure(t *testing.T) {
	chunker := newTestChunker(1)
	c := newTestChecker(t, chunker, fastConfig(),
		func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
			return 1, 1, 100, nil
		})
	blocked := &blockedFailingScan{Chunker: chunker, started: make(chan struct{}), release: make(chan struct{})}
	c.chunker = blocked
	c.scanComplete.Store(true) // Completion from the preceding pass must reset.
	done := make(chan error, 1)
	// One attempt: the walker's failure is not retryable-in-this-test (the
	// stub can only fail once), and Run's retry loop would call it again.
	go func() { done <- c.RunUntilClean(t.Context()) }()
	<-blocked.started
	require.False(t, c.Stats().ScanComplete)
	close(blocked.release)
	require.ErrorContains(t, <-done, "scan failed")
	require.False(t, c.Stats().ScanComplete)
}

func TestLocklessNextPassSchedule(t *testing.T) {
	cfg := fastConfig()
	cfg.minPassInterval = time.Hour
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 7, 7, 100, nil
		})
	require.True(t, c.Stats().NextPassAt.IsZero())
	start := time.Now()
	stop, _ := runUntil(t, c)
	stop = sync.OnceValue(stop)
	t.Cleanup(func() { _ = stop() })
	require.Eventually(t, func() bool { return !c.Stats().NextPassAt.IsZero() }, time.Second, time.Millisecond)
	stats := c.Stats()
	require.Equal(t, uint64(1), stats.CurrentPass)
	require.Equal(t, uint64(1), stats.PassesCompleted)
	require.False(t, stats.FirstCleanPassAt.IsZero())
	require.WithinDuration(t, start.Add(time.Hour), stats.NextPassAt, time.Second)
	_ = stop()
	require.True(t, c.Stats().NextPassAt.IsZero())
}

func TestRunUntilClean(t *testing.T) {
	for _, mode := range []string{"clean", "hot", "divergent", "repaired"} {
		t.Run(mode, func(t *testing.T) {
			cfg := fastConfig()
			cfg.RetryDelay = time.Millisecond
			cfg.MaxHotAttempts = 2
			cfg.minPassInterval = time.Hour
			c := newTestChecker(t, newTestChunker(1), cfg,
				func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
					switch mode {
					case "clean":
						return 1, 1, 10, nil
					case "hot":
						return int64(attempt), 0, 10, nil
					default:
						return 1, 0, 10, nil
					}
				})
			if mode == "repaired" {
				c.recopier = &fakeRecopier{}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var err error
			if mode == "hot" || mode == "repaired" {
				done := make(chan error, 1)
				go func() { done <- c.RunUntilClean(ctx) }()
				require.Eventually(t, func() bool { return c.Stats().PassesCompleted == 1 }, 2*time.Second, time.Millisecond)
				select {
				case early := <-done:
					t.Fatalf("unverified pass returned early: %v", early)
				default:
				}
				cancel()
				err = <-done
			} else {
				err = c.RunUntilClean(ctx)
			}
			switch mode {
			case "clean":
				require.NoError(t, err)
				require.Equal(t, uint64(1), c.Stats().PassesCompleted)
				require.False(t, c.Stats().FirstCleanPassAt.IsZero())
			case "divergent":
				require.ErrorIs(t, err, ErrPermanentDivergence)
			default:
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, uint64(1), c.Stats().PassesCompleted)
				require.True(t, c.Stats().FirstCleanPassAt.IsZero(), "a completed pass with deferred or repaired chunks cannot authorize cutover")
			}
		})
	}
}

// MaxPasses bounds RunUntilClean. Without it a range that never converges keeps
// the caller in a full-table re-walk loop with no error and no end, which reads
// to an operator as a migration that has simply stopped making progress.
//
// The chunk here is permanently hot: its source CRC changes on every read, so
// it is deferred at the end of every pass and no pass is ever clean.
func TestRunUntilCleanHonoursMaxPasses(t *testing.T) {
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.minPassInterval = time.Millisecond
	cfg.MaxHotAttempts = 2
	cfg.MaxPasses = 3
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return int64(attempt), 0, 10, nil
		})

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := c.RunUntilClean(ctx)

	require.ErrorIs(t, err, ErrVerificationUnresolved)
	require.NotErrorIs(t, err, ErrPermanentDivergence,
		"nothing is proven about an unresolved range; that is a different verdict from divergence")
	require.NotErrorIs(t, err, ErrDifferencesExhausted,
		"no pass found a difference, so a retry is not known to fail the same way")
	require.NoError(t, ctx.Err(), "it must terminate on the pass budget, not on the deadline")
	require.Equal(t, uint64(3), c.Stats().PassesCompleted, "exactly MaxPasses passes run")
	require.True(t, c.Stats().FirstCleanPassAt.IsZero())
}

// stallableFeed is a MockSource that can stop flushing: while stalled, Flush
// returns without flushing and the flush count does not move, which is how a
// feed that has stopped flushing looks to the checker. The checker requests
// flushes itself, so a plain MockSource can never look stalled.
type stallableFeed struct {
	*change.MockSource
	stalled atomic.Bool
	calls   atomic.Int64 // every Flush call, stalled or not
}

func (f *stallableFeed) Flush(ctx context.Context) error {
	f.calls.Add(1)
	if f.stalled.Load() {
		return nil
	}
	return f.MockSource.Flush(ctx)
}

// A drain request made while another drain is running is declined, so the
// dispatcher knows to ask again: the running drain may have started before
// the waiting retry was gated and cannot release it.
func TestFeedFlusherDeclinesWhileDraining(t *testing.T) {
	release := make(chan struct{})
	feed := &change.MockSource{FlushFn: func(ctx context.Context) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}}
	c := newTestChecker(t, newTestChunker(1), fastConfig(), nil)
	c.feeds = []change.Source{feed}
	f := newFeedFlusher(t.Context(), c)
	defer f.close()

	require.True(t, f.request(), "an idle flusher starts a drain")
	require.False(t, f.request(), "a second request while draining is declined")
	close(release)
	require.Eventually(t, f.request, 5*time.Second, time.Millisecond,
		"a request after the drain finished starts a new one")
}

// The checker requests a flush once per gated retry, not on every poll: a
// flush that returns without completing (a failing or stalled feed) must not
// be re-requested four times a second until RetryFlushWait expires.
func TestGatedRetryRequestsOneFlush(t *testing.T) {
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.RetryFlushWait = time.Hour
	c := newTestChecker(t, newTestChunker(1), cfg, func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		return 1, 2, 1, nil // the target never matches
	})
	feed := &stallableFeed{MockSource: &change.MockSource{}}
	feed.stalled.Store(true)
	c.feeds = []change.Source{feed}

	stop, _ := runUntil(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()
	require.Eventually(t, func() bool { return feed.calls.Load() == 1 }, 5*time.Second, time.Millisecond,
		"the gated retry requests a flush")
	time.Sleep(4 * retryFlushPoll)
	require.Equal(t, int64(1), feed.calls.Load(), "the same gate does not request a flush again")
	require.Zero(t, c.Stats().PassesCompleted, "the retry is still waiting on the flush")
}

// A retry waits for the change feed to flush, because until then the target
// cannot have moved. The chunk here is hot and the target shows the source as
// of the last flush — the shape of a feed that applies every
// DefaultFlushInterval. Retried on RetryDelay alone, every re-read would see
// the same stale target, spend the MaxHotAttempts budget on it, and defer the
// chunk; gated on the flush, the one retry passes. The checker requests that
// flush itself rather than waiting for the periodic one.
func TestRetryWaitsForFeedFlush(t *testing.T) {
	var (
		mu      sync.Mutex
		reads   int
		lastSrc int64
		tgt     int64 // the source as of the last flush
	)
	feed := &stallableFeed{MockSource: &change.MockSource{FlushFn: func(context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		tgt = lastSrc
		return nil
	}}}
	readCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return reads
	}
	newChecker := func(t *testing.T, flushWait time.Duration) *LocklessChecker {
		cfg := fastConfig()
		cfg.RetryDelay = time.Millisecond
		cfg.RetryFlushWait = flushWait
		cfg.MaxHotAttempts = 2
		cfg.MaxPasses = 1
		c := newTestChecker(t, newTestChunker(1), cfg,
			func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
				mu.Lock()
				defer mu.Unlock()
				reads++
				lastSrc = int64(reads * 10) // the source moves on every read
				return lastSrc, tgt, 10, nil
			})
		c.feeds = []change.Source{feed}
		return c
	}

	t.Run("gated until a flush", func(t *testing.T) {
		feed.stalled.Store(true)
		c := newChecker(t, time.Minute)
		errCh := make(chan error, 1)
		go func() { errCh <- c.RunUntilClean(t.Context()) }()

		require.Eventually(t, func() bool { return readCount() == 1 }, 5*time.Second, time.Millisecond)
		time.Sleep(300 * time.Millisecond) // 300 RetryDelays
		require.Equal(t, 1, readCount(), "no retry before the feed has flushed")

		// The checker's one request for this gate went to the stalled feed;
		// the next flush (the periodic one, here) releases the retry.
		feed.stalled.Store(false)
		require.NoError(t, feed.Flush(t.Context()))
		select {
		case err := <-errCh:
			require.NoError(t, err, "the first retry after the flush sees the target caught up")
		case <-time.After(5 * time.Second):
			t.Fatal("retry was not released by the flush")
		}
		require.Equal(t, 2, readCount())
	})

	t.Run("a waiting retry requests the flush", func(t *testing.T) {
		mu.Lock()
		reads, lastSrc, tgt = 0, 0, 0
		mu.Unlock()
		feed.stalled.Store(false)
		before := feed.Flushes()
		c := newChecker(t, time.Minute)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, c.RunUntilClean(ctx),
			"nothing else flushes this feed: the checker's own request releases the retry")
		require.Equal(t, 2, readCount())
		require.Equal(t, before+1, feed.Flushes())
	})

	t.Run("deadline releases a feed that never flushes", func(t *testing.T) {
		mu.Lock()
		reads, lastSrc, tgt = 0, 0, 0
		mu.Unlock()
		feed.stalled.Store(true)
		c := newChecker(t, 20*time.Millisecond)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.ErrorIs(t, c.RunUntilClean(ctx), ErrVerificationUnresolved,
			"without a flush the target never catches up; the chunk is deferred, not stuck")
		require.NoError(t, ctx.Err())
		require.Equal(t, 2, readCount(), "the retry ran once the flush wait expired")
	})
}

// MaxPasses does not apply to continuous verification, which is unbounded by
// design: Run keeps passing until its caller cancels it.
func TestRunIgnoresMaxPasses(t *testing.T) {
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.minPassInterval = time.Millisecond
	cfg.MaxHotAttempts = 2
	cfg.MaxPasses = 2
	c := newTestChecker(t, newTestChunker(1), cfg,
		func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return int64(attempt), 0, 10, nil
		})
	stop, _ := runUntil(t, c)
	require.Eventually(t, func() bool { return c.Stats().PassesCompleted > 4 }, 5*time.Second, time.Millisecond,
		"continuous passes must not stop at MaxPasses")
	require.ErrorIs(t, stop(), context.Canceled)
}

// watermarkChunker models the part of the real chunker's watermark bookkeeping
// that matters here: the low watermark exists only once a chunk has been fed
// back, and Reset() clears it because the next walk starts at the table again.
type watermarkChunker struct {
	*table.MockChunker
	mu   sync.Mutex
	done map[*table.Chunk]bool
}

func newWatermarkChunker(n int) *watermarkChunker {
	return &watermarkChunker{MockChunker: newTestChunker(n), done: map[*table.Chunk]bool{}}
}

func (c *watermarkChunker) Feedback(chunk *table.Chunk, d time.Duration, rows uint64) {
	c.mu.Lock()
	c.done[chunk] = true
	c.mu.Unlock()
	c.MockChunker.Feedback(chunk, d, rows)
}

// GetLowWatermark reports the contiguous fed-back prefix, like the real
// tracker: a gap anywhere below a chunk keeps that chunk out of the answer.
func (c *watermarkChunker) GetLowWatermark() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	wm := ""
	for _, chunk := range c.Chunks() {
		if !c.done[chunk] {
			break
		}
		wm = chunk.String()
	}
	if wm == "" {
		return "", errors.New("no watermark available")
	}
	return wm, nil
}

func (c *watermarkChunker) Reset() error {
	c.mu.Lock()
	c.done = map[*table.Chunk]bool{}
	c.mu.Unlock()
	return c.MockChunker.Reset()
}

// A chunk that diverges again after every repair is a divergence the repairs
// cannot close (a lossy ALTER), so the pass budget's error also carries
// ErrDifferencesExhausted. One repairing pass is not enough to say so: the
// repair may have closed it.
func TestRunUntilCleanRepeatedRepairsAreDifferencesExhausted(t *testing.T) {
	for _, tc := range []struct {
		maxPasses int
		exhausted bool
	}{{1, false}, {3, true}} {
		t.Run(fmt.Sprintf("max_passes=%d", tc.maxPasses), func(t *testing.T) {
			cfg := fastConfig()
			cfg.Concurrency = 1
			cfg.minPassInterval = time.Millisecond
			cfg.MaxPasses = tc.maxPasses
			chunker := newWatermarkChunker(3)
			recopier := &fakeRecopier{}
			bad := chunker.Chunks()[0]
			c := newTestChecker(t, chunker, cfg,
				func(_ context.Context, chunk *table.Chunk, _ int) (int64, int64, uint64, error) {
					if chunk == bad {
						return 1, 2, 10, nil // the repair never closes it
					}
					return 1, 1, 10, nil
				})
			c.recopier = recopier

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			err := c.RunUntilClean(ctx)
			require.ErrorIs(t, err, ErrVerificationUnresolved)
			if tc.exhausted {
				require.ErrorIs(t, err, ErrDifferencesExhausted)
				require.ErrorContains(t, err, differencesExhaustedGuidance, "the operator is told what to check")
			} else {
				require.NotErrorIs(t, err, ErrDifferencesExhausted)
			}
			require.Equal(t, tc.maxPasses, recopier.callCount(), "one repair per pass")
		})
	}
}

// Stats is how a caller outside the package reads the confirmed count, so a
// confirmed divergence must surface there, not only in the unexported counter.
func TestLocklessStatsReportConfirmedDifferences(t *testing.T) {
	c := newTestChecker(t, newTestChunker(1), fastConfig(), func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		return 100, 99, 1000, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.ErrorIs(t, c.Run(ctx), ErrPermanentDivergence)
	require.Equal(t, uint64(1), c.Stats().ConfirmedDifferences)
}

func TestRetireUnresolvedWalkedChunks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result workResult
		depth  int
	}{
		{"split parent", workResult{children: []*table.Chunk{{}, {}}}, 0},
		{"deferred hot", workResult{deferHot: true}, 0},
		{"permanent divergence", workResult{permanent: true}, 0},
		{"deferred split child", workResult{deferHot: true}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunker := newWatermarkChunker(1)
			c := newTestChecker(t, chunker, fastConfig(), nil)
			chunk := chunker.Chunks()[0]
			tc.result.item = &workItem{chunk: chunk, splitDepth: tc.depth}
			err := c.handleResult(&tc.result, func(*retryEntry) {})
			if tc.result.permanent {
				require.ErrorIs(t, err, ErrPermanentDivergence)
			} else {
				require.NoError(t, err)
			}
			require.Empty(t, chunker.GetFeedbackCalls())
			if tc.depth == 0 {
				require.Equal(t, []*table.Chunk{chunk}, chunker.GetRetiredChunks())
			} else {
				require.Empty(t, chunker.GetRetiredChunks())
			}
		})
	}
}

// A chunk the checker repaired is not verified evidence. The repair happened
// after the read that condemned it, so nothing has compared source and target
// since; publishing it would let a resume skip a range no one has checked.
func TestRepairedChunkIsNotResumeEvidence(t *testing.T) {
	cfg := fastConfig()
	cfg.Concurrency = 1
	cfg.minPassInterval = time.Millisecond
	cfg.MaxPasses = 1 // stop after the pass that repairs
	chunker := newWatermarkChunker(3)
	recopier := &fakeRecopier{}
	bad := chunker.Chunks()[0]
	c := newTestChecker(t, chunker, cfg,
		func(_ context.Context, chunk *table.Chunk, _ int) (int64, int64, uint64, error) {
			if chunk == bad {
				return 1, 2, 10, nil // diverged: repaired, never re-read this pass
			}
			return 1, 1, 10, nil
		})
	c.recopier = recopier

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.ErrorIs(t, c.RunUntilClean(ctx), ErrVerificationUnresolved)

	require.Equal(t, 1, recopier.callCount())
	require.Len(t, chunker.GetFeedbackCalls(), 2, "the two clean chunks resolved; the repaired one did not")
	for _, fb := range chunker.GetFeedbackCalls() {
		require.NotSame(t, bad, fb.Chunk)
	}
	require.Equal(t, []*table.Chunk{bad}, chunker.GetRetiredChunks(), "the repaired chunk must be retired without advancing the watermark")
	wm, err := c.ResumeWatermark()
	require.NoError(t, err)
	require.Empty(t, wm, "the repaired chunk is the first, so no prefix is verified")
}

// Resume evidence describes the walk in progress, and nothing else. A second
// pass re-walks from the start of the table, so it resets the watermark rather
// than carrying the first pass's answer forward.
//
// Carrying it forward would be unsound: the only way a re-walk fails to
// re-verify a prefix it already verified is that the prefix stopped being
// equal, which is exactly when a resume must not skip it.
//
// The watermark is polled during pass 1 the way the migration runner polls it
// for checkpointing — an implementation that caches what it last reported has
// to be asked at least once before the cache can go stale.
func TestResumeWatermarkTracksCurrentWalkOnly(t *testing.T) {
	cfg := fastConfig()
	cfg.Concurrency = 1
	cfg.RetryDelay = time.Millisecond
	cfg.minPassInterval = time.Millisecond
	cfg.MaxHotAttempts = 2
	chunker := newWatermarkChunker(3)
	// The first two chunks verify; the last is permanently hot, so it is
	// deferred and no pass is ever clean.
	hot := chunker.Chunks()[2]
	// Two gates hold the walk still at the two points the test inspects it, so
	// neither observation depends on winning a race with the pass loop:
	// holdPass1 keeps pass 1 from ending, and holdPass2 keeps pass 2 from
	// re-verifying anything.
	holdPass1, holdPass2 := make(chan struct{}), make(chan struct{})
	wait := func(ctx context.Context, gate chan struct{}) error {
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			switch {
			case chunk == hot && attempt == 1:
				if err := wait(ctx, holdPass1); err != nil {
					return 0, 0, 0, err
				}
			case chunk == chunker.Chunks()[0] && attempt == 2:
				if err := wait(ctx, holdPass2); err != nil {
					return 0, 0, 0, err
				}
			}
			if chunk == hot {
				return int64(attempt), 0, 10, nil
			}
			return 1, 1, 10, nil
		})

	// The finite contract is what publishes resume evidence, so drive that.
	// The hot chunk keeps it from ever converging, which is what gives this
	// test a pass 2 to look at.
	stop, _ := runUntilClean(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()

	// Pass 1 publishes the prefix its two clean chunks cover. It cannot end
	// while the hot chunk is held, so this is an observation of pass 1.
	require.Eventually(t, func() bool {
		wm, err := c.ResumeWatermark()
		return err == nil && wm != ""
	}, 30*time.Second, time.Millisecond, "the verified prefix must be published")
	close(holdPass1)

	// Pass 1 ends without converging, so the checker resets the chunker and
	// re-walks. holdPass2 keeps the re-walk on its first chunk, so the state
	// below is examined at rest.
	require.Eventually(t, func() bool {
		return chunker.ResetCount() > 0
	}, 30*time.Second, time.Millisecond, "the pass must end and re-walk")

	require.GreaterOrEqual(t, len(chunker.GetFeedbackCalls()), 2,
		"pass 1 verified a prefix, so there is an answer available to carry forward")
	wm, err := c.ResumeWatermark()
	require.NoError(t, err)
	require.Empty(t, wm, "a new pass must not republish the previous walk's evidence")

	// Releasing the re-walk republishes the prefix on its own evidence, which
	// is what makes the assertion above a real constraint rather than a stub
	// that can never produce a watermark.
	close(holdPass2)
	require.Eventually(t, func() bool {
		wm, err := c.ResumeWatermark()
		return err == nil && wm != ""
	}, 30*time.Second, time.Millisecond, "the re-walk publishes its own verified prefix")
}

// TestPassWatermarkInContinuousMode: continuous verification publishes no
// ResumeWatermark, because a finite run must not resume from it, but
// PassWatermark still reports the verified prefix of the pass in progress, so
// a caller can resume continuous verification from it.
func TestPassWatermarkInContinuousMode(t *testing.T) {
	cfg := fastConfig()
	cfg.Concurrency = 1
	chunker := newWatermarkChunker(3)
	// The last chunk is held, so the pass stays in progress with the first
	// two verified.
	hold := make(chan struct{})
	last := chunker.Chunks()[2]
	c := newTestChecker(t, chunker, cfg,
		func(ctx context.Context, chunk *table.Chunk, _ int) (int64, int64, uint64, error) {
			if chunk == last {
				select {
				case <-hold:
				case <-ctx.Done():
					return 0, 0, 0, ctx.Err()
				}
			}
			return 1, 1, 10, nil
		})
	require.Empty(t, c.PassWatermark(), "nothing is verified before the pass starts")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.RunContinuous(ctx) }()
	defer func() {
		cancel()
		close(hold)
		require.NoError(t, <-done, "cancellation ends continuous verification cleanly")
	}()

	require.Eventually(t, func() bool {
		return c.PassWatermark() != ""
	}, 30*time.Second, time.Millisecond, "the verified prefix of a continuous pass must be reported")
	wm, err := c.ResumeWatermark()
	require.NoError(t, err)
	require.Empty(t, wm, "a finite run must not resume from a continuous pass")
}

// TestPassSummaryResumed: only the first pass of a checker opened at a
// checkpointed watermark is marked Resumed. A later pass of the same run, and
// the first pass of a later run, reset the chunker and start at the
// beginning.
func TestPassSummaryResumed(t *testing.T) {
	clean := func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) { return 1, 1, 10, nil }
	lastPass := func(c *LocklessChecker) *PassSummary { return c.Stats().LastPass }

	t.Run("no watermark", func(t *testing.T) {
		c := newTestChecker(t, newTestChunker(2), fastConfig(), clean)
		require.NoError(t, c.Run(t.Context()))
		require.False(t, lastPass(c).Resumed)
	})

	t.Run("a later run starts at the beginning", func(t *testing.T) {
		cfg := fastConfig()
		cfg.Watermark = "checkpointed"
		c := newTestChecker(t, newTestChunker(2), cfg, clean)
		require.NoError(t, c.Run(t.Context()))
		require.True(t, lastPass(c).Resumed, "the first pass started at the watermark")

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.RunContinuous(ctx) }()
		require.Eventually(t, func() bool {
			p := lastPass(c)
			return p != nil && p.Continuous
		}, 30*time.Second, time.Millisecond)
		cancel()
		require.NoError(t, <-done)
		require.False(t, lastPass(c).Resumed, "RunContinuous after Run resets the chunker")
	})

	t.Run("the clean pass after a resumed unclean one", func(t *testing.T) {
		cfg := fastConfig()
		cfg.Concurrency = 1
		cfg.RetryDelay = time.Millisecond
		cfg.MaxHotAttempts = 2
		cfg.Watermark = "checkpointed"
		chunker := newTestChunker(2)
		hot := chunker.Chunks()[0]
		// The first chunk changes under every read of the first pass, so it
		// is deferred and that pass is not clean. The second pass is.
		var c *LocklessChecker
		c = newTestChecker(t, chunker, cfg,
			func(_ context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
				if chunk == hot && c.currentPass.Load() == 1 {
					return int64(attempt), 0, 10, nil
				}
				return 1, 1, 10, nil
			})
		require.NoError(t, c.Run(t.Context()))
		stats := c.Stats()
		require.Equal(t, uint64(2), stats.PassesCompleted)
		require.Equal(t, uint64(2), stats.LastCleanPass.Pass)
		require.False(t, stats.LastCleanPass.Resumed, "the pass after the resumed one started at the beginning")
	})

	t.Run("a later pass starts at the beginning", func(t *testing.T) {
		cfg := fastConfig()
		cfg.Concurrency = 1
		cfg.Watermark = "checkpointed"
		// Two chunks a pass, so the third read is the second pass's first.
		// It is held until the first pass has been inspected.
		var reads atomic.Int64
		hold := make(chan struct{})
		c := newTestChecker(t, newTestChunker(2), cfg,
			func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
				if reads.Add(1) == 3 {
					select {
					case <-hold:
					case <-ctx.Done():
						return 0, 0, 0, ctx.Err()
					}
				}
				return 1, 1, 10, nil
			})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.RunContinuous(ctx) }()
		require.Eventually(t, func() bool {
			p := lastPass(c)
			return p != nil && p.Sequence == 1
		}, 30*time.Second, time.Millisecond)
		require.True(t, lastPass(c).Resumed, "the first pass started at the watermark")
		close(hold)
		require.Eventually(t, func() bool {
			p := lastPass(c)
			return p != nil && p.Sequence >= 2
		}, 30*time.Second, time.Millisecond)
		cancel()
		require.NoError(t, <-done)
		require.False(t, lastPass(c).Resumed, "the next pass reset the chunker")
	})
}

func TestHotSnapshotAdmission(t *testing.T) {
	for _, tc := range []struct {
		name           string
		source, target uint64
		depth, changes int
		want           bool
	}{
		{"source oversized", 129, 1, 1, 0, false},
		{"target oversized", 1, 129, 1, 0, false},
		{"first root retry", 1, 1, 0, 0, false},
		{"proven hot root", 128, 128, 0, 1, true},
		{"small descendant", 128, 128, 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			c := &LocklessChecker{}
			c.snapshotChunk = func(context.Context, *table.Chunk) (*hotSnapshot, error) {
				called = true
				return nil, nil // capture declined; admission is what this test checks
			}
			result := &workResult{item: &workItem{splitDepth: tc.depth, consecutiveSrcChanged: tc.changes}, newSrc: chunkSig{count: tc.source}, newTgt: chunkSig{count: tc.target}}
			require.False(t, c.tryHotSnapshot(t.Context(), result))
			require.Equal(t, tc.want, called)
		})
	}
}

// failingWalk fails the walk for the first failPasses passes and then walks
// normally, which is the shape of a transient infrastructure failure: nothing
// has been proven about the data, and the condition is plausibly gone by the
// next attempt.
type failingWalk struct {
	*table.MockChunker
	failPasses int
	failures   atomic.Int64
}

var errTransientWalk = errors.New("transient walk failure")

func (c *failingWalk) Next() (*table.Chunk, error) {
	if c.failing() {
		c.failures.Add(1)
		return nil, errTransientWalk
	}
	return c.MockChunker.Next()
}

// IsRead reports the table as unread while there is still a failure to inject,
// so the dispatcher actually asks for a chunk. An empty mock chunker is read
// from the outset, which would skip Next entirely.
func (c *failingWalk) IsRead() bool {
	if c.failing() {
		return false
	}
	return c.MockChunker.IsRead()
}

func (c *failingWalk) failing() bool { return int(c.failures.Load()) < c.failPasses }

// A transient failure costs an attempt, not the migration: a checksum is the
// last thing standing between a migration and a cut-over, so a pool of
// connections killed mid-pass must not fail the whole thing.
func TestFiniteLocklessRetriesTransientFailures(t *testing.T) {
	maxRetries := NewCheckerDefaultConfig().MaxRetries
	require.Greater(t, maxRetries, 1, "this test needs a budget of more than one attempt to mean anything")
	newChecker := func(t *testing.T, chunker table.Chunker) Checker {
		t.Helper()
		cfg := NewCheckerDefaultConfig()
		cfg.noRepair = true
		cfg.RetryDelay = time.Millisecond
		checker, err := NewChecker([]*sql.DB{{}}, chunker, []change.Source{&change.MockSource{}}, cfg)
		require.NoError(t, err)
		return checker
	}

	t.Run("recovers within the budget", func(t *testing.T) {
		// Two attempts are spent on the failure, the third walks cleanly.
		chunker := &failingWalk{MockChunker: newTestChunker(0), failPasses: maxRetries - 1}
		require.NoError(t, newChecker(t, chunker).Run(t.Context()))
		require.Equal(t, int64(maxRetries-1), chunker.failures.Load())
	})

	t.Run("gives up at the budget", func(t *testing.T) {
		// A failure that outlasts the budget is reported as exhausted attempts,
		// wrapping the last one so it is the error an operator triages. It must
		// not be mistaken for a verdict about the data.
		chunker := &failingWalk{MockChunker: newTestChunker(0), failPasses: maxRetries + 1}
		err := newChecker(t, chunker).Run(t.Context())
		require.ErrorIs(t, err, ErrAttemptsExhausted)
		require.ErrorIs(t, err, errTransientWalk)
		require.NotErrorIs(t, err, ErrPermanentDivergence)
		require.NotErrorIs(t, err, ErrVerificationUnresolved)
		require.Equal(t, int64(maxRetries), chunker.failures.Load(),
			"exactly MaxRetries attempts, no more and no fewer")
	})
}

// partialProgressChunker reports fewer verified rows than the table holds, the
// way the real one does for a pass that repaired or deferred a range: those
// chunks are never fed back, so they never advance the count.
type partialProgressChunker struct {
	*table.MockChunker
	verified, total uint64
}

func (c *partialProgressChunker) Progress() (uint64, uint64, uint64) {
	return c.verified, c.verified, c.total
}

// A clean pass verified every row, including the ranges an earlier pass
// repaired or deferred and so never fed back. Reporting the feedback count
// after one would leave a finished checksum reading as permanently incomplete.
func TestFiniteLocklessReportsFullProgressAfterCleanPass(t *testing.T) {
	chunker := &partialProgressChunker{MockChunker: newTestChunker(0), verified: 3, total: 10}
	cfg := NewCheckerDefaultConfig()
	cfg.noRepair = true
	cfg.RetryDelay = time.Millisecond
	checker, err := NewChecker([]*sql.DB{{}}, chunker, []change.Source{&change.MockSource{}}, cfg)
	require.NoError(t, err)

	require.Equal(t, status.ChecksumProgress{RowsChecked: 3, RowsTotal: 10}, checker.GetProgress())
	require.NoError(t, checker.Run(t.Context()))
	require.Equal(t, status.ChecksumProgress{RowsChecked: 10, RowsTotal: 10}, checker.GetProgress())
}

// Every source's feed is drained before a stable mismatch is believed. A target
// that is only behind on the second source's changes is lagging, not diverged.
func TestLocklessDrainsEveryFeedBeforeADivergenceVerdict(t *testing.T) {
	var caughtUp atomic.Bool
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	c := newTestChecker(t, newTestChunker(1), cfg, func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		if caughtUp.Load() {
			return 1, 1, 1, nil
		}
		return 1, 2, 1, nil // the source is steady; the target is behind
	})
	lagging := &change.MockSource{FlushFn: func(context.Context) error {
		caughtUp.Store(true)
		return nil
	}}
	c.feeds = []change.Source{&change.MockSource{}, lagging}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, c.RunUntilClean(ctx), "draining only the first feed judges the second feed's lag as divergence")
}

// A target that is one read behind and then catches up is apply lag, not
// divergence. DifferencesFound counts it (it is a first-read mismatch), but
// confirmedDifferences must not.
func TestLocklessLagThatReconcilesIsNotAConfirmedDifference(t *testing.T) {
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	c := newTestChecker(t, newTestChunker(1), cfg, func(_ context.Context, _ *table.Chunk, attempt int) (int64, int64, uint64, error) {
		if attempt == 1 {
			return 1, 2, 1, nil // target not yet caught up
		}
		return 1, 1, 1, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, c.RunUntilClean(ctx))
	require.Equal(t, uint64(1), c.DifferencesFound(), "the first-read mismatch is still observed")
	require.Zero(t, c.confirmedDifferences.Load(), "a mismatch that reconciled on retry is lag, not a difference")
}

// A stable divergence is confirmed before it is repaired, and stays confirmed
// across later clean passes: the counter is a lifetime total.
func TestLocklessConfirmedDifferencesCountedBeforeRepairAndKept(t *testing.T) {
	var recopied atomic.Bool
	var confirmedAtRepair atomic.Uint64
	var c *LocklessChecker
	recopier := &fakeRecopier{recopyFn: func(context.Context, *table.Chunk) error {
		confirmedAtRepair.Store(c.confirmedDifferences.Load())
		recopied.Store(true)
		return nil
	}}
	c = newTestChecker(t, newTestChunker(1), fastConfig(), func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		if recopied.Load() {
			return 42, 42, 1000, nil
		}
		return 100, 99, 1000, nil // stable: src is always 100
	})
	c.recopier = recopier

	// Run repairs, then returns on the clean pass that re-verifies the repair.
	require.NoError(t, c.Run(t.Context()))
	require.Equal(t, uint64(1), confirmedAtRepair.Load(), "counted before the repair starts")
	require.Equal(t, uint64(1), c.confirmedDifferences.Load())

	// Later clean passes — here, continuous ones — must not clear it.
	stop, _ := runUntil(t, c)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		assert.GreaterOrEqual(collect, c.Stats().PassesCompleted, uint64(2))
	}, 5*time.Second, 10*time.Millisecond)
	err := stop()
	require.True(t, errors.Is(err, context.Canceled) || err == nil)
	require.Equal(t, uint64(1), c.confirmedDifferences.Load(), "later clean passes must not clear it")
}

// Without a recopier the confirmed divergence is reported, and counted.
func TestLocklessPermanentDivergenceIsConfirmed(t *testing.T) {
	c := newTestChecker(t, newTestChunker(1), fastConfig(), func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		return 100, 99, 1000, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.ErrorIs(t, c.Run(ctx), ErrPermanentDivergence)
	require.Equal(t, uint64(1), c.confirmedDifferences.Load())
}

// The backlog signal over several feeds sums their residuals and reports the
// least-advanced flush counter, so a residual is only compared once every feed
// has flushed again. The last feed here has flushed the most, so taking its
// counter would claim a round of flushes the first feed has not done.
func TestLocklessFlushResidualAcrossFeeds(t *testing.T) {
	first := &change.MockSource{Residual: 3}
	last := &change.MockSource{Residual: 5}
	require.NoError(t, first.Flush(t.Context()))
	for range 3 {
		require.NoError(t, last.Flush(t.Context()))
	}
	c := newTestChecker(t, newTestChunker(1), fastConfig(), nil)
	c.feeds = []change.Source{first, last}
	residual, flushes := c.flushResidual()
	require.Equal(t, 8, residual)
	require.Equal(t, 1, flushes, "the least-advanced feed's flush count")
}

// A run that owns the feeds' periodic flush starts and stops it on every feed,
// not only the first: each source's changes accumulate on its own feed.
func TestLocklessPeriodicFlushOnEveryFeed(t *testing.T) {
	c := newTestChecker(t, newTestChunker(1), fastConfig(), func(context.Context, *table.Chunk, int) (int64, int64, uint64, error) {
		return 1, 1, 1, nil
	})
	c.ownsFeedFlush = true
	feeds := []*change.MockSource{{}, {}}
	c.feeds = []change.Source{feeds[0], feeds[1]}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, c.RunUntilClean(ctx))
	for i, feed := range feeds {
		require.Equal(t, 1, feed.PeriodicFlushStarts(), "feed %d", i)
		require.Equal(t, 1, feed.PeriodicFlushStops(), "feed %d", i)
	}
}

// Two feeds whose flush counters have drifted apart (a forced drain re-flushes
// a busy feed several times). A retry queued now must wait until every feed has
// flushed since, so a flush of the idle feed alone must not release it.
func TestRetryGateNeedsEveryFeedToFlush(t *testing.T) {
	busy, idle := &change.MockSource{}, &change.MockSource{}
	for range 3 {
		require.NoError(t, busy.Flush(t.Context()))
	}
	c := newTestChecker(t, newTestChunker(1), fastConfig(), nil)
	c.feeds = []change.Source{busy, idle}
	c.cfg.RetryFlushWait = time.Hour

	e := &retryEntry{notBefore: time.Now().Add(-time.Second)}
	c.gateOnFlush(e)
	due, _ := c.retryDue(e, time.Now())
	require.False(t, due, "nothing has flushed yet")

	require.NoError(t, idle.Flush(t.Context()))
	due, _ = c.retryDue(e, time.Now())
	require.False(t, due, "the busy feed has not flushed since the retry was queued")

	require.NoError(t, busy.Flush(t.Context()))
	due, _ = c.retryDue(e, time.Now())
	require.True(t, due, "every feed has now flushed")
}

// The children of a split hot range are first reads, so they must not wait for
// the change feed. Here the feed flushes while the parent is being retried and
// stops for good once the range splits: the children still verify at once.
func TestSplitChildrenAreNotGatedOnAFlush(t *testing.T) {
	chunker := newTestChunker(1)
	parent := chunker.Chunks()[0]
	children := []*table.Chunk{newTestChunk(0, 500), newTestChunk(500, 501), newTestChunk(501, 1000)}
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.RetryFlushWait = time.Hour
	cfg.minPassInterval = time.Hour
	cfg.MaxHotAttempts = 4
	c := newTestChecker(t, chunker, cfg, func(_ context.Context, ch *table.Chunk, attempt int) (int64, int64, uint64, error) {
		if ch == parent {
			return int64(attempt * 100), -1, 10, nil
		}
		return 700, 700, 1, nil
	})
	feed := &change.MockSource{}
	c.feeds = []change.Source{feed}

	var mu sync.Mutex
	split := false
	c.splitChunk = func(context.Context, *table.Chunk, uint64) ([]*table.Chunk, error) {
		mu.Lock()
		defer mu.Unlock()
		split = true
		return children, nil
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
			mu.Lock()
			if !split {
				assert.NoError(t, feed.Flush(context.Background()))
			}
			mu.Unlock()
		}
	}()

	stop, _ := runUntil(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()
	require.Eventually(t, func() bool { return c.Stats().PassesCompleted == 1 }, 5*time.Second, time.Millisecond,
		"split children waited for a flush")
	require.Equal(t, uint64(3), c.Stats().ChunksPassedThisPass)
}

// Split children go ahead of retries already waiting on a flush. The dispatcher
// only looks at the head of the queue, so a child queued behind a gated retry
// would wait for that retry's flush (or its RetryFlushWait cap) before its own
// first read. Here another chunk's retry is gated for good when the range
// splits — the feed never flushes again — and the children must still be read.
func TestSplitChildrenGoAheadOfGatedRetries(t *testing.T) {
	chunker := newTestChunker(2)
	hot, lagging := chunker.Chunks()[0], chunker.Chunks()[1]
	children := []*table.Chunk{newTestChunk(0, 500), newTestChunk(500, 501), newTestChunk(501, 1000)}
	cfg := fastConfig()
	cfg.RetryDelay = time.Millisecond
	cfg.RetryFlushWait = time.Hour
	cfg.minPassInterval = time.Hour
	cfg.MaxHotAttempts = 4

	var (
		mu          sync.Mutex
		split       bool
		childReads  int
		releaseLag  = make(chan struct{})
		releaseOnce sync.Once
	)
	c := newTestChecker(t, chunker, cfg, func(ctx context.Context, ch *table.Chunk, attempt int) (int64, int64, uint64, error) {
		switch ch {
		case hot:
			return int64(attempt * 100), -1, 10, nil // the source never stops moving
		case lagging:
			// Held until the feed has stopped flushing, then behind: its retry
			// is gated on a flush that never comes.
			select {
			case <-releaseLag:
			case <-ctx.Done():
				return 0, 0, 0, ctx.Err()
			}
			return 1, 2, 1, nil
		}
		mu.Lock()
		childReads++
		mu.Unlock()
		return 700, 700, 1, nil
	})
	feed := &stallableFeed{MockSource: &change.MockSource{}}
	c.feeds = []change.Source{feed}
	c.splitChunk = func(ctx context.Context, _ *table.Chunk, _ uint64) ([]*table.Chunk, error) {
		mu.Lock()
		split = true // no flush from here on
		mu.Unlock()
		feed.stalled.Store(true)
		releaseOnce.Do(func() { close(releaseLag) })
		// Hand the children over only once the lagging chunk's gated retry is
		// the whole queue (the hot parent is in flight here, not queued).
		for c.Stats().RetryQueueDepth != 1 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
		return children, nil
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
			mu.Lock()
			if !split {
				assert.NoError(t, feed.Flush(context.Background()))
			}
			mu.Unlock()
		}
	}()

	stop, _ := runUntil(t, c)
	defer func() { require.ErrorIs(t, stop(), context.Canceled) }()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return childReads == len(children)
	}, 5*time.Second, time.Millisecond, "split children queued behind a retry that is waiting on a flush")
}

// newTwoTableTestChunker returns chunks over tables "b" and "a" (walked in that
// order, so a summary sorted by table name is distinguishable from one in
// walk order) and the row count each chunk reports.
func newTwoTableTestChunker() (*table.MockChunker, map[*table.Chunk]uint64) {
	counts := make(map[*table.Chunk]uint64)
	var chunks []*table.Chunk
	for i, spec := range []struct {
		table string
		rows  uint64
	}{{"b", 7}, {"b", 11}, {"a", 13}} {
		chunk := newTestChunk(uint64(i*1000), uint64((i+1)*1000))
		chunk.Table = &table.TableInfo{SchemaName: "test", TableName: spec.table}
		chunk.NewTable = &table.TableInfo{SchemaName: "test", TableName: spec.table}
		counts[chunk] = spec.rows
		chunks = append(chunks, chunk)
	}
	return table.NewMockChunkerFromChunks(chunks...), counts
}

// TestPassSummaryCleanPass: a clean pass is recorded with its timing, its row
// and chunk totals, and a per-table breakdown sorted by table name.
func TestPassSummaryCleanPass(t *testing.T) {
	chunker, counts := newTwoTableTestChunker()
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if attempt == 1 && counts[chunk] == 11 {
				return 100, 99, counts[chunk], nil // apply lag: matches on the retry
			}
			return 42, 42, counts[chunk], nil
		},
	)
	require.Nil(t, c.Stats().LastPass, "no pass has completed")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.RunUntilClean(ctx))

	stats := c.Stats()
	last := stats.LastPass
	require.NotNil(t, last)
	require.Equal(t, uint64(1), last.Sequence)
	require.Equal(t, uint64(1), last.Pass)
	require.False(t, last.Continuous)
	require.True(t, last.Clean)
	require.Equal(t, stats.PassStartedAt, last.StartedAt)
	require.False(t, last.CompletedAt.Before(last.StartedAt))
	require.Equal(t, stats.FirstCleanPassAt, last.CompletedAt, "FirstCleanPassAt is the clean pass's completion time")
	require.Equal(t, uint64(3), last.ChunksVerified)
	require.Zero(t, last.ChunksRecopied)
	require.Equal(t, uint64(7+11+13), last.RowsVerified)
	require.Equal(t, last.RowsVerified, stats.RowsVerifiedThisPass)
	require.Equal(t, uint64(1), last.Mismatches)
	require.Equal(t, uint64(2), last.PassedFirstAttempt)
	require.Equal(t, uint64(1), last.PassedSecondAttempt)
	require.Equal(t, []TablePassSummary{
		{Table: "a", ChunksVerified: 1, RowsVerified: 13},
		{Table: "b", ChunksVerified: 2, RowsVerified: 7 + 11},
	}, last.Tables)
	require.Equal(t, last, stats.LastCleanPass)

	// Stats hands out copies: changing one does not change the stored record.
	last.Tables[0].RowsVerified = 0
	stats.LastCleanPass.RowsVerified = 0
	again := c.Stats()
	require.Equal(t, uint64(13), again.LastPass.Tables[0].RowsVerified)
	require.Equal(t, uint64(7+11+13), again.LastCleanPass.RowsVerified)
}

// TestPassSummaryRepairedPassIsNotClean: a pass that recopied chunks is
// recorded as not clean, counts no rows for them, and does not become
// LastCleanPass; the follow-up pass that re-reads them does.
func TestPassSummaryRepairedPassIsNotClean(t *testing.T) {
	chunker := newTestChunker(2)
	var recopied sync.Map
	c := newTestChecker(t, chunker, fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			if _, ok := recopied.Load(chunk); ok {
				return 42, 42, 1000, nil
			}
			return 100, 99, 1000, nil // stable divergence until recopied
		},
	)
	c.recopier = &fakeRecopier{recopyFn: func(ctx context.Context, chunk *table.Chunk) error {
		recopied.Store(chunk, true)
		return nil
	}}

	// Hold the second pass at its first read, so pass 1's record can be read
	// before pass 2 replaces it.
	pass2Reached := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	read := c.readChunk
	c.readChunk = func(ctx context.Context, chunk *table.Chunk) (int64, int64, uint64, uint64, error) {
		if c.currentPass.Load() == 2 {
			once.Do(func() { close(pass2Reached) })
			<-release
		}
		return read(ctx, chunk)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- c.RunUntilClean(ctx) }()

	select {
	case <-pass2Reached:
	case err := <-errCh:
		t.Fatalf("run ended before a second pass: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("second pass never started; stats=%+v", c.Stats())
	}
	stats := c.Stats()
	first := stats.LastPass
	require.NotNil(t, first)
	require.Equal(t, uint64(1), first.Sequence)
	require.False(t, first.Clean)
	require.Equal(t, uint64(2), first.ChunksRecopied)
	require.Zero(t, first.ChunksVerified)
	require.Zero(t, first.RowsVerified, "recopied rows were never observed equal")
	require.Equal(t, []TablePassSummary{{Table: "t", ChunksRecopied: 2}}, first.Tables)
	require.Nil(t, stats.LastCleanPass)
	require.True(t, stats.FirstCleanPassAt.IsZero())

	close(release)
	require.NoError(t, <-errCh)
	stats = c.Stats()
	require.Equal(t, uint64(2), stats.LastPass.Sequence)
	require.True(t, stats.LastPass.Clean)
	require.Equal(t, uint64(2000), stats.LastPass.RowsVerified)
	require.Equal(t, stats.LastPass, stats.LastCleanPass)
	require.Equal(t, stats.FirstCleanPassAt, stats.LastCleanPass.CompletedAt)
}

// TestPassSummarySequenceAcrossRuns: a continuous run after the finite one
// restarts Pass at 1 but not Sequence, marks its passes Continuous, and leaves
// FirstCleanPassAt at the finite run's clean pass.
func TestPassSummarySequenceAcrossRuns(t *testing.T) {
	c := newTestChecker(t, newTestChunker(2), fastConfig(),
		func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
			return 42, 42, 500, nil
		},
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.RunUntilClean(ctx))
	initial := c.Stats().LastCleanPass
	require.NotNil(t, initial)
	require.Equal(t, uint64(1), initial.Sequence)

	stop, _ := runUntil(t, c)
	require.Eventually(t, func() bool {
		last := c.Stats().LastPass
		return last != nil && last.Sequence >= 2
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, ignoreCanceled(stop()))

	stats := c.Stats()
	require.True(t, stats.LastPass.Continuous)
	require.Greater(t, stats.LastPass.Sequence, initial.Sequence)
	require.Equal(t, stats.LastPass.Sequence-1, stats.LastPass.Pass, "Pass restarts at 1 in the continuous run")
	require.Equal(t, uint64(1000), stats.LastPass.RowsVerified, "%+v", *stats.LastPass)
	require.Equal(t, initial.CompletedAt, stats.FirstCleanPassAt)
}

func ignoreCanceled(err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// cancelMidWalkChunker reproduces the moment a pass is canceled with nothing
// queued or in flight. Its second Next blocks until the first chunk's result
// is fed back, which happens on the dispatcher goroutine; Feedback then
// cancels the run and waits for the walker to close its channel, so the
// dispatcher's next select finds ctx.Done and the closed walk channel ready at
// once. Feedback cancels only once the walker is inside its second Next: the
// walker checks ctx before each Next, and one that saw the cancel first would
// return without calling it. Every wait is bounded, so a broken handshake
// fails the test instead of hanging it.
type cancelMidWalkChunker struct {
	*table.MockChunker
	t         *testing.T
	cancel    context.CancelFunc
	nexts     atomic.Int32
	inNext    chan struct{}
	released  chan struct{}
	walkerOut chan struct{}
}

func (m *cancelMidWalkChunker) Next() (*table.Chunk, error) {
	if m.nexts.Add(1) == 1 {
		return m.MockChunker.Next()
	}
	close(m.inNext)
	m.await(m.released, "Feedback to release the second Next")
	defer close(m.walkerOut)
	return nil, table.ErrTableIsRead
}

func (m *cancelMidWalkChunker) Feedback(chunk *table.Chunk, d time.Duration, rows uint64) {
	m.await(m.inNext, "the walker to enter its second Next")
	m.cancel()
	close(m.released)
	m.await(m.walkerOut, "the walker to return from its second Next")
	time.Sleep(5 * time.Millisecond) // for the walker's deferred close(walkCh)
	m.MockChunker.Feedback(chunk, d, rows)
}

// await waits for ch to close. It runs on checker goroutines, where FailNow
// is not allowed, so on timeout it records the failure and returns.
func (m *cancelMidWalkChunker) await(ch <-chan struct{}, what string) {
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		m.t.Errorf("timed out waiting for %s", what)
	}
}

// TestCanceledPassNeverCompletes: a pass whose context ends must not complete.
// The walker closes its channel without an error on cancellation, and the
// dispatcher's select could take that branch instead of ctx.Done. It then saw
// an exhausted walk, an empty queue and nothing in flight and returned nil,
// so a pass that had read one chunk of two completed with nothing recopied,
// fired FirstCleanPass and was recorded as clean. Each attempt is a coin toss
// between the two ready select arms, so the loop makes a regression all but
// certain to fail.
func TestCanceledPassNeverCompletes(t *testing.T) {
	for range 40 {
		ctx, cancel := context.WithCancel(context.Background())
		chunker := &cancelMidWalkChunker{
			MockChunker: newTestChunker(2),
			t:           t,
			cancel:      cancel,
			inNext:      make(chan struct{}),
			released:    make(chan struct{}),
			walkerOut:   make(chan struct{}),
		}
		c := newTestChecker(t, chunker, fastConfig(),
			func(ctx context.Context, chunk *table.Chunk, attempt int) (int64, int64, uint64, error) {
				return 42, 42, 1, nil
			},
		)
		require.ErrorIs(t, c.RunUntilClean(ctx), context.Canceled)
		stats := c.Stats()
		require.Zero(t, stats.PassesCompleted)
		require.Nil(t, stats.LastPass)
		require.True(t, stats.FirstCleanPassAt.IsZero())
		select {
		case <-c.FirstCleanPass():
			t.Fatal("FirstCleanPass fired for a canceled pass")
		default:
		}
		cancel()
	}
}

// TestRowsVerifiedExcludesSnapshotResolvedChunks: a chunk resolved by a hot
// snapshot can carry the aggregate read that disagreed before the snapshot was
// taken. Its count is not rows verified by a matching aggregate, so it must
// not be added to the pass's totals.
func TestRowsVerifiedExcludesSnapshotResolvedChunks(t *testing.T) {
	c := newTestChecker(t, newTestChunker(1), fastConfig(), nil)
	c.statsMu.Lock()
	c.passTables = map[string]*TablePassSummary{}
	c.statsMu.Unlock()
	chunk := newTestChunk(0, 1000)

	c.recordResolvedChunk(&workResult{
		item:     &workItem{chunk: chunk},
		newTgt:   chunkSig{count: 500},
		snapshot: &hotSnapshot{},
	})
	c.recordResolvedChunk(&workResult{
		item:   &workItem{chunk: chunk},
		newTgt: chunkSig{count: 7},
	})

	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	require.Equal(t, uint64(7), c.passRowsVerified)
	require.Equal(t, uint64(1), c.passChunksByRows)
	table := c.passTables[chunk.Table.TableName]
	require.NotNil(t, table)
	require.Equal(t, uint64(2), table.ChunksVerified)
	require.Equal(t, uint64(7), table.RowsVerified)
}
