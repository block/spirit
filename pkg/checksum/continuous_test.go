package checksum

import (
	"context"
	"database/sql"
	"testing"
	"testing/synctest"
	"time"

	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/table"
	"github.com/stretchr/testify/require"
)

func TestContinuousFactoryDiscardsResumeEvidence(t *testing.T) {
	chunker := &resumeChunker{MockChunker: newTestChunker(0), watermark: "initial-verification"}
	feed := &change.MockSource{}
	cfg := NewCheckerDefaultConfig()
	cfg.Applier = &applier.MockApplier{}
	checker, err := NewChecker([]*sql.DB{{}}, chunker, []change.Source{feed}, cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, checker.RunContinuous(ctx))
	wm, err := checker.ResumeWatermark()
	require.NoError(t, err)
	require.Empty(t, wm, "even a canceled background wait discards initial evidence")
	chunker.watermark = "later-pass"
	wm, err = checker.ResumeWatermark()
	require.NoError(t, err)
	require.Empty(t, wm, "later traversal cannot restore resume evidence")
	require.Equal(t, feed.PeriodicFlushStarts(), feed.PeriodicFlushStops())
}

type continuousScanGate struct {
	*table.MockChunker
	entered, release chan struct{}
}

func (c *continuousScanGate) Next() (*table.Chunk, error) {
	if c.entered != nil {
		c.entered <- struct{}{}
		<-c.release
		c.MarkAsComplete()
		return nil, table.ErrTableIsRead
	}
	return c.MockChunker.Next()
}

func TestLocklessContinuousReusesCheckerAfterInitialPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		chunker := &continuousScanGate{MockChunker: newTestChunker(0)}
		feed := &change.MockSource{}
		cfg := NewCheckerDefaultConfig()
		cfg.Applier = &applier.MockApplier{}
		cfg.minPassInterval = time.Second
		checker, err := NewChecker([]*sql.DB{{}}, chunker, []change.Source{feed}, cfg)
		require.NoError(t, err)
		require.NoError(t, checker.Run(t.Context()))
		chunker.MockChunker = newTestChunker(1)
		chunker.entered, chunker.release = make(chan struct{}, 1), make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- checker.RunContinuous(ctx) }()
		synctest.Wait()
		require.False(t, checker.ContinuousActive(), "initial interval is idle")
		<-chunker.entered
		require.True(t, checker.ContinuousActive(), "scanning is active")
		close(chunker.release)
		synctest.Wait()
		require.GreaterOrEqual(t, chunker.ResetCount(), 1)
		require.Equal(t, uint64(1), checker.(*LocklessChecker).Stats().PassesCompleted)
		require.False(t, checker.ContinuousActive(), "inter-pass pacing is idle")
		cancel()
		require.NoError(t, <-done)
		require.False(t, checker.ContinuousActive(), "finished checker is idle")
		require.Equal(t, feed.PeriodicFlushStarts(), feed.PeriodicFlushStops())
	})
}

// The interval before the first continuous pass exists so that background
// verification does not re-walk the table immediately behind the finite run
// that just verified it. It is therefore paced off having run before, not off
// the mode: a checker whose first run is continuous has nothing to re-verify
// and starts straight away.
func TestLocklessContinuousDefaultInterval(t *testing.T) {
	t.Run("after a finite run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			feed := &change.MockSource{}
			checker := newContinuousChecker(t, newTestChunker(0), feed)
			require.NoError(t, checker.Run(t.Context()))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- checker.RunContinuous(ctx) }()

			time.Sleep(LocklessMinPassInterval / 2)
			synctest.Wait()
			require.Zero(t, checker.Stats().PassesCompleted,
				"the continuous run is still waiting out the interval (its counters start from zero)")
			require.False(t, checker.ContinuousActive())

			time.Sleep(LocklessMinPassInterval)
			synctest.Wait()
			require.Equal(t, uint64(1), checker.Stats().PassesCompleted,
				"the first continuous pass ran once the interval elapsed")
			cancel()
			require.NoError(t, <-done)
		})
	})

	t.Run("as the first run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			checker := newContinuousChecker(t, newTestChunker(0), &change.MockSource{})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- checker.RunContinuous(ctx) }()

			synctest.Wait()
			require.Equal(t, uint64(1), checker.Stats().PassesCompleted,
				"nothing has verified this table, so there is nothing to pace behind")
			cancel()
			require.NoError(t, <-done)
		})
	})
}

func newContinuousChecker(t *testing.T, chunker table.Chunker, feed change.Source) *LocklessChecker {
	t.Helper()
	cfg := NewCheckerDefaultConfig()
	cfg.Applier = &applier.MockApplier{}
	checker, err := NewChecker([]*sql.DB{{}}, chunker, []change.Source{feed}, cfg)
	require.NoError(t, err)
	return checker.(*LocklessChecker)
}

type canceledScan struct{ *table.MockChunker }

func (*canceledScan) Next() (*table.Chunk, error) { return nil, context.Canceled }

func TestLocklessContinuousForeignCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := NewCheckerDefaultConfig()
		cfg.Applier = &applier.MockApplier{}
		cfg.minPassInterval = time.Second
		checker, err := NewChecker([]*sql.DB{{}}, &canceledScan{newTestChunker(1)}, []change.Source{&change.MockSource{}}, cfg)
		require.NoError(t, err)
		require.ErrorIs(t, checker.RunContinuous(t.Context()), context.Canceled)
		require.NoError(t, t.Context().Err(), "parent is still alive")
	})
}
