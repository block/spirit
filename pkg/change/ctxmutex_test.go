package change

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCtxMutexZeroValue(t *testing.T) {
	var m ctxMutex
	m.Lock()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, m.LockContext(ended), context.Canceled, "the zero value locks")
	m.Unlock()
	require.NoError(t, m.LockContext(t.Context()), "and unlocks")
	m.Unlock()
	require.Panics(t, func() { m.Unlock() }, "unlocking an unlocked mutex panics, as sync.Mutex does")
}

func TestCtxMutexLockContextGivesUp(t *testing.T) {
	var m ctxMutex
	m.Lock()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, m.LockContext(ctx), context.DeadlineExceeded)

	cancelled, cancelNow := context.WithCancel(t.Context())
	cancelNow()
	require.ErrorIs(t, m.LockContext(cancelled), context.Canceled)

	// Giving up must not have taken or released the lock: the holder still
	// holds it, and a waiter gets it once the holder lets go.
	acquired := make(chan error, 1)
	go func() { acquired <- m.LockContext(t.Context()) }()
	select {
	case <-acquired:
		require.FailNow(t, "acquired a held mutex")
	case <-time.After(20 * time.Millisecond):
	}
	m.Unlock()
	require.NoError(t, <-acquired)
	m.Unlock()
}

func TestCtxMutexEndedContextNeverAcquires(t *testing.T) {
	var m ctxMutex
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 100 {
		require.ErrorIs(t, m.LockContext(ctx), context.Canceled)
	}
	require.NoError(t, m.LockContext(t.Context()), "a refused acquisition leaves the mutex free")
	m.Unlock()
}

func TestCtxMutexExcludes(t *testing.T) {
	var m ctxMutex
	var wg sync.WaitGroup
	counter := 0
	for range 8 {
		wg.Go(func() {
			for range 200 {
				require.NoError(t, m.LockContext(t.Context()))
				counter++
				m.Unlock()
			}
		})
	}
	wg.Wait()
	require.Equal(t, 8*200, counter)
}

// TestBufferedMapFlushStopsWaitingForACompetingDrain: a drain holds flushMu for
// its whole dispatch budget, which is minutes under load. A Flush whose caller
// set a shorter deadline, or whose run was cancelled, must return when its own
// context ends instead of queueing behind that drain.
func TestBufferedMapFlushStopsWaitingForACompetingDrain(t *testing.T) {
	sub := &bufferedMap{changes: make(map[string]bufferedChange)}
	sub.cond = sync.NewCond(&sub.Mutex)
	sub.flushMu.Lock() // the competing drain
	defer sub.flushMu.Unlock()

	deadline, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	flushed, err := sub.Flush(deadline, false, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, flushed)
	require.Less(t, time.Since(start), 5*time.Second, "Flush waited past its deadline")

	cancelled, cancelNow := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancelNow)
	_, err = sub.Flush(cancelled, false, nil)
	require.ErrorIs(t, err, context.Canceled)

	modeCtx, cancelMode := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelMode()
	require.ErrorIs(t, sub.SetWatermarkOptimization(modeCtx, true), context.DeadlineExceeded)
}
