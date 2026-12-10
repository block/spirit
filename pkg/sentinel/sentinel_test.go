package sentinel_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/mysql"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/sentinel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// goleak guards that Wait never leaks the continuous-checksum goroutine it
// spawns, on any return path.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// setTiming overrides the package-level wait timing for one test and restores
// it afterward. These tests are not parallel, so mutating the shared vars is
// safe; production never overrides them.
func setTiming(t *testing.T, waitLimit, checkInterval time.Duration) {
	t.Helper()
	ow, oc := sentinel.WaitLimit, sentinel.CheckInterval
	sentinel.WaitLimit, sentinel.CheckInterval = waitLimit, checkInterval
	t.Cleanup(func() { sentinel.WaitLimit, sentinel.CheckInterval = ow, oc })
}

func TestWaitRequiresCallbacks(t *testing.T) {
	// A nil required callback returns a clear error rather than panicking — Wait
	// is a shared helper, so a misconfigured call site must fail loudly.
	for _, tc := range []struct {
		name string
		cfg  sentinel.WaitConfig
	}{
		{"nil Exists", sentinel.WaitConfig{RunChecksum: func(context.Context) error { return nil }, InvalidateWatermark: func(context.Context) error { return nil }}},
		{"nil RunChecksum", sentinel.WaitConfig{Exists: func(context.Context) (bool, error) { return false, nil }, InvalidateWatermark: func(context.Context) error { return nil }}},
		{"nil InvalidateWatermark", sentinel.WaitConfig{Exists: func(context.Context) (bool, error) { return false, nil }, RunChecksum: func(context.Context) error { return nil }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := sentinel.Wait(t.Context(), tc.cfg)
			require.Error(t, err)
			require.Contains(t, err.Error(), "required")
		})
	}
}

func TestWaitNilLoggerDoesNotPanic(t *testing.T) {
	// A nil Logger must default to slog.Default() rather than panic.
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return false, nil }, // absent → returns nil
		RunChecksum:         func(context.Context) error { return nil },
		InvalidateWatermark: func(context.Context) error { return nil },
		Logger:              nil,
	})
	require.NoError(t, err)
}

// blockingChecksum returns a RunChecksum that records it started, then blocks
// until its context is cancelled — a "healthy" continuous checksum that only
// exits when Wait tears it down.
func blockingChecksum(started *atomic.Bool) func(context.Context) error {
	return func(ctx context.Context) error {
		started.Store(true)
		<-ctx.Done()
		return nil
	}
}

func TestWaitSentinelAbsentUpFront(t *testing.T) {
	var checksumStarted, invalidateCalled atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return false, nil },
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.NoError(t, err)
	// An absent sentinel means "proceed immediately": no checksum is spawned
	// and no watermark cleanup runs.
	assert.False(t, checksumStarted.Load(), "checksum must not start when sentinel is already absent")
	assert.False(t, invalidateCalled.Load(), "watermark must not be touched when sentinel is already absent")
}

func TestWaitSentinelDropped(t *testing.T) {
	setTiming(t, time.Hour, time.Millisecond)
	var calls atomic.Int32
	var checksumStarted, invalidateCalled atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		// true up front and on the first tick, then dropped.
		Exists:              func(context.Context) (bool, error) { return calls.Add(1) < 3, nil },
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.NoError(t, err)
	assert.True(t, checksumStarted.Load(), "checksum must run while waiting")
	assert.True(t, invalidateCalled.Load(), "watermark cleanup must run on the way out")
}

func TestWaitTimeout(t *testing.T) {
	setTiming(t, 20*time.Millisecond, 5*time.Millisecond)
	var invalidateCalled atomic.Bool
	var checksumStarted atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return true, nil }, // never dropped
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timed out waiting for sentinel table")
	// Even on timeout the continuous goroutine must be stopped and the
	// watermark cleanup must run.
	assert.True(t, invalidateCalled.Load())
}

func TestWaitExistsErrorUpFront(t *testing.T) {
	sentinelErr := errors.New("information_schema unavailable")
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return false, sentinelErr },
		RunChecksum:         func(context.Context) error { return nil },
		InvalidateWatermark: func(context.Context) error { return nil },
		Logger:              discardLogger(),
	})
	require.ErrorIs(t, err, sentinelErr)
}

// setProbeErrorTolerance overrides ProbeErrorTolerance for one test and
// restores it afterward.
func setProbeErrorTolerance(t *testing.T, d time.Duration) {
	t.Helper()
	old := sentinel.ProbeErrorTolerance
	sentinel.ProbeErrorTolerance = d
	t.Cleanup(func() { sentinel.ProbeErrorTolerance = old })
}

// prepLimitErr is what the server returns when every max_prepared_stmt_count
// slot is held: the probe takes an argument, so without interpolateParams it
// needs a slot.
var prepLimitErr = &mysql.MySQLError{Number: parsermysql.ErrMaxPreparedStmtCountReached, Message: "Can't create more than max_prepared_stmt_count statements (current value: 16382)"}

// TestWaitTransientProbeErrorRecovers: while waiting, a probe that fails with a
// transient error keeps the wait alive, and the wait ends normally once the
// sentinel is dropped. Before this, the first such failure ended the run.
func TestWaitTransientProbeErrorRecovers(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"prepared statement limit", prepLimitErr},
		{"wrapped prepared statement limit", fmt.Errorf("probe: %w", prepLimitErr)},
		{"connection lost", driver.ErrBadConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setTiming(t, time.Hour, time.Millisecond)
			setProbeErrorTolerance(t, time.Hour)
			var calls atomic.Int32
			var checksumStarted atomic.Bool
			var buf bytes.Buffer
			err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
				// Present up front, then three failed probes, then dropped.
				Exists: func(context.Context) (bool, error) {
					switch n := calls.Add(1); {
					case n == 1:
						return true, nil
					case n <= 4:
						return false, tc.err
					default:
						return false, nil
					}
				},
				RunChecksum:         blockingChecksum(&checksumStarted),
				InvalidateWatermark: func(context.Context) error { return nil },
				Logger:              slog.New(slog.NewTextHandler(&buf, nil)),
			})
			require.NoError(t, err)
			assert.Equal(t, int32(5), calls.Load(), "the wait must keep polling through the failed probes")
			assert.Equal(t, 1, strings.Count(buf.String(), "sentinel probe failed with a transient error"), "a run of failures logs one warning")
			assert.Contains(t, buf.String(), "sentinel probe recovered")
		})
	}
}

// TestWaitTransientProbeErrorExceedsTolerance: a probe that keeps failing for
// ProbeErrorTolerance ends the wait with that error, so a pool that never
// frees up cannot hold the run silently.
func TestWaitTransientProbeErrorExceedsTolerance(t *testing.T) {
	setTiming(t, time.Hour, time.Millisecond)
	setProbeErrorTolerance(t, 30*time.Millisecond)
	var calls atomic.Int32
	var checksumStarted, invalidateCalled atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists: func(context.Context) (bool, error) {
			if calls.Add(1) == 1 {
				return true, nil
			}
			return false, prepLimitErr
		},
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.ErrorIs(t, err, prepLimitErr)
	assert.Contains(t, err.Error(), "sentinel probe kept failing")
	assert.Greater(t, calls.Load(), int32(2), "the wait must retry before giving up")
	assert.True(t, invalidateCalled.Load())
}

// TestWaitNonTransientProbeErrorIsFatal: a probe error that is not transient
// (here a permissions error) still ends the wait on the first failure.
func TestWaitNonTransientProbeErrorIsFatal(t *testing.T) {
	setTiming(t, time.Hour, time.Millisecond)
	setProbeErrorTolerance(t, time.Hour)
	denied := &mysql.MySQLError{Number: parsermysql.ErrTableaccessDenied, Message: "SELECT command denied"}
	var calls atomic.Int32
	var checksumStarted atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists: func(context.Context) (bool, error) {
			if calls.Add(1) == 1 {
				return true, nil
			}
			return false, denied
		},
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { return nil },
		Logger:              discardLogger(),
	})
	require.ErrorIs(t, err, denied)
	assert.Equal(t, int32(2), calls.Load())
}

func TestWaitContinuousChecksumFails(t *testing.T) {
	// CheckInterval huge so the failure, not a tick, drives the result.
	setTiming(t, time.Hour, time.Hour)
	checksumErr := errors.New("chunk diverged")
	var invalidateCalled atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return true, nil }, // sentinel stays
		RunChecksum:         func(context.Context) error { return checksumErr },       // exits on its own
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.ErrorIs(t, err, checksumErr)
	assert.Contains(t, err.Error(), "continuous checksum failed")
	assert.True(t, invalidateCalled.Load())
}

func TestWaitInvalidateWatermarkErrorIsJoined(t *testing.T) {
	setTiming(t, time.Hour, time.Millisecond)
	invalidateErr := errors.New("could not blank watermark")
	var calls atomic.Int32
	var checksumStarted atomic.Bool
	err := sentinel.Wait(t.Context(), sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return calls.Add(1) < 2, nil }, // dropped on first tick
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { return invalidateErr },
		Logger:              discardLogger(),
	})
	// The sentinel was dropped cleanly (nil), but the failed watermark cleanup
	// must surface so a resume can't silently skip re-verification.
	require.ErrorIs(t, err, invalidateErr)
	assert.Contains(t, err.Error(), "failed to clear persisted checksum watermark")
}

func TestWaitParentContextCancelled(t *testing.T) {
	setTiming(t, time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	var invalidateCalled atomic.Bool
	var checksumStarted atomic.Bool
	// Cancel shortly after Wait begins blocking.
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	err := sentinel.Wait(ctx, sentinel.WaitConfig{
		Exists:              func(context.Context) (bool, error) { return true, nil }, // never dropped
		RunChecksum:         blockingChecksum(&checksumStarted),
		InvalidateWatermark: func(context.Context) error { invalidateCalled.Store(true); return nil },
		Logger:              discardLogger(),
	})
	require.ErrorIs(t, err, context.Canceled)
	// Cleanup still runs even though the parent context was cancelled.
	assert.True(t, invalidateCalled.Load())
}

// TestWarnIfIgnored: a run that did not defer its cutover warns when the
// sentinel table exists, stays quiet when it does not, and reports a failed
// probe without returning it.
func TestWarnIfIgnored(t *testing.T) {
	for _, tc := range []struct {
		name   string
		exists func(context.Context) (bool, error)
		want   string
	}{
		{"present", func(context.Context) (bool, error) { return true, nil }, "sentinel table exists, but this run did not defer cutover"},
		{"absent", func(context.Context) (bool, error) { return false, nil }, ""},
		{"probe fails", func(context.Context) (bool, error) { return false, errors.New("probe failed") }, "could not check for the sentinel table"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			sentinel.WarnIfIgnored(t.Context(), tc.exists, slog.New(slog.NewTextHandler(&buf, nil)))
			if tc.want == "" {
				assert.Empty(t, buf.String())
				return
			}
			assert.Contains(t, buf.String(), "level=WARN")
			assert.Contains(t, buf.String(), tc.want)
		})
	}
}
