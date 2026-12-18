package migration

import (
	"context"
	"testing"
	"time"

	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadResumeWindowAfterStop stops a migration during its copy, as an
// operator's stop does, and reads how long it can stay stopped. Progress
// reports the window of the last checkpoint written before the stop, and
// ReadResumeWindow reads the same window back from the checkpoint table
// afterwards: open, and counted from the commit time of the change the
// checkpoint saved.
func TestReadResumeWindowAfterStop(t *testing.T) {
	t.Parallel()
	tt := testutils.NewTestTable(t, "resumewindow",
		`CREATE TABLE resumewindow (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
			pad VARCHAR(100)
		)`)
	tt.SeedRows(t, "INSERT INTO resumewindow (pad) SELECT REPEAT('a', 100)", 20000)

	m := NewTestRunner(t, "resumewindow", "ENGINE=InnoDB", WithThreads(1), WithCopyStalledAfterChunks(2), WithFlushInterval(100*time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- m.Run(ctx) }()
	require.Eventually(t, func() bool { return m.status.Get() >= status.CopyRows },
		30*time.Second, time.Millisecond, "timeout waiting for the copy")
	// A change to the table gives the feed a change to apply, so the
	// checkpoint knows when its position was committed.
	testutils.RunSQL(t, "INSERT INTO resumewindow (pad) VALUES ('changed during the copy')")
	require.Eventually(t, func() bool {
		return m.DumpCheckpoint(t.Context()) == nil && !m.Progress().Checkpoint.Resume.PositionAt.IsZero()
	}, 30*time.Second, 10*time.Millisecond, "timeout waiting for a checkpoint with a commit time")
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	// Read after Close: the periodic dumper can still be writing a later
	// checkpoint when Run returns, and Close is what waits for it.
	require.NoError(t, m.Close())
	live := m.Progress().Checkpoint

	assert.False(t, live.At.IsZero())
	assert.Equal(t, contract.ResumeWindowOpen, live.Resume.State)
	assert.WithinDuration(t, time.Now(), live.Resume.PositionAt, time.Minute)
	assert.False(t, live.Resume.ResumeBy.IsZero())
	assert.True(t, live.Resume.ResumeBy.After(live.Resume.PositionAt))

	stopped, err := ReadResumeWindow(t.Context(), NewTestMigration(t, WithStatement("ALTER TABLE `resumewindow` ENGINE=InnoDB")))
	require.NoError(t, err)
	assert.Equal(t, contract.ResumeWindowOpen, stopped.State)
	assert.Equal(t, live.Resume.Position, stopped.Position)
	assert.True(t, live.Resume.PositionAt.Equal(stopped.PositionAt), "live %s, stored %s", live.Resume.PositionAt, stopped.PositionAt)
	assert.Equal(t, live.Resume.Retention, stopped.Retention)
	assert.Equal(t, live.Resume.RetentionSource, stopped.RetentionSource)
	assert.False(t, stopped.ResumeBy.After(live.Resume.ResumeBy), "the stored window never closes later than the live one")

	_, err = ReadResumeWindow(t.Context(), NewTestMigration(t, WithStatement("ALTER TABLE `resumewindow` ADD COLUMN c INT")))
	require.ErrorIs(t, err, status.ErrMismatchedAlter)
}

// TestLimitToCheckpointMaxAge pins that a resume window closes no later than
// when the checkpoint becomes too old to resume from.
func TestLimitToCheckpointMaxAge(t *testing.T) {
	created := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	now := created.Add(time.Hour)
	week := 7 * 24 * time.Hour
	tests := []struct {
		name   string
		window contract.ResumeWindow
		now    time.Time
		want   contract.ResumeWindow
	}{
		{
			name:   "retention ends first",
			window: contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(24 * time.Hour)},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(24 * time.Hour)},
		},
		{
			name:   "max age ends first",
			window: contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(30 * 24 * time.Hour)},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(week)},
		},
		{
			name:   "a source that never purges still has the max age",
			window: contract.ResumeWindow{State: contract.ResumeWindowNoExpiry},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(week)},
		},
		{
			name:   "a window with no deadline gets none from the max age",
			window: contract.ResumeWindow{State: contract.ResumeWindowNoDeadline},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowNoDeadline},
		},
		{
			name:   "a window at risk gets no deadline from the max age",
			window: contract.ResumeWindow{State: contract.ResumeWindowAtRisk},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowAtRisk},
		},
		{
			name:   "past the max age a window with no deadline is closed",
			window: contract.ResumeWindow{State: contract.ResumeWindowNoDeadline},
			now:    created.Add(week),
			want:   contract.ResumeWindow{State: contract.ResumeWindowClosed},
		},
		{
			name:   "past the max age the window is closed",
			window: contract.ResumeWindow{State: contract.ResumeWindowOpen, ResumeBy: created.Add(30 * 24 * time.Hour)},
			now:    created.Add(week),
			want:   contract.ResumeWindow{State: contract.ResumeWindowClosed},
		},
		{
			name:   "a closed window stays closed",
			window: contract.ResumeWindow{State: contract.ResumeWindowClosed},
			now:    now,
			want:   contract.ResumeWindow{State: contract.ResumeWindowClosed},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, limitToCheckpointMaxAge(tc.window, created, week, tc.now))
		})
	}
}
