package migration

import (
	"context"
	"testing"
	"time"

	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadResumeWindowAfterStop stops a migration during its copy, as an
// operator's stop does, and reads how long it can stay stopped: open, with a
// deadline no later than --checkpoint-max-age after the checkpoint. Once the
// table the copy writes to is gone, the window is closed. The checkpoint's
// position is a GTID set on a server with GTIDs enabled and a binlog file and
// offset otherwise, so the CI runners with and without GTIDs cover both.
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
	require.Eventually(t, func() bool { return m.DumpCheckpoint(t.Context()) == nil },
		30*time.Second, 10*time.Millisecond, "timeout waiting for a checkpoint")
	stoppedAt := time.Now()
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.NoError(t, m.Close())

	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	gtidEnabled, err := change.GTIDEnabled(t.Context(), db)
	require.NoError(t, err)
	rec, err := checkpoint.NewTable(db, utils.CheckpointTableName("resumewindow"), checkpoint.Transient).ReadLatest(t.Context())
	require.NoError(t, err)
	require.Equal(t, gtidEnabled, change.IsGTIDPosition(rec.Position), "checkpoint position %q", rec.Position)

	migration := NewTestMigration(t, WithStatement("ALTER TABLE `resumewindow` ENGINE=InnoDB"))
	window, err := ReadResumeWindow(t.Context(), migration)
	require.NoError(t, err)
	assert.Equal(t, ResumeWindowOpen, window.State)
	assert.True(t, window.ResumeBy.After(stoppedAt), "resume by %s", window.ResumeBy)
	assert.False(t, window.ResumeBy.After(time.Now().Add(migration.CheckpointMaxAge)), "resume by %s", window.ResumeBy)

	_, err = ReadResumeWindow(t.Context(), NewTestMigration(t, WithStatement("ALTER TABLE `resumewindow` ADD COLUMN c INT")))
	require.ErrorIs(t, err, status.ErrMismatchedAlter)

	testutils.RunSQL(t, "DROP TABLE `_resumewindow_new`")
	window, err = ReadResumeWindow(t.Context(), migration)
	require.NoError(t, err)
	assert.Equal(t, ResumeWindow{State: ResumeWindowClosed}, window)
}

// TestReadResumeWindowBeforeFirstCheckpoint reads the window of a migration
// that never wrote a checkpoint, so its checkpoint table does not exist: the
// answer is checkpoint.ErrNotFound, as for an empty checkpoint table.
func TestReadResumeWindowBeforeFirstCheckpoint(t *testing.T) {
	t.Parallel()
	testutils.NewTestTable(t, "resumewindownone",
		`CREATE TABLE resumewindownone (
			id INT NOT NULL AUTO_INCREMENT PRIMARY KEY
		)`)
	_, err := ReadResumeWindow(t.Context(), NewTestMigration(t, WithStatement("ALTER TABLE `resumewindownone` ENGINE=InnoDB")))
	require.ErrorIs(t, err, checkpoint.ErrNotFound)
}

// TestPresentPositionWindow pins the window of a checkpoint whose position the
// source still has: the earlier of the retention and --checkpoint-max-age, and
// the max age alone when the retention is unknown.
func TestPresentPositionWindow(t *testing.T) {
	created := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	week := 7 * day
	tests := []struct {
		name      string
		retention change.BinlogRetention
		want      ResumeWindow
	}{
		{
			name:      "retention shorter than max age",
			retention: change.BinlogRetention{Known: true, Expires: true, Duration: 3 * day},
			want:      ResumeWindow{State: ResumeWindowOpen, ResumeBy: created.Add(3 * day)},
		},
		{
			name:      "max age shorter than retention",
			retention: change.BinlogRetention{Known: true, Expires: true, Duration: 30 * day},
			want:      ResumeWindow{State: ResumeWindowOpen, ResumeBy: created.Add(week)},
		},
		{
			name:      "never purges",
			retention: change.BinlogRetention{Known: true},
			want:      ResumeWindow{State: ResumeWindowOpen, ResumeBy: created.Add(week)},
		},
		{
			// MySQL purges an expired binary log only when it rotates its
			// logs, so a checkpoint older than the retention can still have
			// its position. The window stays open with a deadline in the past.
			name:      "retention already passed while the position is present",
			retention: change.BinlogRetention{Known: true, Expires: true, Duration: day},
			want:      ResumeWindow{State: ResumeWindowOpen, ResumeBy: created.Add(day)},
		},
		{
			name:      "unknown retention",
			retention: change.BinlogRetention{},
			want:      ResumeWindow{State: ResumeWindowRetentionUnknown, ResumeBy: created.Add(week)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, presentPositionWindow(created, week, tt.retention))
		})
	}
}
