package change

import (
	"database/sql"
	"testing"
	"time"

	"github.com/block/spirit/pkg/contract"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBinlogRetention pins which setting decides the retention. On RDS and
// Aurora the shorter of the RDS setting and MySQL's own expiry wins, so a
// deadline counted from it is never later than the real purge.
func TestBinlogRetention(t *testing.T) {
	day := 24 * time.Hour
	tests := []struct {
		name      string
		settings  binlogRetentionSettings
		retention time.Duration
		source    string
		expires   bool
	}{
		{
			name:      "binlog_expire_logs_seconds",
			settings:  binlogRetentionSettings{autoPurge: true, expireLogsSeconds: 3 * 86400},
			retention: 3 * day, source: "binlog_expire_logs_seconds", expires: true,
		},
		{
			name:      "expire_logs_days when binlog_expire_logs_seconds is 0",
			settings:  binlogRetentionSettings{autoPurge: true, expireLogsDays: 2},
			retention: 2 * day, source: "expire_logs_days", expires: true,
		},
		{
			name:     "no expiry configured",
			settings: binlogRetentionSettings{autoPurge: true},
			source:   "binlog_expire_logs_seconds", expires: false,
		},
		{
			name:     "auto purge off",
			settings: binlogRetentionSettings{autoPurge: false, expireLogsSeconds: 86400},
			source:   "binlog_expire_logs_auto_purge", expires: false,
		},
		{
			name: "RDS retention hours",
			settings: binlogRetentionSettings{autoPurge: true, expireLogsSeconds: 30 * 86400,
				rdsManaged: true, rdsRetentionHours: sql.NullInt64{Int64: 72, Valid: true}},
			retention: 3 * day, source: rdsRetentionSetting, expires: true,
		},
		{
			name: "RDS retention unset purges as soon as nothing needs the log",
			settings: binlogRetentionSettings{autoPurge: true, expireLogsSeconds: 30 * 86400,
				rdsManaged: true},
			retention: 0, source: rdsRetentionSetting, expires: true,
		},
		{
			name: "MySQL expiry shorter than the RDS setting",
			settings: binlogRetentionSettings{autoPurge: true, expireLogsSeconds: 86400,
				rdsManaged: true, rdsRetentionHours: sql.NullInt64{Int64: 168, Valid: true}},
			retention: day, source: "binlog_expire_logs_seconds", expires: true,
		},
		{
			name: "RDS setting when MySQL's own expiry is off",
			settings: binlogRetentionSettings{autoPurge: false, expireLogsSeconds: 3600,
				rdsManaged: true, rdsRetentionHours: sql.NullInt64{Int64: 24, Valid: true}},
			retention: day, source: rdsRetentionSetting, expires: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			retention, source, expires := tt.settings.retention()
			assert.Equal(t, tt.retention, retention)
			assert.Equal(t, tt.source, source)
			assert.Equal(t, tt.expires, expires)
		})
	}
}

// TestReadResumeWindow reads the window of the server's current position in
// both encodings, and of positions the server no longer has.
func TestReadResumeWindow(t *testing.T) {
	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	retention, err := ReadBinlogRetention(t.Context(), db)
	require.NoError(t, err)
	require.True(t, retention.known)

	positionAt := time.Date(2026, 12, 18, 9, 30, 0, 0, time.UTC)
	binlogPosition, err := (&binlogClient{feedCore: feedCore{db: db}}).CurrentPosition(t.Context())
	require.NoError(t, err)
	positions := []string{binlogPosition}
	if enabled, err := GTIDEnabled(t.Context(), db); err == nil && enabled {
		gtidSet, err := readExecutedGTIDSet(t.Context(), db)
		require.NoError(t, err)
		positions = append(positions, gtidSet.String())
	} else {
		require.NoError(t, err)
	}

	for _, position := range positions {
		window, err := ReadResumeWindow(t.Context(), db, position, positionAt, retention)
		require.NoError(t, err)
		assert.Equal(t, presentWindow(contract.ResumeWindow{Position: position, PositionAt: positionAt}, retention), window)
		assert.NotEqual(t, contract.ResumeWindowClosed, window.State, position)

		// A retention that could not be read keeps the position present.
		unknownRetention, err := ReadResumeWindow(t.Context(), db, position, positionAt, BinlogRetention{})
		require.NoError(t, err)
		assert.Equal(t, contract.ResumeWindowNoDeadline, unknownRetention.State)
		assert.True(t, unknownRetention.ResumeBy.IsZero())
	}

	// A binlog file the server does not list, and a GTID set with transactions
	// the server never executed, both start the copy over on resume.
	for _, gone := range []string{"binlog.999999:4", "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"} {
		window, err := ReadResumeWindow(t.Context(), db, gone, positionAt, retention)
		require.NoError(t, err)
		assert.Equal(t, contract.ResumeWindowClosed, window.State, gone)
		assert.True(t, window.ResumeBy.IsZero())

		// A closed window stays closed when the retention is unknown.
		window, err = ReadResumeWindow(t.Context(), db, gone, positionAt, BinlogRetention{})
		require.NoError(t, err)
		assert.Equal(t, contract.ResumeWindowClosed, window.State, gone)
	}

	window, err := ReadResumeWindow(t.Context(), db, "", positionAt, retention)
	require.NoError(t, err)
	assert.Equal(t, contract.ResumeWindowUnknown, window.State)
}

// TestPresentWindow pins the window of a position the source still has: a
// deadline only when the retention and the position's time are both known and
// the source purges on a schedule.
func TestPresentWindow(t *testing.T) {
	positionAt := time.Date(2026, 12, 18, 9, 30, 0, 0, time.UTC)
	day := 24 * time.Hour
	scheduled := BinlogRetention{known: true, duration: 3 * day, source: "binlog_expire_logs_seconds", expires: true}
	tests := []struct {
		name       string
		retention  BinlogRetention
		positionAt time.Time
		want       contract.ResumeWindow
	}{
		{
			name:       "scheduled purge",
			retention:  scheduled,
			positionAt: positionAt,
			want: contract.ResumeWindow{State: contract.ResumeWindowOpen, PositionAt: positionAt,
				ResumeBy: positionAt.Add(3 * day), Retention: 3 * day, RetentionSource: "binlog_expire_logs_seconds"},
		},
		{
			name:       "unknown position time",
			retention:  scheduled,
			positionAt: time.Time{},
			want: contract.ResumeWindow{State: contract.ResumeWindowNoDeadline,
				Retention: 3 * day, RetentionSource: "binlog_expire_logs_seconds"},
		},
		{
			name:       "unknown retention",
			retention:  BinlogRetention{},
			positionAt: positionAt,
			want:       contract.ResumeWindow{State: contract.ResumeWindowNoDeadline, PositionAt: positionAt},
		},
		{
			name:       "never purges",
			retention:  BinlogRetention{known: true, source: "binlog_expire_logs_auto_purge"},
			positionAt: positionAt,
			want: contract.ResumeWindow{State: contract.ResumeWindowNoExpiry, PositionAt: positionAt,
				RetentionSource: "binlog_expire_logs_auto_purge"},
		},
		{
			name:       "RDS retention unset purges as soon as it can",
			retention:  BinlogRetention{known: true, source: rdsRetentionSetting, expires: true},
			positionAt: positionAt,
			want: contract.ResumeWindow{State: contract.ResumeWindowAtRisk, PositionAt: positionAt,
				RetentionSource: rdsRetentionSetting},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, presentWindow(contract.ResumeWindow{PositionAt: tt.positionAt}, tt.retention))
		})
	}
}
