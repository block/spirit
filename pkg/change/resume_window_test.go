package change

import (
	"testing"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadBinlogRetention reads the test server's retention, which is MySQL's
// own binlog_expire_logs_seconds.
func TestReadBinlogRetention(t *testing.T) {
	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	var expireSeconds int64
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT @@GLOBAL.binlog_expire_logs_seconds").Scan(&expireSeconds))
	autoPurge, err := readAutoPurge(t.Context(), db)
	require.NoError(t, err)

	retention, err := ReadBinlogRetention(t.Context(), db)
	require.NoError(t, err)
	assert.True(t, retention.Known)
	if autoPurge && expireSeconds > 0 {
		assert.Equal(t, BinlogRetention{Known: true, Expires: true, Duration: time.Duration(expireSeconds) * time.Second}, retention)
	} else {
		assert.Equal(t, BinlogRetention{Known: true}, retention)
	}
}

// TestPositionIsPresent checks the server's current position in both
// encodings, and positions the server no longer has.
func TestPositionIsPresent(t *testing.T) {
	db, err := dbconn.New(testutils.DSN(), dbconn.NewDBConfig())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	binlogPosition, err := (&binlogClient{feedCore: feedCore{db: db}}).CurrentPosition(t.Context())
	require.NoError(t, err)
	positions := []string{binlogPosition}
	enabled, err := GTIDEnabled(t.Context(), db)
	require.NoError(t, err)
	if enabled {
		gtidSet, err := (&gtidClient{feedCore: feedCore{db: db}}).getCurrentGTIDSet(t.Context())
		require.NoError(t, err)
		positions = append(positions, gtidSet.String())
	}
	for _, position := range positions {
		present, err := PositionIsPresent(t.Context(), db, position)
		require.NoError(t, err)
		assert.True(t, present, position)
	}

	// A binlog file the server does not list, and a GTID set with
	// transactions the server never executed, both start the copy over on
	// resume.
	for _, gone := range []string{"binlog.999999:4", "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"} {
		present, err := PositionIsPresent(t.Context(), db, gone)
		require.NoError(t, err)
		assert.False(t, present, gone)
	}

	_, err = PositionIsPresent(t.Context(), db, "")
	require.Error(t, err)
}
