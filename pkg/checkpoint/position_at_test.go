package checkpoint_test

import (
	"testing"
	"time"

	"github.com/block/spirit/pkg/checkpoint"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/stretchr/testify/require"
)

// TestPositionAtRoundTrips writes a checkpoint with the commit time of its
// position and reads the same time back. A record without one reads back zero.
func TestPositionAtRoundTrips(t *testing.T) {
	db, schema := setup(t)
	const name = "_ckpt_test_position_at"
	tbl := checkpoint.NewTable(db, name, checkpoint.Transient)
	t.Cleanup(func() { _ = dbconn.Exec(t.Context(), db, "DROP TABLE IF EXISTS %n.%n", schema, name) })
	require.NoError(t, tbl.Create(t.Context()))

	positionAt := time.Date(2026, 12, 18, 9, 30, 15, 0, time.UTC)
	require.NoError(t, tbl.Write(t.Context(), checkpoint.Record{Position: "binlog.000007:1234", PositionAt: positionAt}))
	got, err := tbl.ReadLatest(t.Context())
	require.NoError(t, err)
	require.Equal(t, "binlog.000007:1234", got.Position)
	require.True(t, positionAt.Equal(got.PositionAt), "got %s", got.PositionAt)

	require.NoError(t, tbl.Write(t.Context(), checkpoint.Record{Position: "binlog.000007:5678"}))
	got, err = tbl.ReadLatest(t.Context())
	require.NoError(t, err)
	require.True(t, got.PositionAt.IsZero())
}

// TestTableWithoutPositionAtStaysUsable resumes against a checkpoint table
// created before position_at existed, as happens when Spirit is upgraded while
// a migration is stopped. The table still reads, and writes still land, without
// the commit time.
func TestTableWithoutPositionAtStaysUsable(t *testing.T) {
	db, schema := setup(t)
	const name = "_ckpt_test_no_position_at"
	t.Cleanup(func() { _ = dbconn.Exec(t.Context(), db, "DROP TABLE IF EXISTS %n.%n", schema, name) })
	require.NoError(t, dbconn.Exec(t.Context(), db, "DROP TABLE IF EXISTS %n", name))
	require.NoError(t, dbconn.Exec(t.Context(), db, `CREATE TABLE %n (
		id int NOT NULL AUTO_INCREMENT PRIMARY KEY,
		copier_watermark TEXT,
		checksum_watermark TEXT,
		binlog_position TEXT,
		statement TEXT,
		original_table_name VARCHAR(64) NOT NULL DEFAULT '',
		move_phase VARCHAR(32) NOT NULL DEFAULT '',
		cutover_at TEXT,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`, name))
	require.NoError(t, dbconn.Exec(t.Context(), db,
		"INSERT INTO %n (id, copier_watermark, checksum_watermark, binlog_position, statement, cutover_at) VALUES (1, 'cw-old', '', 'binlog.000003:99', '', '')", name))

	tbl := checkpoint.NewTable(db, name, checkpoint.Transient)
	got, err := tbl.ReadLatest(t.Context())
	require.NoError(t, err)
	require.Equal(t, "cw-old", got.CopierWatermark)
	require.Equal(t, "binlog.000003:99", got.Position)
	require.True(t, got.PositionAt.IsZero())

	for _, watermark := range []string{"cw-new", "cw-newer"} {
		require.NoError(t, tbl.Write(t.Context(), checkpoint.Record{
			CopierWatermark: watermark,
			Position:        "binlog.000004:7",
			PositionAt:      time.Now(),
		}))
		got, err = tbl.ReadLatest(t.Context())
		require.NoError(t, err)
		require.Equal(t, watermark, got.CopierWatermark)
		require.Equal(t, "binlog.000004:7", got.Position)
		require.True(t, got.PositionAt.IsZero())
	}
}

// TestWriteToMissingTableKeepsPositionAt writes to a checkpoint table that does
// not exist yet. The write fails as a missing table, and once the table is
// created, later writes on the same handle still store the commit time.
func TestWriteToMissingTableKeepsPositionAt(t *testing.T) {
	db, schema := setup(t)
	const name = "_ckpt_test_position_at_missing"
	t.Cleanup(func() { _ = dbconn.Exec(t.Context(), db, "DROP TABLE IF EXISTS %n.%n", schema, name) })
	require.NoError(t, dbconn.Exec(t.Context(), db, "DROP TABLE IF EXISTS %n", name))

	tbl := checkpoint.NewTable(db, name, checkpoint.Transient)
	positionAt := time.Date(2026, 12, 18, 9, 30, 15, 0, time.UTC)
	rec := checkpoint.Record{Position: "binlog.000007:1234", PositionAt: positionAt}
	err := tbl.Write(t.Context(), rec)
	require.True(t, checkpoint.IsIncompatible(err), "a write to a missing table fails as one: %v", err)

	require.NoError(t, tbl.Create(t.Context()))
	require.NoError(t, tbl.Write(t.Context(), rec))
	got, err := tbl.ReadLatest(t.Context())
	require.NoError(t, err)
	require.True(t, positionAt.Equal(got.PositionAt), "got %s", got.PositionAt)
}
