package datasync

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// TestSyncResumesTheInitialChecksum: a sync stopped during its initial
// verification resumes the verification at the checkpointed checksum
// watermark instead of starting it again.
//
// The checkpoint is given a watermark covering the first two chunks of t1, as
// a run stopped after verifying them would have left. While the sync is
// stopped:
//
//   - a source row below the watermark changes. The resumed feed replays it,
//     so the target ends up equal without the verification reading it again;
//   - a target row below the watermark is changed out of band. A resume trusts
//     the verified prefix, so the resumed verification does not see it. That,
//     and the pass verifying fewer rows than the table holds, is what makes
//     this test prove the prefix was skipped rather than read again.
//
// A resumed verification that repairs anything runs a second pass, which
// starts at the beginning of the table and so reads the prefix too; that is
// the checker's own rule (see LocklessChecker.ResumeWatermark), and why this
// test leaves everything above the watermark equal.
//
// Once the initial verification has returned, the checkpoint carries no
// checksum watermark: continuous verification is never resumed.
func TestSyncResumesTheInitialChecksum(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = "sync_ckresume_src"
	dest := cfg.Clone()
	dest.DBName = "sync_ckresume_dest"
	sourceDSN := src.FormatDSN()
	targetDSN := dest.FormatDSN()

	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_ckresume_src`)
	testutils.RunSQL(t, `CREATE DATABASE sync_ckresume_src`)
	testutils.RunSQL(t, `CREATE TABLE sync_ckresume_src.t1 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `CREATE TABLE sync_ckresume_src.t2 (id INT PRIMARY KEY, val VARCHAR(255))`)
	testutils.RunSQL(t, `INSERT INTO sync_ckresume_src.t2 VALUES (10,'ten'),(20,'twenty')`)
	testutils.RunSQL(t, `DROP DATABASE IF EXISTS sync_ckresume_dest`)

	srcDB, err := sql.Open("block-mysql", sourceDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(srcDB)
	const rows = 5000
	values := make([]string, 0, rows)
	for i := 1; i <= rows; i++ {
		values = append(values, fmt.Sprintf("(%d,'v%d')", i, i))
	}
	_, err = srcDB.ExecContext(t.Context(), "INSERT INTO t1 VALUES "+strings.Join(values, ","))
	require.NoError(t, err)

	newSync := func() *Sync {
		return &Sync{
			SourceDSN:     sourceDSN,
			TargetDSN:     targetDSN,
			Common:        flags.Common{Threads: 2, WriteThreads: 2},
			FlushInterval: 100 * time.Millisecond,
		}
	}

	// First run: copy, verify, stop.
	r1, err := NewRunner(newSync())
	require.NoError(t, err)
	h1 := startRunner(t, r1)
	h1.await(r1.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	h1.awaitInitialVerification(30 * time.Second)
	h1.stop()

	tgt, err := sql.Open("block-mysql", targetDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(tgt)
	checksumWatermark := func() string {
		var wm string
		require.NoError(t, tgt.QueryRowContext(t.Context(),
			"SELECT IFNULL(checksum_watermark, '') FROM _spirit_sync_checkpoint").Scan(&wm))
		return wm
	}
	require.Empty(t, checksumWatermark(), "a run that finished its initial verification leaves nothing to resume")

	// The watermark a run stopped after verifying t1's first two chunks leaves.
	// Keyed as the sync keys its tables: by the source address as well.
	t1 := table.NewTableInfo(srcDB, "sync_ckresume_src", "t1")
	t1.Host = src.Addr
	require.NoError(t, t1.SetInfo(t.Context()))
	chunker, err := table.NewChunker(t1, table.ChunkerConfig{})
	require.NoError(t, err)
	require.NoError(t, chunker.Open())
	// The first chunk has no lower bound, so the watermark is the second.
	var verified *table.Chunk
	for range 2 {
		verified, err = chunker.Next()
		require.NoError(t, err)
		require.NotNil(t, verified.UpperBound, "t1 must span more than two chunks")
		chunker.Feedback(verified, time.Millisecond, verified.ChunkSize)
	}
	t1Watermark, err := chunker.GetLowWatermark()
	require.NoError(t, err)
	utils.CloseAndLog(chunker)
	upper, err := strconv.Atoi(verified.UpperBound.Value[0].String())
	require.NoError(t, err)
	require.Greater(t, upper, 2, "rows 1 and 2 must be below the watermark")
	require.Less(t, upper, rows, "rows must remain above the watermark")
	watermark, err := json.Marshal(map[string]string{t1.QualifiedName(): t1Watermark})
	require.NoError(t, err)
	_, err = tgt.ExecContext(t.Context(), "UPDATE _spirit_sync_checkpoint SET checksum_watermark = ?", string(watermark))
	require.NoError(t, err)

	// While the sync is stopped.
	_, err = srcDB.ExecContext(t.Context(), "UPDATE t1 SET val='changed while stopped' WHERE id=2")
	require.NoError(t, err)
	_, err = tgt.ExecContext(t.Context(), "UPDATE t1 SET val='out of band' WHERE id=1")
	require.NoError(t, err)

	// Second run: resumes the copy (already complete) and the verification.
	r2, err := NewRunner(newSync())
	require.NoError(t, err)
	h2 := startRunner(t, r2)
	h2.await(r2.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	stats := h2.awaitInitialVerification(30 * time.Second)
	require.True(t, r2.Progress().Resume)
	require.Equal(t, string(watermark), r2.checksumResumeWatermark, "the run resumed the checkpointed verification")
	require.NotNil(t, stats.LastCleanPass)
	require.Equal(t, uint64(1), stats.PassesCompleted, "nothing above the watermark needed a repair")
	require.Positive(t, stats.LastCleanPass.RowsVerified)
	require.Less(t, stats.LastCleanPass.RowsVerified, uint64(rows), "the pass started at the watermark")

	targetVal := func(id int) string {
		var v string
		require.NoError(t, tgt.QueryRowContext(t.Context(), "SELECT val FROM t1 WHERE id=?", id).Scan(&v))
		return v
	}
	require.Equal(t, "changed while stopped", targetVal(2), "the resumed feed replays a change below the watermark")
	require.Equal(t, "out of band", targetVal(1), "the verified prefix is not read again")

	h2.stop()
	require.Empty(t, checksumWatermark(), "continuous verification is never resumed")
}

// TestChecksumCheckpointWatermark: what a checkpoint records as the checksum
// watermark, before the checker exists and after the initial verification.
func TestChecksumCheckpointWatermark(t *testing.T) {
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	require.Empty(t, r.checksumCheckpointWatermark(), "a fresh sync has nothing to record before verifying")

	r.checksumResumeWatermark = `{"db.t1":"wm"}`
	require.JSONEq(t, `{"db.t1":"wm"}`, r.checksumCheckpointWatermark(),
		"a resumed watermark is written back until the checker is built")

	r.checksumContinuous.Store(true)
	require.Empty(t, r.checksumCheckpointWatermark(), "nothing is recorded once continuous verification starts")
}

// TestResumableChecksumWatermark: the checksum watermark is evidence only
// alongside the change-feed position that replays every later change onto the
// target. A checkpoint without one starts verification again.
func TestResumableChecksumWatermark(t *testing.T) {
	require.Equal(t, "wm", resumableChecksumWatermark("wm", "pos"))
	require.Empty(t, resumableChecksumWatermark("wm", ""), "no position to replay from")
	require.Empty(t, resumableChecksumWatermark("", "pos"))
}

// TestDumpCheckpointRecordsTheChecksumWatermark: the checkpoint row carries
// what checksumCheckpointWatermark reports, and stops carrying it once
// clearChecksumWatermark has run.
func TestDumpCheckpointRecordsTheChecksumWatermark(t *testing.T) {
	_, db := testutils.CreateUniqueTestDatabase(t)
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	r.target = applier.Target{DB: db}
	r.copyChunker = table.NewMockChunker("t1", 10)
	r.replClient = &change.MockSource{Pos: "pos-1"}
	require.NoError(t, r.checkpointTbl().Create(t.Context()))

	stored := func() string {
		var wm string
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT IFNULL(checksum_watermark, '') FROM "+syncCheckpointTableName).Scan(&wm))
		return wm
	}

	r.checksumResumeWatermark = `{"db.t1":"wm"}`
	require.NoError(t, r.dumpCheckpoint(t.Context()))
	require.JSONEq(t, `{"db.t1":"wm"}`, stored(), "the resumed watermark is written back before the checker exists")

	require.NoError(t, r.clearChecksumWatermark(t.Context()))
	require.Empty(t, stored(), "clearing writes a checkpoint without it")
	require.NoError(t, r.dumpCheckpoint(t.Context()))
	require.Empty(t, stored(), "and later checkpoints do not bring it back")
}
