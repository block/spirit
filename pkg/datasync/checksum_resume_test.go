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
	"github.com/block/spirit/pkg/checksum"
	"github.com/block/spirit/pkg/flags"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// checksumResumeFixture is a source with two tables, t1 spanning several
// chunks, and the sync between it and a target.
type checksumResumeFixture struct {
	t         *testing.T
	src       *mysql.Config
	srcDB     *sql.DB
	tgt       *sql.DB
	sourceDSN string
	targetDSN string
	rows      int
}

func newChecksumResumeFixture(t *testing.T, name string) *checksumResumeFixture {
	t.Helper()
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	src := cfg.Clone()
	src.DBName = name + "_src"
	dest := cfg.Clone()
	dest.DBName = name + "_dest"

	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+src.DBName)
	testutils.RunSQL(t, "CREATE DATABASE "+src.DBName)
	testutils.RunSQL(t, "CREATE TABLE "+src.DBName+".t1 (id INT PRIMARY KEY, val VARCHAR(255))")
	testutils.RunSQL(t, "CREATE TABLE "+src.DBName+".t2 (id INT PRIMARY KEY, val VARCHAR(255))")
	testutils.RunSQL(t, "INSERT INTO "+src.DBName+".t2 VALUES (10,'ten'),(20,'twenty')")
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS "+dest.DBName)

	f := &checksumResumeFixture{t: t, src: src, sourceDSN: src.FormatDSN(), targetDSN: dest.FormatDSN(), rows: 5000}
	f.srcDB, err = sql.Open("block-mysql", f.sourceDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f.srcDB) })
	values := make([]string, 0, f.rows)
	for i := 1; i <= f.rows; i++ {
		values = append(values, fmt.Sprintf("(%d,'v%d')", i, i))
	}
	_, err = f.srcDB.ExecContext(t.Context(), "INSERT INTO t1 VALUES "+strings.Join(values, ","))
	require.NoError(t, err)
	f.tgt, err = sql.Open("block-mysql", f.targetDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(f.tgt) })
	return f
}

func (f *checksumResumeFixture) runner() *Runner {
	r, err := NewRunner(&Sync{
		SourceDSN:     f.sourceDSN,
		TargetDSN:     f.targetDSN,
		Common:        flags.Common{Threads: 2, WriteThreads: 2},
		FlushInterval: 100 * time.Millisecond,
	})
	require.NoError(f.t, err)
	return r
}

// syncAndStop runs a sync through its initial verification and stops it.
func (f *checksumResumeFixture) syncAndStop() {
	r := f.runner()
	h := startRunner(f.t, r)
	h.await(r.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	h.awaitInitialVerification(30 * time.Second)
	h.stop()
}

// stored is the checksum state the target's checkpoint holds.
func (f *checksumResumeFixture) stored() checksumCheckpoint {
	var column string
	require.NoError(f.t, f.tgt.QueryRowContext(f.t.Context(),
		"SELECT IFNULL(checksum_watermark, '') FROM "+syncCheckpointTableName).Scan(&column))
	state, err := decodeChecksumCheckpoint(column)
	require.NoError(f.t, err)
	return state
}

func (f *checksumResumeFixture) store(state checksumCheckpoint) {
	column, err := state.encode()
	require.NoError(f.t, err)
	_, err = f.tgt.ExecContext(f.t.Context(), "UPDATE "+syncCheckpointTableName+" SET checksum_watermark = ?", column)
	require.NoError(f.t, err)
}

// twoChunkWatermark is the watermark a run leaves once it has verified the
// first two chunks of t1.
func (f *checksumResumeFixture) twoChunkWatermark() string {
	f.t.Helper()
	// Keyed as the sync keys its tables: by the source address as well.
	t1 := table.NewTableInfo(f.srcDB, f.src.DBName, "t1")
	t1.Host = f.src.Addr
	require.NoError(f.t, t1.SetInfo(f.t.Context()))
	chunker, err := table.NewChunker(t1, table.ChunkerConfig{})
	require.NoError(f.t, err)
	require.NoError(f.t, chunker.Open())
	defer utils.CloseAndLog(chunker)
	// The first chunk has no lower bound, so the watermark is the second.
	var verified *table.Chunk
	for range 2 {
		verified, err = chunker.Next()
		require.NoError(f.t, err)
		require.NotNil(f.t, verified.UpperBound, "t1 must span more than two chunks")
		chunker.Feedback(verified, time.Millisecond, verified.ChunkSize)
	}
	t1Watermark, err := chunker.GetLowWatermark()
	require.NoError(f.t, err)
	upper, err := strconv.Atoi(verified.UpperBound.Value[0].String())
	require.NoError(f.t, err)
	require.Greater(f.t, upper, 2, "rows 1 and 2 must be below the watermark")
	require.Less(f.t, upper, f.rows, "rows must remain above the watermark")
	watermark, err := json.Marshal(map[string]string{t1.QualifiedName(): t1Watermark})
	require.NoError(f.t, err)
	return string(watermark)
}

func (f *checksumResumeFixture) targetVal(id int) string {
	var v string
	require.NoError(f.t, f.tgt.QueryRowContext(f.t.Context(), "SELECT val FROM t1 WHERE id=?", id).Scan(&v))
	return v
}

// TestSyncResumesTheInitialChecksum: a sync stopped during its initial
// verification resumes the verification at the checkpointed watermark instead
// of starting it again.
//
// The checkpoint is given the state a run stopped after verifying t1's first
// two chunks leaves. While the sync is stopped:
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
// the checker's own rule, and why this test leaves everything above the
// watermark equal.
func TestSyncResumesTheInitialChecksum(t *testing.T) {
	f := newChecksumResumeFixture(t, "sync_ckresume")
	f.syncAndStop()
	done := f.stored()
	require.Equal(t, checksumPhaseContinuous, done.Phase, "a run that finished its initial verification records the clean pass")
	require.False(t, done.FirstCleanPassAt.IsZero())

	f.store(checksumCheckpoint{Phase: checksumPhaseInitial, Watermark: f.twoChunkWatermark()})
	_, err := f.srcDB.ExecContext(t.Context(), "UPDATE t1 SET val='changed while stopped' WHERE id=2")
	require.NoError(t, err)
	_, err = f.tgt.ExecContext(t.Context(), "UPDATE t1 SET val='out of band' WHERE id=1")
	require.NoError(t, err)

	r := f.runner()
	h := startRunner(t, r)
	h.await(r.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	stats := h.awaitInitialVerification(30 * time.Second)
	progress := r.Progress()
	require.True(t, progress.Resume)
	require.Equal(t, checksumPhaseInitial, r.checksumResume.Phase)
	require.NotEmpty(t, progress.Tables)
	for _, tbl := range progress.Tables {
		require.True(t, tbl.IsComplete, "the copy the resume skipped is reported complete: %s", tbl.TableName)
	}
	require.NotNil(t, stats.LastCleanPass)
	require.Equal(t, uint64(1), stats.PassesCompleted, "nothing above the watermark needed a repair")
	require.Positive(t, stats.LastCleanPass.RowsVerified)
	require.Less(t, stats.LastCleanPass.RowsVerified, uint64(f.rows), "the pass started at the watermark")
	require.True(t, stats.LastCleanPass.Resumed, "the pass records that it started at the watermark")
	require.True(t, stats.LastPass.Resumed)
	require.Equal(t, "changed while stopped", f.targetVal(2), "the resumed feed replays a change below the watermark")
	require.Equal(t, "out of band", f.targetVal(1), "the verified prefix is not read again")

	// Continuous verification reads the whole table, so it finds the row the
	// resumed initial verification skipped, and the sync fails rather than
	// repairs. Waiting for that, instead of stopping the sync, keeps the test
	// independent of how soon the continuous pass gets there.
	var runErr error
	select {
	case runErr = <-h.done:
		h.returned, h.runErr, h.reported = true, runErr, true
	case <-time.After(120 * time.Second):
		require.FailNow(t, "continuous verification did not find the out-of-band row")
	}
	require.ErrorIs(t, runErr, checksum.ErrPermanentDivergence)
	h.close()
	require.Equal(t, checksumCheckpoint{Version: checksumCheckpointVersion, Phase: checksumPhaseInitial}, f.stored(),
		"a divergence sends the next run back to a full repairing verification")
}

// TestSyncResumesContinuousVerification: a sync stopped after its first clean
// pass resumes continuous verification at the checkpointed watermark. It
// carries the earlier clean pass, so it is verified from its first moment, and
// it does not repair.
//
// Only a target row below the watermark is changed out of band. A resumed
// pass starts at the watermark, so it completes clean, over fewer rows than
// the table holds, and the pass after it, which starts at the beginning,
// finds the row. A run that ignored the watermark would fail in its first
// pass instead, with no clean pass. Then the sync fails, the checkpoint goes
// back to the initial phase with no watermark, and the next run repairs from
// the beginning.
func TestSyncResumesContinuousVerification(t *testing.T) {
	f := newChecksumResumeFixture(t, "sync_ckresume_cont")
	f.syncAndStop()
	done := f.stored()
	require.Equal(t, checksumPhaseContinuous, done.Phase)

	f.store(checksumCheckpoint{Phase: checksumPhaseContinuous, Watermark: f.twoChunkWatermark(), FirstCleanPassAt: done.FirstCleanPassAt})
	_, err := f.tgt.ExecContext(t.Context(), "UPDATE t1 SET val='out of band' WHERE id=1")
	require.NoError(t, err)

	r := f.runner()
	h := startRunner(t, r)
	h.await(r.ChecksumReady(), 60*time.Second, "ChecksumReady")
	h.await(r.FirstCleanPass(), time.Second, "FirstCleanPass")
	require.Equal(t, checksumPhaseContinuous, r.checksumResume.Phase)
	require.True(t, done.FirstCleanPassAt.Equal(r.ChecksumStats().FirstCleanPassAt), "the run carries the earlier clean pass")
	_, initialDone := r.InitialChecksumStats()
	require.False(t, initialDone, "the repairing initial verification does not run")

	var runErr error
	select {
	case runErr = <-h.done:
		h.returned, h.runErr, h.reported = true, runErr, true
	case <-time.After(120 * time.Second):
		require.FailNow(t, "continuous verification did not find the out-of-band row")
	}
	require.ErrorIs(t, runErr, checksum.ErrPermanentDivergence)
	h.close()
	stats := r.ChecksumStats()
	require.NotNil(t, stats.LastCleanPass, "the resumed pass, which started at the watermark, was clean")
	require.Less(t, stats.LastCleanPass.RowsVerified, uint64(f.rows), "the resumed pass started at the watermark")
	require.True(t, stats.LastCleanPass.Resumed, "the pass records that it started at the watermark")
	require.Equal(t, "out of band", f.targetVal(1), "continuous verification does not repair")
	require.Equal(t, checksumCheckpoint{Version: checksumCheckpointVersion, Phase: checksumPhaseInitial}, f.stored(),
		"a divergence sends the next run back to a full repairing verification")

	// The next run starts at the beginning, so it repairs the row.
	r3 := f.runner()
	h3 := startRunner(t, r3)
	h3.await(r3.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	h3.awaitInitialVerification(30 * time.Second)
	require.Empty(t, r3.checksumResume.Watermark)
	require.Equal(t, "v1", f.targetVal(1))
	h3.stop()
}

// TestSyncVerifiesFromTheStartWhenTheWatermarkIsUnusable: a checkpointed
// watermark the chunker cannot open costs a full repairing verification, not
// the sync.
func TestSyncVerifiesFromTheStartWhenTheWatermarkIsUnusable(t *testing.T) {
	f := newChecksumResumeFixture(t, "sync_ckresume_bad")
	f.syncAndStop()
	t1 := table.NewTableInfo(f.srcDB, f.src.DBName, "t1")
	t1.Host = f.src.Addr
	unusable, err := json.Marshal(map[string]string{t1.QualifiedName(): "not a watermark"})
	require.NoError(t, err)
	f.store(checksumCheckpoint{Phase: checksumPhaseInitial, Watermark: string(unusable)})
	_, err = f.tgt.ExecContext(t.Context(), "UPDATE t1 SET val='out of band' WHERE id=1")
	require.NoError(t, err)

	r := f.runner()
	h := startRunner(t, r)
	h.await(r.FirstCleanPass(), 120*time.Second, "FirstCleanPass")
	h.awaitInitialVerification(30 * time.Second)
	require.Equal(t, "v1", f.targetVal(1), "the verification started at the beginning and repaired")
	h.stop()
	require.Equal(t, checksumPhaseContinuous, f.stored().Phase)
}

func TestChecksumCheckpointEncoding(t *testing.T) {
	column, err := checksumCheckpoint{}.encode()
	require.NoError(t, err)
	require.Empty(t, column, "nothing to resume is stored as an empty column")
	none, err := decodeChecksumCheckpoint("")
	require.NoError(t, err)
	require.Equal(t, checksumCheckpoint{}, none)

	cleanAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, state := range []checksumCheckpoint{
		{Phase: checksumPhaseInitial},
		{Phase: checksumPhaseInitial, Watermark: `{"db.t1":"wm"}`},
		{Phase: checksumPhaseContinuous, Watermark: `{"db.t1":"wm"}`, FirstCleanPassAt: cleanAt},
	} {
		column, err := state.encode()
		require.NoError(t, err)
		got, err := decodeChecksumCheckpoint(column)
		require.NoError(t, err)
		state.Version = checksumCheckpointVersion
		require.Equal(t, state, got)
	}

	// A JSON watermark is embedded as JSON, not escaped into a string.
	column, err = checksumCheckpoint{Phase: checksumPhaseInitial, Watermark: `{"db.t1":"{\"k\":1}"}`}.encode()
	require.NoError(t, err)
	require.JSONEq(t, `{"version":1,"phase":"initial","watermark":{"db.t1":"{\"k\":1}"}}`, column)
	// One that is not JSON, or is a JSON string, is stored as a string.
	for _, watermark := range []string{"wm", `"wm"`} {
		column, err = checksumCheckpoint{Phase: checksumPhaseInitial, Watermark: watermark}.encode()
		require.NoError(t, err)
		got, err := decodeChecksumCheckpoint(column)
		require.NoError(t, err)
		require.Equal(t, watermark, got.Watermark)
	}

	for name, column := range map[string]string{
		"not json":                      `{"db.t1":`,
		"a bare watermark":              `{"db.t1":"wm"}`,
		"another version":               `{"version":2,"phase":"initial"}`,
		"unknown phase":                 `{"version":1,"phase":"done"}`,
		"continuous with no clean pass": `{"version":1,"phase":"continuous"}`,
		"initial with a clean pass":     `{"version":1,"phase":"initial","first_clean_pass_at":"2026-01-02T03:04:05Z"}`,
	} {
		_, err := decodeChecksumCheckpoint(column)
		require.Error(t, err, name)
	}
}

func TestResumableChecksumCheckpoint(t *testing.T) {
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	column, err := checksumCheckpoint{Phase: checksumPhaseInitial, Watermark: "wm"}.encode()
	require.NoError(t, err)
	require.Equal(t, "wm", r.resumableChecksumCheckpoint(column, "pos").Watermark)
	require.Equal(t, checksumCheckpoint{}, r.resumableChecksumCheckpoint(column, ""), "no position to replay from")
	require.Equal(t, checksumCheckpoint{}, r.resumableChecksumCheckpoint("garbage", "pos"), "a column it cannot read starts again")
}

// TestDumpCheckpointRecordsTheChecksumState: the checkpoint row carries the
// state this run resumed from until the checker exists, and a phase change is
// written at once.
func TestDumpCheckpointRecordsTheChecksumState(t *testing.T) {
	_, db := testutils.CreateUniqueTestDatabase(t)
	r, err := NewRunner(&Sync{})
	require.NoError(t, err)
	r.target = applier.Target{DB: db}
	r.copyChunker = table.NewMockChunker("t1", 10)
	r.replClient = &change.MockSource{Pos: "pos-1"}
	require.NoError(t, r.checkpointTbl().Create(t.Context()))
	stored := func() checksumCheckpoint {
		var column string
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT IFNULL(checksum_watermark, '') FROM "+syncCheckpointTableName).Scan(&column))
		state, err := decodeChecksumCheckpoint(column)
		require.NoError(t, err)
		return state
	}

	resumed := checksumCheckpoint{Version: checksumCheckpointVersion, Phase: checksumPhaseInitial, Watermark: "wm"}
	r.checksumState = resumed
	require.NoError(t, r.dumpCheckpoint(t.Context()))
	require.Equal(t, resumed, stored(), "the resumed state is written back before the checker exists")

	reset := checksumCheckpoint{Version: checksumCheckpointVersion, Phase: checksumPhaseInitial}
	r.setChecksumState(t.Context(), reset, false)
	require.Equal(t, reset, stored(), "a phase change is written at once")
	require.NoError(t, r.dumpCheckpoint(t.Context()))
	require.Equal(t, reset, stored(), "and later checkpoints keep it")

	// Once the checker exists, a checkpoint records the verified prefix of
	// its pass in progress, which is what a resume opens the chunker at.
	chunker := table.NewMockChunker("t1", 10)
	config := checksum.NewCheckerDefaultConfig()
	config.Lockless = true
	config.TargetDB = db
	config.Applier = applier.NewSingleTargetForTest(t, db)
	config.Watermark = "3"
	built, err := checksum.NewChecker([]*sql.DB{db}, chunker, []change.Source{&change.MockSource{}}, config)
	require.NoError(t, err)
	checker := built.(*checksum.LocklessChecker)
	require.Equal(t, "3", checker.PassWatermark())
	r.progMu.Lock()
	r.locklessChecker = checker
	r.progMu.Unlock()
	live := checksumCheckpoint{Phase: checksumPhaseContinuous, FirstCleanPassAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	r.setChecksumState(t.Context(), live, true)
	live.Version, live.Watermark = checksumCheckpointVersion, "3"
	require.Equal(t, live, stored(), "the checkpoint records the live pass's watermark")
}
