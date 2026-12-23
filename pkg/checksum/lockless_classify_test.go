package checksum

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"

	mysql "github.com/block/mysql"
	"github.com/block/spirit/pkg/applier"
	"github.com/block/spirit/pkg/change"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

// newClassifyFixture creates a source table and its _new copy, which the caller
// makes diverge, and a chunk covering the whole table.
func newClassifyFixture(t *testing.T, name string) (*testutils.TestTable, *table.Chunk) {
	t.Helper()
	tt := testutils.NewTestTable(t, name, "CREATE TABLE "+name+" (id INT NOT NULL PRIMARY KEY, v VARCHAR(20) NOT NULL)")
	testutils.RunSQL(t, "CREATE TABLE _"+name+"_new LIKE "+name)
	testutils.RunSQL(t, "INSERT INTO "+name+" VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')")
	testutils.RunSQL(t, "INSERT INTO _"+name+"_new SELECT * FROM "+name)
	return tt, wholeTableChunk(t, tt.DB, name)
}

// wholeTableChunk returns a chunk covering every row of name and _name_new.
func wholeTableChunk(t *testing.T, db *sql.DB, name string) *table.Chunk {
	t.Helper()
	src := table.NewTableInfo(db, "test", name)
	require.NoError(t, src.SetInfo(t.Context()))
	dst := table.NewTableInfo(db, "test", "_"+name+"_new")
	require.NoError(t, dst.SetInfo(t.Context()))
	return &table.Chunk{
		Key:           src.KeyColumns,
		Table:         src,
		NewTable:      dst,
		ColumnMapping: table.NewColumnMapping(src, dst, nil),
	}
}

// Rows are matched on the key as the checksum casts it. An ALTER that changes
// how the key renders must still match each row with itself; matched on the
// raw key text, a wrong value would read as a row missing on each side, which
// is what the visibility race leaves.
func TestDiffRowsMatchesKeyAcrossRenderChange(t *testing.T) {
	tt := testutils.NewTestTable(t, "classifykey", "CREATE TABLE classifykey (id DECIMAL(10,1) NOT NULL PRIMARY KEY, v VARCHAR(20) NOT NULL)")
	testutils.RunSQL(t, "CREATE TABLE _classifykey_new (id DECIMAL(10,2) NOT NULL PRIMARY KEY, v VARCHAR(20) NOT NULL)")
	testutils.RunSQL(t, "INSERT INTO classifykey VALUES (1.5, 'a'), (2.5, 'b')")
	testutils.RunSQL(t, "INSERT INTO _classifykey_new VALUES (1.5, 'a'), (2.5, 'wrong')")

	diffs, err := diffRows(t.Context(), tt.DB, wholeTableChunk(t, tt.DB, "classifykey"))
	require.NoError(t, err)
	require.Len(t, diffs.rows, 1, "only the row with the wrong value differs")
	require.Equal(t, "2.50", diffs.rows[0].pk)
	require.Equal(t, rowValueMismatch, diffs.rows[0].kind)
}

// Each way a row can diverge is counted as its own kind, so a test can accept
// the rows the change feed's visibility race loses (missing on the target, or
// left behind on it) without accepting a wrong value.
func TestDivergenceInspectorClassifiesRows(t *testing.T) {
	tt, chunk := newClassifyFixture(t, "classifyrows")
	testutils.RunSQL(t, "DELETE FROM _classifyrows_new WHERE id = 2")
	testutils.RunSQL(t, "INSERT INTO _classifyrows_new VALUES (9, 'only on target')")
	testutils.RunSQL(t, "UPDATE _classifyrows_new SET v = 'wrong' WHERE id = 4")

	drains := 0
	drain := func(context.Context) error { drains++; return nil }
	diffs, classified, err := newDivergenceInspector(tt.DB, drain, slog.Default()).inspect(t.Context(), chunk, nil)
	require.NoError(t, err)
	require.True(t, classified, "the source did not change, so the snapshot matches its reference")
	require.Equal(t, 1, drains, "with no reference the inspector drains once after reading one")

	var counters confirmedRowCounters
	counters.record(diffs, classified)
	require.Equal(t, ConfirmedRowDifferences{
		Classified:      1,
		MissingOnTarget: 1,
		MissingOnSource: 1,
		ValueMismatches: 1,
	}, counters.snapshot())
}

// A reference the caller confirmed on is used as is: when the source still
// matches it, the inspector reads one snapshot and does not drain again.
func TestDivergenceInspectorUsesCallerReference(t *testing.T) {
	tt, chunk := newClassifyFixture(t, "classifyref")
	testutils.RunSQL(t, "DELETE FROM _classifyref_new WHERE id = 5")
	crc, _, count, _, err := readChunkCRC(t.Context(), []*sql.DB{tt.DB}, nil, chunk)
	require.NoError(t, err)

	drain := func(context.Context) error {
		t.Error("the caller already drained against this reference")
		return nil
	}
	diffs, classified, err := newDivergenceInspector(tt.DB, drain, slog.Default()).inspect(t.Context(), chunk, &chunkSig{crc: crc, count: count})
	require.NoError(t, err)
	require.True(t, classified)
	require.Equal(t, uint64(1), diffs.count(rowMissingOnTarget))
}

// A source that changes across every drain never settles, so its rows cannot
// be told apart from apply lag: the divergence is recorded as unclassified, and
// none of its rows is counted, not even as a value mismatch.
func TestDivergenceInspectorUnsettledSourceIsUnclassified(t *testing.T) {
	tt, chunk := newClassifyFixture(t, "classifyhot")
	next := 100
	drain := func(ctx context.Context) error {
		next++
		_, err := tt.DB.ExecContext(ctx, "UPDATE classifyhot SET v = ? WHERE id = 1", next)
		return err
	}
	diffs, classified, err := newDivergenceInspector(tt.DB, drain, slog.Default()).inspect(t.Context(), chunk, nil)
	require.NoError(t, err)
	require.False(t, classified)

	var counters confirmedRowCounters
	counters.record(diffs, classified)
	require.Equal(t, ConfirmedRowDifferences{Unclassified: 1}, counters.snapshot())
}

// A confirmed divergence the lockless checker repairs reaches Stats classified
// by row: executeWork hands the inspector the source signature it confirmed
// the divergence on, and the counts are read before the repair rewrites the
// range.
func TestLocklessRunReportsConfirmedRows(t *testing.T) {
	tt, chunk := newClassifyFixture(t, "classifyrun")
	testutils.RunSQL(t, "CREATE TABLE IF NOT EXISTS _classifyrun_chkpnt (a INT)") // for binlog advancement
	testutils.RunSQL(t, "DELETE FROM _classifyrun_new WHERE id = 2")
	testutils.RunSQL(t, "INSERT INTO _classifyrun_new VALUES (9, 'only on target')")
	testutils.RunSQL(t, "UPDATE _classifyrun_new SET v = 'wrong' WHERE id = 4")

	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	feed := change.NewBinlogClient(tt.DB, cfg.Addr, cfg.User, cfg.Passwd, applier.NewSingleTargetForTest(t, tt.DB), change.NewClientDefaultConfig())
	defer feed.Close()
	chunker, err := table.NewChunker(chunk.Table, table.ChunkerConfig{NewTable: chunk.NewTable})
	require.NoError(t, err)
	require.NoError(t, feed.AddSubscription(chunk.Table, chunk.NewTable, chunker))
	require.NoError(t, feed.Start(t.Context()))
	require.NoError(t, chunker.Open())

	checkerConfig := newTestCheckerConfig(t, tt.DB)
	checkerConfig.Lockless = true
	checker, err := NewChecker([]*sql.DB{tt.DB}, chunker, []change.Source{feed}, checkerConfig)
	require.NoError(t, err)
	lockless, ok := checker.(*LocklessChecker)
	require.True(t, ok)
	require.NoError(t, lockless.Run(t.Context()), "Run repairs the divergence")

	stats := lockless.Stats()
	require.Equal(t, uint64(1), stats.ConfirmedDifferences)
	require.Equal(t, ConfirmedRowDifferences{
		Classified:      1,
		MissingOnTarget: 1,
		MissingOnSource: 1,
		ValueMismatches: 1,
	}, stats.ConfirmedRows)
}

// A divergence the inspector cannot read row by row is still recorded, as
// unclassified, so a caller that accepts only classified differences fails
// closed: across servers there is no snapshot that holds both sides, and an
// inspection that fails has no rows.
func TestLocklessUnreadableDivergenceIsUnclassified(t *testing.T) {
	tt, chunk := newClassifyFixture(t, "classifyunread")
	cfg := NewCheckerDefaultConfig()
	applySharedDefaults(cfg)

	crossServer := newLocklessChecker([]*sql.DB{tt.DB}, []*sql.DB{{}}, nil, nil, nil, cfg)
	crossServer.logRowDifferences(t.Context(), chunk, nil, "test")
	require.Equal(t, ConfirmedRowDifferences{Unclassified: 1}, crossServer.confirmedRows.snapshot())

	sameServer := newLocklessChecker([]*sql.DB{tt.DB}, []*sql.DB{tt.DB}, nil, nil, nil, cfg)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	sameServer.logRowDifferences(canceled, chunk, nil, "test")
	require.Equal(t, ConfirmedRowDifferences{Unclassified: 1}, sameServer.confirmedRows.snapshot())
}
