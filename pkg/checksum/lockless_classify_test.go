package checksum

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"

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

	src := table.NewTableInfo(tt.DB, "test", name)
	require.NoError(t, src.SetInfo(t.Context()))
	dst := table.NewTableInfo(tt.DB, "test", "_"+name+"_new")
	require.NoError(t, dst.SetInfo(t.Context()))
	return tt, &table.Chunk{
		Key:           src.KeyColumns,
		Table:         src,
		NewTable:      dst,
		ColumnMapping: table.NewColumnMapping(src, dst, nil),
	}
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
