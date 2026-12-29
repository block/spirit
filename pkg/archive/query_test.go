package archive

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseQuery(t *testing.T) {
	for _, tc := range []struct {
		query   string
		wantErr string
	}{
		{query: "SELECT * FROM t1 WHERE id < 10"},
		{query: "SELECT id FROM t1 WHERE created_at < NOW() - INTERVAL 1 DAY ORDER BY id"},
		{query: "DELETE FROM t1 WHERE id < 10", wantErr: "not a SELECT"},
		{query: "SELECT * FROM t1", wantErr: "no WHERE clause"},
		{query: "SELECT * FROM t1 JOIN t2 USING (id) WHERE id < 10", wantErr: "exactly one table"},
		{query: "SELECT * FROM t1, t2 WHERE t1.id < 10", wantErr: "exactly one table"},
		{query: "SELECT * FROM (SELECT * FROM t1) AS s WHERE id < 10", wantErr: "not a subquery"},
		{query: "SELECT * FROM other.t1 WHERE id < 10"}, // Config.validate checks the schema
		{query: "SELECT * FROM", wantErr: "could not parse"},
		{query: "SELECT * FROM t1 WHERE id < 10 LIMIT 5", wantErr: "LIMIT clause"},
		{query: "SELECT id FROM t1 WHERE id < 10 GROUP BY id", wantErr: "GROUP BY clause"},
		{query: "SELECT * FROM t1 WHERE id < 10 HAVING id > 5", wantErr: "HAVING clause"},
		{query: "WITH t1 AS (SELECT * FROM t1 WHERE tenant = 5) SELECT * FROM t1 WHERE id < 10", wantErr: "WITH clause"},
		{query: "SELECT * FROM t1 PARTITION (p0) WHERE id < 10", wantErr: "named partitions"},
		{query: "SELECT * FROM t1 WHERE id IN (SELECT id FROM t2)", wantErr: "subquery in its WHERE clause"},
		{query: "SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.id = t1.id)", wantErr: "subquery in its WHERE clause"},
		{query: "SELECT * FROM t1 WHERE (SELECT COUNT(*) FROM t2 h WHERE h.note = t1.note) > 0", wantErr: "subquery in its WHERE clause"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			_, err := ParseQuery(tc.query)
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	return db
}

func TestFoldQueryReplacesTimeFunctions(t *testing.T) {
	db := openTestDB(t)
	folded, err := foldQuery(t.Context(), db, "SELECT * FROM t1 WHERE created_at < NOW() - INTERVAL 1 DAY")
	require.NoError(t, err)
	assert.NotContains(t, strings.ToUpper(folded), "NOW()")
	assert.Regexp(t, `DATE_SUB\(TIMESTAMP\((_UTF8MB4)?'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}'\), INTERVAL 1 DAY\)`, folded)
}

// TestFoldQueryReplacesOnlyCalls checks that folding changes the call, not the
// same text in a literal, and leaves calls that read a column.
func TestFoldQueryReplacesOnlyCalls(t *testing.T) {
	db := openTestDB(t)
	folded, err := foldQuery(t.Context(), db, "SELECT * FROM t1 WHERE note = 'NOW()' AND UNIX_TIMESTAMP(created_at) < UNIX_TIMESTAMP() - 60")
	require.NoError(t, err)
	assert.Contains(t, folded, "'NOW()'")
	assert.Contains(t, folded, "UNIX_TIMESTAMP(`created_at`)")
	assert.NotContains(t, folded, "UNIX_TIMESTAMP()")
}

func TestFoldQueryKeepsQueryWithoutTimeFunctions(t *testing.T) {
	db := openTestDB(t)
	query := "SELECT * FROM t1 WHERE id < 10"
	folded, err := foldQuery(t.Context(), db, query)
	require.NoError(t, err)
	assert.Equal(t, query, folded)
}

func TestFoldQueryRejectsUnfoldableFunctions(t *testing.T) {
	db := openTestDB(t)
	_, err := foldQuery(t.Context(), db, "SELECT * FROM t1 WHERE id < RAND() * 100")
	require.ErrorContains(t, err, "rand")
	_, err = foldQuery(t.Context(), db, "SELECT * FROM t1 WHERE note < RANDOM_BYTES(4)")
	assert.ErrorContains(t, err, "random_bytes")
}

func TestQueryIndex(t *testing.T) {
	tt := testutils.NewTestTable(t, "archive_query_index", `CREATE TABLE archive_query_index (
		id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		created_at DATETIME NOT NULL,
		note VARCHAR(20) NOT NULL,
		KEY created_at (created_at)
	)`)
	tt.SeedRows(t, "INSERT INTO archive_query_index (created_at, note) SELECT NOW(), 'a'", 100)

	index, covering, err := QueryIndex(t.Context(), tt.DB, "SELECT * FROM archive_query_index WHERE created_at < '2000-01-01'")
	require.NoError(t, err)
	assert.Equal(t, "created_at", index)
	assert.False(t, covering)

	_, covering, err = QueryIndex(t.Context(), tt.DB, "SELECT COUNT(*) FROM archive_query_index WHERE created_at < '2000-01-01'")
	require.NoError(t, err)
	assert.True(t, covering)

	_, _, err = QueryIndex(t.Context(), tt.DB, "SELECT * FROM archive_query_index WHERE note = 'a'")
	assert.ErrorIs(t, err, ErrNoIndex)
}

// TestQueryIndexRefusesIndexMerge checks that a query MySQL plans as an index
// merge is refused with its own error, rather than walking a key named like
// "union(a,b)".
func TestQueryIndexRefusesIndexMerge(t *testing.T) {
	tt := testutils.NewTestTable(t, "archive_index_merge", `CREATE TABLE archive_index_merge (
		id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
		a INT NOT NULL,
		b INT NOT NULL,
		KEY a (a),
		KEY b (b)
	)`)
	tt.SeedRows(t, "INSERT INTO archive_index_merge (a, b) SELECT FLOOR(RAND() * 100000), FLOOR(RAND() * 100000)", 10000)
	testutils.RunSQL(t, "ANALYZE TABLE archive_index_merge")

	_, _, err := QueryIndex(t.Context(), tt.DB, "SELECT * FROM archive_index_merge WHERE a = 1 OR b = 1")
	require.ErrorContains(t, err, "index merge")
}

func TestNullRejectedColumns(t *testing.T) {
	for _, tc := range []struct {
		where string
		want  []string
	}{
		{where: "a < 5", want: []string{"a"}},
		{where: "5 >= A", want: []string{"a"}},
		{where: "t1.a = b", want: []string{"a", "b"}},
		{where: "(a < 5 AND (b <> 'x')) AND c IS NOT NULL", want: []string{"a", "b", "c"}},
		{where: "a BETWEEN 1 AND 5 AND b NOT IN (1, 2)", want: []string{"a", "b"}},
		{where: "a < TIMESTAMP('2026-01-01 00:00:00') - INTERVAL 1 MONTH", want: []string{"a"}},
		{where: "a IS NULL", want: nil},
		{where: "a <=> 5", want: nil},
		{where: "a < 5 OR b < 5", want: nil},
		{where: "a IS NOT NULL XOR b IS NOT NULL", want: nil}, // true when a is NULL and b is not
		{where: "NOT (a IS NULL)", want: nil},                 // rejects NULL, but is not read
		{where: "IFNULL(a, 0) < 5", want: nil},
	} {
		t.Run(tc.where, func(t *testing.T) {
			stmt, err := ParseQuery("SELECT * FROM t1 WHERE " + tc.where)
			require.NoError(t, err)
			var got []string
			for column := range nullRejectedColumns(stmt.Where) {
				got = append(got, column)
			}
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}
