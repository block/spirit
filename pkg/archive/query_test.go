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
		{query: "SELECT * FROM other.t1 WHERE id < 10", wantErr: "without a schema"},
		{query: "SELECT * FROM", wantErr: "could not parse"},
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
	assert.Regexp(t, `DATE_SUB\('\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', INTERVAL 1 DAY\)`, folded)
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
	assert.ErrorContains(t, err, "rand")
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
