// Copyright 2026 Block, Inc.

package privs

import (
	"context"
	"database/sql"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
)

// TestDiffConvergesOnMySQL applies Diff's statements to a real account and checks that
// a second Diff against SHOW GRANTS finds nothing. It covers how MySQL stores GRANT
// OPTION: once per level for static privileges and once per dynamic privilege.
func TestDiffConvergesOnMySQL(t *testing.T) {
	// Root can grant dynamic privileges WITH GRANT OPTION.
	db := testutils.OpenAsRoot(t)
	createDiffTestDatabase(t, db)

	tests := []struct {
		name     string
		start    []string
		expected []string
	}{
		{
			name:     "a new account gets static and dynamic privileges WITH GRANT OPTION",
			expected: []string{"GRANT SELECT, PROCESS, CREATE USER, CONNECTION_ADMIN, XA_RECOVER_ADMIN ON *.* TO `privs_diff_user` WITH GRANT OPTION"},
		},
		{
			name:     "grant option is added to held static and dynamic privileges",
			start:    []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user"},
			expected: []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO `privs_diff_user` WITH GRANT OPTION"},
		},
		{
			name:  "a global grant option does not flag a held dynamic privilege",
			start: []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user"},
			expected: []string{
				"GRANT SELECT ON *.* TO `privs_diff_user` WITH GRANT OPTION",
				"GRANT CONNECTION_ADMIN ON *.* TO `privs_diff_user`",
			},
		},
		{
			name:  "a dynamic privilege's grant option does not flag the static privileges",
			start: []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user"},
			expected: []string{
				"GRANT SELECT ON *.* TO `privs_diff_user`",
				"GRANT CONNECTION_ADMIN ON *.* TO `privs_diff_user` WITH GRANT OPTION",
			},
		},
		{
			name:  "grant option is removed from a dynamic privilege only",
			start: []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user WITH GRANT OPTION"},
			expected: []string{
				"GRANT SELECT ON *.* TO `privs_diff_user` WITH GRANT OPTION",
				"GRANT CONNECTION_ADMIN ON *.* TO `privs_diff_user`",
			},
		},
		{
			name:  "grant option is removed from static privileges only",
			start: []string{"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user WITH GRANT OPTION"},
			expected: []string{
				"GRANT SELECT ON *.* TO `privs_diff_user`",
				"GRANT CONNECTION_ADMIN ON *.* TO `privs_diff_user` WITH GRANT OPTION",
			},
		},
		{
			name:     "a database level is cleared of its privileges and grant option",
			start:    []string{"GRANT SELECT ON privs_diff_test.* TO privs_diff_user WITH GRANT OPTION"},
			expected: []string{"GRANT USAGE ON *.* TO `privs_diff_user`"},
		},
		{
			name:     "a table level gains a privilege and grant option next to a column privilege",
			start:    []string{"GRANT SELECT (a) ON privs_diff_test.t TO privs_diff_user"},
			expected: []string{"GRANT SELECT (a), INSERT ON `privs_diff_test`.`t` TO `privs_diff_user` WITH GRANT OPTION"},
		},
		{
			name:     "a procedure gains its grant option",
			start:    []string{"GRANT EXECUTE ON PROCEDURE privs_diff_test.p TO privs_diff_user"},
			expected: []string{"GRANT EXECUTE ON PROCEDURE `privs_diff_test`.`p` TO `privs_diff_user` WITH GRANT OPTION"},
		},
		{
			name:     "a procedure loses its grant option",
			start:    []string{"GRANT EXECUTE ON PROCEDURE privs_diff_test.p TO privs_diff_user WITH GRANT OPTION"},
			expected: []string{"GRANT EXECUTE ON PROCEDURE `privs_diff_test`.`p` TO `privs_diff_user`"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execAll(t.Context(), t, db, "DROP USER IF EXISTS privs_diff_user", "CREATE USER privs_diff_user")
			t.Cleanup(func() { execAll(context.Background(), t, db, "DROP USER IF EXISTS privs_diff_user") })
			execAll(t.Context(), t, db, tt.start...)
			requireConverges(t, db, tt.expected)
		})
	}
}

// createDiffTestDatabase creates a database with a table and a procedure to grant on.
func createDiffTestDatabase(t *testing.T, db *sql.DB) {
	t.Helper()
	execAll(t.Context(), t, db,
		"DROP DATABASE IF EXISTS privs_diff_test",
		"CREATE DATABASE privs_diff_test",
		"CREATE TABLE privs_diff_test.t (a INT, b INT)",
		"CREATE PROCEDURE privs_diff_test.p() SELECT 1",
	)
	// Cleanup runs after t.Context() is canceled.
	t.Cleanup(func() { execAll(context.Background(), t, db, "DROP DATABASE IF EXISTS privs_diff_test") })
}

// requireConverges applies the changes Diff returns, in order, and checks that a second
// Diff finds nothing. It fails if the first Diff finds nothing, so every case exercises
// at least one statement.
func requireConverges(t *testing.T, db *sql.DB, expected []string) {
	t.Helper()
	changes, err := Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.NotEmpty(t, changes)
	for _, c := range changes {
		_, err := db.ExecContext(t.Context(), c.Stmt)
		require.NoError(t, err, c.Stmt)
	}

	changes, err = Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.Empty(t, changes)
}

func execAll(ctx context.Context, t *testing.T, db *sql.DB, stmts ...string) {
	t.Helper()
	for _, stmt := range stmts {
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
}

func showGrants(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SHOW GRANTS FOR privs_diff_user")
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	var grants []string
	for rows.Next() {
		var g string
		require.NoError(t, rows.Scan(&g))
		grants = append(grants, g)
	}
	require.NoError(t, rows.Err())
	return grants
}
