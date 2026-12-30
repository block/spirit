// Copyright 2026 Block, Inc.

package privs

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/block/spirit/pkg/parser/mysql"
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
		{
			name:     "a new account gets ALL at every level below global",
			expected: allBelowGlobal("WITH GRANT OPTION"),
		},
		{
			name:     "ALL at every level below global is reduced to one privilege",
			start:    allBelowGlobal("WITH GRANT OPTION"),
			expected: []string{"GRANT SELECT ON `privs_diff_test`.* TO `privs_diff_user`"},
		},
		{
			name: "one privilege per level is completed to ALL",
			start: []string{
				"GRANT SELECT ON privs_diff_test.* TO privs_diff_user",
				"GRANT SELECT (a), INSERT ON privs_diff_test.t TO privs_diff_user",
				"GRANT EXECUTE ON PROCEDURE privs_diff_test.p TO privs_diff_user",
				"GRANT ALTER ROUTINE ON FUNCTION privs_diff_test.f TO privs_diff_user",
			},
			expected: allBelowGlobal(""),
		},
		{
			name: "revoking ALL on a table keeps an expected column privilege",
			start: []string{
				"GRANT ALL ON privs_diff_test.t TO privs_diff_user",
				"GRANT SELECT (a), INSERT (b) ON privs_diff_test.t TO privs_diff_user",
			},
			expected: []string{"GRANT SELECT (a), DELETE ON `privs_diff_test`.`t` TO `privs_diff_user`"},
		},
		{
			name:  "ALL on a table together with a column privilege",
			start: []string{"GRANT SELECT ON privs_diff_test.t TO privs_diff_user"},
			expected: []string{
				"GRANT ALL PRIVILEGES ON `privs_diff_test`.`t` TO `privs_diff_user`",
				"GRANT SELECT (a) ON `privs_diff_test`.`t` TO `privs_diff_user`",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createDiffTestUser(t, db)
			execAll(t.Context(), t, db, tt.start...)
			requireConverges(t, db, tt.expected)
		})
	}
}

// TestDiffConvergesOnMySQLForRoles is TestDiffConvergesOnMySQL for roles.
func TestDiffConvergesOnMySQLForRoles(t *testing.T) {
	db := testutils.OpenAsRoot(t)
	createDiffTestAccounts(t, db, "ROLE", "privs_diff_a", "privs_diff_b")
	tests := []struct {
		name     string
		start    []string
		expected []string
	}{
		{
			name: "a new account gets a role with and a role without the admin option",
			expected: []string{
				"GRANT privs_diff_a TO privs_diff_user WITH ADMIN OPTION",
				"GRANT privs_diff_b TO privs_diff_user",
			},
		},
		{
			name:     "a held role gains the admin option",
			start:    []string{"GRANT privs_diff_a TO privs_diff_user"},
			expected: []string{"GRANT privs_diff_a TO privs_diff_user WITH ADMIN OPTION"},
		},
		{
			name:     "a role with the admin option is revoked",
			start:    []string{"GRANT privs_diff_a TO privs_diff_user WITH ADMIN OPTION"},
			expected: []string{"GRANT USAGE ON *.* TO privs_diff_user"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createDiffTestUser(t, db)
			execAll(t.Context(), t, db, tt.start...)
			requireConverges(t, db, tt.expected)
		})
	}
}

// TestRemovingAdminOptionIsUnsafeOnMySQL checks both reasons that diffRoles gives for
// returning an error. If a server version makes either way safe, Diff can use it.
func TestRemovingAdminOptionIsUnsafeOnMySQL(t *testing.T) {
	db := testutils.OpenAsRoot(t)
	createDiffTestAccounts(t, db, "ROLE", "privs_diff_a")
	createDiffTestUser(t, db)
	withOption := "GRANT `privs_diff_a`@`%` TO `privs_diff_user`@`%` WITH ADMIN OPTION"
	execAll(t.Context(), t, db, withOption, "SET DEFAULT ROLE privs_diff_a TO privs_diff_user")

	execAll(t.Context(), t, db, "GRANT privs_diff_a TO privs_diff_user", "FLUSH PRIVILEGES")
	require.Contains(t, showGrants(t, db), withOption, "granting again should not remove the option for good")

	defaultRoles := func() (n int) {
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM mysql.default_roles WHERE USER = 'privs_diff_user'").Scan(&n))
		return n
	}
	require.Equal(t, 1, defaultRoles())
	execAll(t.Context(), t, db, "REVOKE privs_diff_a FROM privs_diff_user", "GRANT privs_diff_a TO privs_diff_user")
	require.Equal(t, 0, defaultRoles(), "revoking and granting again should lose the default role")
}

// TestDiffConvergesOnMySQLForProxies is TestDiffConvergesOnMySQL for GRANT PROXY.
func TestDiffConvergesOnMySQLForProxies(t *testing.T) {
	// Needs PROXY on ''@'' WITH GRANT OPTION, which compose/bootstrap.sql grants.
	db := testutils.OpenAsRoot(t)
	createDiffTestAccounts(t, db, "USER", "privs_diff_a", "privs_diff_b@localhost")
	tests := []struct {
		name     string
		start    []string
		expected []string
	}{
		{
			name: "a new account gets proxies without the grant option",
			expected: []string{
				"GRANT PROXY ON privs_diff_a TO privs_diff_user",
				"GRANT PROXY ON privs_diff_b@LOCALHOST TO privs_diff_user",
				"GRANT PROXY ON ''@'' TO privs_diff_user",
			},
		},
		{
			name: "a proxy WITH GRANT OPTION does not leave a global grant option",
			expected: []string{
				"GRANT SELECT, CONNECTION_ADMIN ON *.* TO privs_diff_user",
				"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION",
			},
		},
		{
			name: "a proxy WITH GRANT OPTION next to a grantable dynamic privilege",
			expected: []string{
				"GRANT CONNECTION_ADMIN ON *.* TO privs_diff_user WITH GRANT OPTION",
				"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION",
			},
		},
		{
			name: "a proxy WITH GRANT OPTION next to an expected global grant option",
			expected: []string{
				"GRANT SELECT ON *.* TO privs_diff_user WITH GRANT OPTION",
				"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION",
			},
		},
		{
			name:     "a held proxy gains the grant option",
			start:    []string{"GRANT PROXY ON privs_diff_a TO privs_diff_user"},
			expected: []string{"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION"},
		},
		{
			name:     "a held proxy loses the grant option",
			start:    []string{"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION"},
			expected: []string{"GRANT PROXY ON privs_diff_a TO privs_diff_user"},
		},
		{
			name: "extra proxies are revoked and the global grant option is kept",
			start: []string{
				"GRANT SELECT ON *.* TO privs_diff_user WITH GRANT OPTION",
				"GRANT PROXY ON privs_diff_a TO privs_diff_user WITH GRANT OPTION",
				"GRANT PROXY ON ''@'' TO privs_diff_user",
			},
			expected: []string{"GRANT SELECT ON *.* TO privs_diff_user WITH GRANT OPTION"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			createDiffTestUser(t, db)
			execAll(t.Context(), t, db, tt.start...)
			requireConverges(t, db, tt.expected)
		})
	}
}

// TestAllPrivilegesListsMatchMySQL checks that the lists ALL PRIVILEGES is expanded to
// are what the server under test means by ALL. A list that is too long fails to grant,
// and one that is too short does not read back as ALL PRIVILEGES.
func TestAllPrivilegesListsMatchMySQL(t *testing.T) {
	db := testutils.OpenAsRoot(t)
	createDiffTestDatabase(t, db)
	tests := []struct {
		name     string
		list     mysql.Privileges
		on       string
		readBack string // what SHOW GRANTS lists for ALL at this level
	}{
		{name: "database", list: mysql.AllDBPrivs, on: "`privs_diff_test`.*", readBack: "ALL PRIVILEGES"},
		{name: "table", list: mysql.AllTablePrivs, on: "`privs_diff_test`.`t`", readBack: "ALL PRIVILEGES"},
		// SHOW GRANTS never abbreviates routine privileges to ALL PRIVILEGES.
		{name: "procedure", list: mysql.AllRoutinePrivs, on: "PROCEDURE `privs_diff_test`.`p`", readBack: "EXECUTE, ALTER ROUTINE"},
		{name: "function", list: mysql.AllRoutinePrivs, on: "FUNCTION `privs_diff_test`.`f`", readBack: "EXECUTE, ALTER ROUTINE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, privs := range []string{"ALL PRIVILEGES", joinPrivs(tt.list)} {
				createDiffTestUser(t, db)
				execAll(t.Context(), t, db, "GRANT "+privs+" ON "+tt.on+" TO privs_diff_user")
				require.Equal(t, []string{
					"GRANT USAGE ON *.* TO `privs_diff_user`@`%`",
					"GRANT " + tt.readBack + " ON " + tt.on + " TO `privs_diff_user`@`%`",
				}, showGrants(t, db), privs)
			}
		})
	}
}

// TestAllPrivilegesOnLibraryMatchesMySQL is TestAllPrivilegesListsMatchMySQL for
// libraries, which older servers do not have.
func TestAllPrivilegesOnLibraryMatchesMySQL(t *testing.T) {
	testutils.SkipBeforeMySQLVersion(t, "9.2.0", "CREATE LIBRARY was added in MySQL 9.2")
	db := testutils.OpenAsRoot(t)
	createDiffTestDatabase(t, db)
	execAll(t.Context(), t, db, "CREATE LIBRARY privs_diff_test.l LANGUAGE JAVASCRIPT AS 'export function f() { return 1 }'")
	for _, privs := range []string{"ALL PRIVILEGES", joinPrivs(mysql.AllRoutinePrivs)} {
		createDiffTestUser(t, db)
		execAll(t.Context(), t, db, "GRANT "+privs+" ON LIBRARY privs_diff_test.l TO privs_diff_user")
		require.Equal(t, []string{
			"GRANT USAGE ON *.* TO `privs_diff_user`@`%`",
			"GRANT EXECUTE, ALTER ROUTINE ON LIBRARY `privs_diff_test`.`l` TO `privs_diff_user`@`%`",
		}, showGrants(t, db), privs)
		// DROP USER leaves library grants in the server's memory until FLUSH PRIVILEGES
		// (seen on 9.7 and 26.7), and an account created later with the same name gets
		// them, so revoke them before the user is replaced.
		requireConverges(t, db, []string{"GRANT USAGE ON *.* TO `privs_diff_user`"})
	}
}

// TestDiffFindsColumnsHiddenByAll covers the case that needs a second Diff: SHOW GRANTS
// lists the column privilege only once the account no longer has ALL PRIVILEGES.
func TestDiffFindsColumnsHiddenByAll(t *testing.T) {
	db := testutils.OpenAsRoot(t)
	createDiffTestDatabase(t, db)
	createDiffTestUser(t, db)
	execAll(t.Context(), t, db,
		"GRANT ALL ON privs_diff_test.t TO privs_diff_user",
		"GRANT SELECT (a) ON privs_diff_test.t TO privs_diff_user",
	)
	expected := []string{"GRANT SELECT ON `privs_diff_test`.`t` TO `privs_diff_user`"}

	changes, err := Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.Len(t, changes, len(mysql.AllTablePrivs)-1)
	applyChanges(t, db, changes)

	changes, err = Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.Equal(t, []Change{{
		Description: "Has extra privilege: Select (`a`) on `privs_diff_test`.`t`",
		Stmt:        "REVOKE Select (`a`) ON `privs_diff_test`.`t` FROM `privs_diff_user`@`%`",
	}}, changes)
	applyChanges(t, db, changes)

	changes, err = Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.Empty(t, changes)
}

// allBelowGlobal returns a grant of ALL PRIVILEGES on the test database and on each object that
// createDiffTestDatabase creates in it, each ending in suffix.
func allBelowGlobal(suffix string) []string {
	var grants []string
	for _, on := range []string{
		"`privs_diff_test`.*",
		"`privs_diff_test`.`t`",
		"PROCEDURE `privs_diff_test`.`p`",
		"FUNCTION `privs_diff_test`.`f`",
	} {
		grants = append(grants, "GRANT ALL PRIVILEGES ON "+on+" TO `privs_diff_user` "+suffix)
	}
	return grants
}

func joinPrivs(privs mysql.Privileges) string {
	names := make([]string, 0, len(privs))
	for _, p := range privs {
		names = append(names, p.String())
	}
	return strings.Join(names, ", ")
}

// createDiffTestUser creates privs_diff_user without privileges, replacing any earlier one.
func createDiffTestUser(t *testing.T, db *sql.DB) {
	t.Helper()
	execAll(t.Context(), t, db, "DROP USER IF EXISTS privs_diff_user", "CREATE USER privs_diff_user")
	t.Cleanup(func() { execAll(context.Background(), t, db, "DROP USER IF EXISTS privs_diff_user") })
}

// createDiffTestAccounts creates roles or users, as kind says, for the tests to grant.
func createDiffTestAccounts(t *testing.T, db *sql.DB, kind string, names ...string) {
	t.Helper()
	for _, name := range names {
		execAll(t.Context(), t, db, "DROP USER IF EXISTS "+name, "CREATE "+kind+" "+name)
		t.Cleanup(func() { execAll(context.Background(), t, db, "DROP USER IF EXISTS "+name) })
	}
}

// createDiffTestDatabase creates a database with a table and routines to grant on.
func createDiffTestDatabase(t *testing.T, db *sql.DB) {
	t.Helper()
	execAll(t.Context(), t, db,
		"DROP DATABASE IF EXISTS privs_diff_test",
		"CREATE DATABASE privs_diff_test",
		"CREATE TABLE privs_diff_test.t (a INT, b INT)",
		"CREATE PROCEDURE privs_diff_test.p() SELECT 1",
		"CREATE FUNCTION privs_diff_test.f() RETURNS INT DETERMINISTIC RETURN 1",
	)
	// Cleanup runs after t.Context() is canceled.
	t.Cleanup(func() { execAll(context.Background(), t, db, "DROP DATABASE IF EXISTS privs_diff_test") })
}

// requireConverges applies the changes Diff returns, in order, and checks that a second
// Diff finds nothing. It fails if the first Diff finds nothing, so every case exercises
// at least one statement. The privileges are reloaded from the grant tables in between,
// because SHOW GRANTS can report a change that MySQL made only in memory.
func requireConverges(t *testing.T, db *sql.DB, expected []string) {
	t.Helper()
	changes, err := Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.NotEmpty(t, changes)
	applyChanges(t, db, changes)
	execAll(t.Context(), t, db, "FLUSH PRIVILEGES")

	changes, err = Diff(expected, showGrants(t, db))
	require.NoError(t, err)
	require.Empty(t, changes)
}

func applyChanges(t *testing.T, db *sql.DB, changes []Change) {
	t.Helper()
	for _, c := range changes {
		execAll(t.Context(), t, db, c.Stmt)
	}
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
