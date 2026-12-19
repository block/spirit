package check

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReferencesPrivilege creates a child table whose foreign key references
// a parent the user holds no REFERENCES on. The check refuses it, MySQL
// refuses it too with error 1142, and each grant that confers REFERENCES on
// the parent lets it through. A column-level REFERENCES on the referenced
// column is refused by both. Database-level and global grants apply to a
// session opened after them, so each case opens its own connection.
func TestReferencesPrivilege(t *testing.T) {
	config, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	config.User = "root" // needs grant privilege
	rootDB, err := sql.Open("block-mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s", config.User, config.Passwd, config.Addr, config.DBName))
	require.NoError(t, err)
	// Closed by a cleanup registered before the one that drops the test's
	// tables and user, so the drops run while the connection is still open.
	t.Cleanup(func() { utils.CloseAndLog(rootDB) })

	const user = "testrefsprivuser"
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS refpriv_child",
		"DROP TABLE IF EXISTS refpriv_parent",
		"CREATE TABLE refpriv_parent (id BIGINT NOT NULL PRIMARY KEY)",
		"DROP USER IF EXISTS " + user,
		"CREATE USER " + user,
		"GRANT SELECT, INSERT, CREATE, DROP ON test.* TO " + user,
	} {
		_, err = rootDB.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP TABLE IF EXISTS refpriv_child", "DROP TABLE IF EXISTS refpriv_parent", "DROP USER IF EXISTS " + user} {
			_, err := rootDB.ExecContext(context.Background(), stmt)
			assert.NoError(t, err, stmt)
		}
	})

	config.User = user
	config.Passwd = ""
	openUserDB := func(t *testing.T) *sql.DB {
		db, err := sql.Open("block-mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s", config.User, config.Passwd, config.Addr, config.DBName))
		require.NoError(t, err)
		t.Cleanup(func() { utils.CloseAndLog(db) })
		return db
	}
	userDB := openUserDB(t)

	const createChild = "CREATE TABLE refpriv_child (id BIGINT NOT NULL PRIMARY KEY, parent_id BIGINT NOT NULL, " +
		"CONSTRAINT refpriv_child_parent FOREIGN KEY (parent_id) REFERENCES refpriv_parent (id))"

	refusal, err := PrivilegeRefusal(t.Context(), userDB, "test", createChild, nil)
	require.NoError(t, err)
	require.ErrorIs(t, refusal, ErrRefused)
	var missing *MissingReferencesError
	require.ErrorAs(t, refusal, &missing)
	assert.Equal(t, &MissingReferencesError{Table: "refpriv_child", Parents: []TableName{{Schema: "test", Table: "refpriv_parent"}}}, missing)
	assert.Equal(t, `insufficient privileges to create table "refpriv_child": its foreign keys need REFERENCES on "test"."refpriv_parent". Grant it to the user, then run the statement again`, refusal.Error())

	_, err = userDB.ExecContext(t.Context(), createChild)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Error 1142", "MySQL refuses the statement the check refuses")

	// A column's inline REFERENCES creates a foreign key from MySQL 9.0, so it
	// needs the privilege there. Earlier versions ignore it, and so does the
	// check.
	const createInline = "CREATE TABLE refpriv_child (id BIGINT NOT NULL PRIMARY KEY, parent_id BIGINT NOT NULL REFERENCES refpriv_parent (id))"
	var version string
	require.NoError(t, rootDB.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
	inlineEnforced := utils.CompareMySQLVersions(version, inlineForeignKeyVersion) >= 0
	refusal, err = PrivilegeRefusal(t.Context(), userDB, "test", createInline, nil)
	require.NoError(t, err)
	assert.Equal(t, inlineEnforced, refusal != nil, refusal)
	_, err = userDB.ExecContext(t.Context(), createInline)
	if inlineEnforced {
		require.Error(t, err)
		require.Contains(t, err.Error(), "Error 1142", "MySQL refuses the statement the check refuses")
	} else {
		require.NoError(t, err, "MySQL accepts the statement the check accepts")
		_, err = rootDB.ExecContext(t.Context(), "DROP TABLE refpriv_child")
		require.NoError(t, err)
	}

	grants := []struct {
		grant   string
		revoke  string
		refused bool
	}{
		{"GRANT REFERENCES ON test.refpriv_parent TO " + user, "REVOKE REFERENCES ON test.refpriv_parent FROM " + user, false},
		{"GRANT REFERENCES (id) ON test.refpriv_parent TO " + user, "REVOKE REFERENCES (id) ON test.refpriv_parent FROM " + user, true},
		{"GRANT REFERENCES ON test.* TO " + user, "REVOKE REFERENCES ON test.* FROM " + user, false},
		{"GRANT REFERENCES ON *.* TO " + user, "REVOKE REFERENCES ON *.* FROM " + user, false},
	}
	for _, g := range grants {
		t.Run(g.grant, func(t *testing.T) {
			_, err := rootDB.ExecContext(t.Context(), g.grant)
			require.NoError(t, err)
			defer func() {
				_, err := rootDB.ExecContext(context.Background(), g.revoke)
				require.NoError(t, err)
			}()
			db := openUserDB(t)

			refusal, err := PrivilegeRefusal(t.Context(), db, "test", createChild, nil)
			require.NoError(t, err)
			assert.Equal(t, g.refused, refusal != nil, refusal)

			_, err = db.ExecContext(t.Context(), createChild)
			if g.refused {
				require.Error(t, err)
				require.Contains(t, err.Error(), "Error 1142", "MySQL refuses the statement the check refuses")
				return
			}
			require.NoError(t, err, "MySQL accepts the statement the check accepts")
			_, err = rootDB.ExecContext(t.Context(), "DROP TABLE refpriv_child")
			require.NoError(t, err)
		})
	}
}

func TestReferencesPrivilegeIgnoresStatementsWithoutForeignKeys(t *testing.T) {
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)

	for _, stmt := range []string{
		"CREATE TABLE refpriv_plain (id BIGINT NOT NULL PRIMARY KEY)",
		"CREATE TABLE refpriv_self (id BIGINT NOT NULL PRIMARY KEY, parent_id BIGINT, FOREIGN KEY (parent_id) REFERENCES refpriv_self (id))",
		"ALTER TABLE refpriv_plain ADD COLUMN name VARCHAR(32)",
		"DROP TABLE refpriv_plain",
	} {
		refusal, err := PrivilegeRefusal(t.Context(), db, "test", stmt, nil)
		require.NoError(t, err, stmt)
		assert.NoError(t, refusal, stmt)
	}
}

func TestParentTables(t *testing.T) {
	ct, err := statement.ParseCreateTable("CREATE TABLE child (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c BIGINT, d BIGINT, " +
		"e BIGINT REFERENCES inline_parent (id), " +
		"FOREIGN KEY (a) REFERENCES parent (id), FOREIGN KEY (b) REFERENCES other.parent (id), " +
		"FOREIGN KEY (c) REFERENCES Parent (id), FOREIGN KEY (d) REFERENCES Child (id))")
	require.NoError(t, err)
	constraints := constraintReferences(ct.Constraints)
	assert.Equal(t, []TableName{{Table: "inline_parent"}}, inlineReferences(ct.Columns))

	// Names compared ignoring case (lower_case_table_names 1 or 2): Parent is
	// parent, and Child is the table being created.
	assert.Equal(t, []TableName{{Schema: "app", Table: "parent"}, {Schema: "other", Table: "parent"}},
		parentTables(constraints, "app", "child", true))
	// Names compared exactly (lower_case_table_names 0): Parent and Child are
	// other tables.
	assert.Equal(t, []TableName{{Schema: "app", Table: "Child"}, {Schema: "app", Table: "Parent"}, {Schema: "app", Table: "parent"}, {Schema: "other", Table: "parent"}},
		parentTables(constraints, "app", "child", false))
}
