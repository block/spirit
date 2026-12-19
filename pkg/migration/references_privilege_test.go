package migration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/check"
	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCreateTableWithoutReferencesPrivilegeIsRefused runs a CREATE TABLE whose
// foreign key references a table the user holds no REFERENCES on. The run is
// refused by the privileges phase, naming the parent table, before MySQL is
// asked to create anything, so the child table never exists.
func TestCreateTableWithoutReferencesPrivilegeIsRefused(t *testing.T) {
	cfg, err := mysql.ParseDSN(testutils.DSN())
	require.NoError(t, err)
	rootDB, err := sql.Open("block-mysql", fmt.Sprintf("root:%s@tcp(%s)/%s", cfg.Passwd, cfg.Addr, cfg.DBName))
	require.NoError(t, err)
	// Closed by a cleanup registered before the one that drops the test's
	// tables and user, so the drops run while the connection is still open.
	t.Cleanup(func() { utils.CloseAndLog(rootDB) })

	const user = "testmigrefsuser"
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS refmig_child",
		"DROP TABLE IF EXISTS refmig_parent",
		"CREATE TABLE refmig_parent (id BIGINT NOT NULL PRIMARY KEY)",
		"DROP USER IF EXISTS " + user,
		"CREATE USER " + user,
		"GRANT ALL ON test.* TO " + user,
		"REVOKE REFERENCES ON test.* FROM " + user,
	} {
		_, err = rootDB.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP TABLE IF EXISTS refmig_child", "DROP TABLE IF EXISTS refmig_parent", "DROP USER IF EXISTS " + user} {
			_, err := rootDB.ExecContext(context.Background(), stmt)
			assert.NoError(t, err, stmt)
		}
	})

	m := NewTestMigration(t, WithStatement("CREATE TABLE refmig_child (id BIGINT NOT NULL PRIMARY KEY, parent_id BIGINT NOT NULL, "+
		"FOREIGN KEY (parent_id) REFERENCES refmig_parent (id))"))
	m.Username = user
	empty := ""
	m.Password = &empty
	err = m.Run()
	require.Error(t, err)
	require.ErrorIs(t, err, check.ErrRefused, "a missing privilege is a refusal")
	var missing *check.MissingReferencesError
	require.ErrorAs(t, err, &missing, "the refusal names the table and its parents")
	assert.Equal(t, &check.MissingReferencesError{Table: "refmig_child", Parents: []check.TableName{{Schema: "test", Table: "refmig_parent"}}}, missing)

	var count int
	require.NoError(t, rootDB.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'test' AND table_name = 'refmig_child'").Scan(&count))
	require.Zero(t, count, "the refused CREATE TABLE never ran")
}
