package check

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInnodbTableName(t *testing.T) {
	name, err := innodbTableName("my-app", "order_items")
	require.NoError(t, err)
	assert.Equal(t, "my@002dapp/order_items", name)

	name, err = innodbTableName("a.b", "c$d")
	require.NoError(t, err)
	assert.Equal(t, "a@002eb/c@0024d", name)

	_, err = innodbTableName("café", "t")
	require.ErrorContains(t, err, "non-ASCII")

	assert.Equal(t, "a!_b!%c!!", escapeLike("a_b%c!"))
}

// TestRequiresCopyOnServerReadsTheServer runs against the test server in a
// schema whose name INNODB_TABLES encodes. A table that has used all but one
// of its instant row versions takes one more ADD COLUMN as INSTANT, and the
// next ADD COLUMN requires a copy, which is the answer RequiresCopyOnServer
// gives before each. A statement that adds or drops no column needs no row
// version, and a partitioned table is found by its partitions.
func TestRequiresCopyOnServerReadsTheServer(t *testing.T) {
	const schema = "spirit-requires-copy"
	db, err := sql.Open("block-mysql", testutils.DSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	var version string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
	testutils.SkipBeforeMySQLVersion(t, "8.0.29", "the instant row versions limit applies from 8.0.29")
	if utils.CompareMySQLVersions(version, "9.0.0") >= 0 && utils.CompareMySQLVersions(version, "9.1.0") < 0 {
		t.Skipf("the instant row versions limit of MySQL %s is not judged", version)
	}
	limit := 64
	if utils.CompareMySQLVersions(version, "9.0.0") >= 0 {
		limit = 255
	}
	testutils.RunSQL(t, "DROP DATABASE IF EXISTS `"+schema+"`")
	testutils.RunSQL(t, "CREATE DATABASE `"+schema+"`")
	t.Cleanup(func() {
		cleanup, err := sql.Open("block-mysql", testutils.DSN())
		if err != nil {
			t.Errorf("open a connection to drop %s: %v", schema, err)
			return
		}
		defer utils.CloseAndLog(cleanup)
		if _, err := cleanup.ExecContext(context.Background(), "DROP DATABASE IF EXISTS `"+schema+"`"); err != nil {
			t.Errorf("drop %s: %v", schema, err)
		}
	})
	exec := func(stmt string) error {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE `%s`.`burn` ALGORITHM=INSTANT, %s", schema, stmt))
		return err
	}
	_, err = db.ExecContext(t.Context(), "CREATE TABLE `"+schema+"`.`burn` (`id` int NOT NULL, `pad` int DEFAULT NULL, PRIMARY KEY (`id`))")
	require.NoError(t, err)
	for i := range limit - 1 {
		if i%2 == 0 {
			require.NoError(t, exec("ADD COLUMN `x` int"))
		} else {
			require.NoError(t, exec("DROP COLUMN `x`"))
		}
	}

	requires, reason, err := RequiresCopyOnServer(t.Context(), db, schema, "ALTER TABLE `burn` ADD COLUMN `y` int")
	require.NoError(t, err)
	assert.False(t, requires, reason)
	require.NoError(t, exec("ADD COLUMN `y` int"))

	requires, reason, err = RequiresCopyOnServer(t.Context(), db, schema, "ALTER TABLE `burn` ADD COLUMN `z` int")
	require.NoError(t, err)
	assert.True(t, requires)
	assert.Equal(t, fmt.Sprintf("adds or drops a column on a table that has used all %d instant row versions MySQL %s allows", limit, version), reason)
	require.Error(t, exec("ADD COLUMN `z` int"))

	requires, reason, err = RequiresCopyOnServer(t.Context(), db, schema, "ALTER TABLE `burn` RENAME COLUMN `y` TO `y2`")
	require.NoError(t, err)
	assert.False(t, requires, reason)
	require.NoError(t, exec("RENAME COLUMN `y` TO `y2`"))

	_, err = db.ExecContext(t.Context(), "CREATE TABLE `"+schema+"`.`parts` (`id` int NOT NULL, PRIMARY KEY (`id`)) PARTITION BY HASH (`id`) PARTITIONS 2")
	require.NoError(t, err)
	requires, reason, err = RequiresCopyOnServer(t.Context(), db, "", "ALTER TABLE `"+schema+"`.`parts` ADD COLUMN `y` int")
	require.NoError(t, err)
	assert.False(t, requires, reason)
}

// On every server, RequiresCopyOnServer's answer for a DROP COLUMN matches
// whether MySQL performs it as INSTANT.
func TestRequiresCopyOnServerDropColumn(t *testing.T) {
	tt := testutils.NewTestTable(t, "rcs_drop", "CREATE TABLE `rcs_drop` (`id` int NOT NULL, `pad` int DEFAULT NULL, PRIMARY KEY (`id`))")
	requires, reason, err := RequiresCopyOnServer(t.Context(), tt.DB, "test", "ALTER TABLE `rcs_drop` DROP COLUMN `pad`")
	require.NoError(t, err)
	_, err = tt.DB.ExecContext(t.Context(), "ALTER TABLE `rcs_drop` ALGORITHM=INSTANT, DROP COLUMN `pad`")
	assert.Equal(t, requires, err != nil, "answer %v (%q), INSTANT error %v", requires, reason, err)
}

func TestRequiresCopyOnServerNotAlter(t *testing.T) {
	requires, reason, err := RequiresCopyOnServer(t.Context(), nil, "", "CREATE TABLE `t` (`id` int PRIMARY KEY)")
	require.NoError(t, err)
	assert.False(t, requires)
	assert.Empty(t, reason)
}
