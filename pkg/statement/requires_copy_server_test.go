package statement

import (
	"fmt"
	"strings"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequiresCopyOnServer(t *testing.T) {
	current, err := ParseCreateTable(requiresCopyTable)
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		version     string
		rowVersions int
		alter       string
		requires    bool
		reason      string
	}{
		{name: "drop before 8.0.29", version: "8.0.28", alter: "DROP COLUMN `score`", requires: true, reason: "drops column `score` on MySQL 8.0.28"},
		{name: "drop with a version suffix", version: "8.0.28-log", alter: "DROP COLUMN `score`", requires: true, reason: "drops column `score` on MySQL 8.0.28-log"},
		{name: "drop from 8.0.29", version: "8.0.42", alter: "DROP COLUMN `score`"},
		{name: "add at the end before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `extra` int"},
		{name: "add after the last column before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `extra` int AFTER `updated_at`"},
		{name: "add after an added column before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `a1` int, ADD COLUMN `a2` int AFTER `a1`"},
		{name: "add first before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `extra` int FIRST", requires: true, reason: "adds column `extra` ahead of existing columns on MySQL 8.0.28"},
		{name: "add in the middle before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `extra` int AFTER `type`", requires: true, reason: "adds column `extra` ahead of existing columns on MySQL 8.0.28"},
		{name: "add in the middle from 8.0.29", version: "8.0.42", alter: "ADD COLUMN `extra` int AFTER `type`"},
		{name: "move alongside an add before 8.0.29", version: "8.0.28", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `score`", requires: true, reason: "moves column `type` on MySQL 8.0.28"},
		{name: "move alongside an add from 8.0.29", version: "8.0.42", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `score`"},
		{name: "rename before 8.0.29", version: "8.0.28", alter: "RENAME COLUMN `score` TO `points`"},
		{name: "row versions below the limit", version: "8.0.42", rowVersions: 63, alter: "ADD COLUMN `extra` int"},
		{name: "row versions at the limit", version: "8.0.42", rowVersions: 64, alter: "ADD COLUMN `extra` int", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.0.42 allows"},
		{name: "row versions at the limit on 8.4", version: "8.4.3", rowVersions: 64, alter: "DROP COLUMN `score`", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.4.3 allows"},
		{name: "row versions at the limit without an add or drop", version: "8.0.42", rowVersions: 64, alter: "RENAME COLUMN `score` TO `points`"},
		{name: "row versions on 9.0 are not judged", version: "9.0.1", rowVersions: 300, alter: "ADD COLUMN `extra` int"},
		{name: "row versions below the 9.1 limit", version: "9.7.4", rowVersions: 254, alter: "ADD COLUMN `extra` int"},
		{name: "row versions at the 9.1 limit", version: "9.7.4", rowVersions: 255, alter: "ADD COLUMN `extra` int", requires: true, reason: "adds or drops a column on a table that has used all 255 instant row versions MySQL 9.7.4 allows"},
		{name: "a version left empty is not judged", alter: "DROP COLUMN `score`"},
		{name: "a clause RequiresCopy answers", version: "9.7.4", alter: "ADD INDEX `idx_type` (`type`)", requires: true, reason: "adds index `idx_type`"},
		{name: "a statement Spirit sends to INPLACE", version: "8.0.28", alter: "DROP INDEX `idx_account`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0]
			requires, reason := stmt.RequiresCopyOnServer(current, Server{Version: tc.version, RowVersions: tc.rowVersions})
			assert.Equal(t, tc.requires, requires)
			assert.Equal(t, tc.reason, reason)
		})
	}
}

// Column positions are judged against the current definition, so without one
// only RequiresCopy's statement-only clauses are judged.
func TestRequiresCopyOnServerWithoutDefinition(t *testing.T) {
	requires, reason := MustNew("ALTER TABLE `feed_items` DROP COLUMN `score`")[0].RequiresCopyOnServer(nil, Server{Version: "8.0.28"})
	assert.False(t, requires)
	assert.Empty(t, reason)
}

// requiresCopyOnServerCases are the clauses whose native outcome depends on
// the server's version.
var requiresCopyOnServerCases = []struct{ name, alter string }{
	{name: "drop", alter: "DROP COLUMN `score`"},
	{name: "add at the end", alter: "ADD COLUMN `extra` int"},
	{name: "add after the last column", alter: "ADD COLUMN `extra` int AFTER `updated_at`"},
	{name: "add first", alter: "ADD COLUMN `extra` int FIRST"},
	{name: "add in the middle", alter: "ADD COLUMN `extra` int AFTER `type`"},
	{name: "add after an added column", alter: "ADD COLUMN `a1` int, ADD COLUMN `a2` int AFTER `a1`"},
	{name: "add ahead of an added column", alter: "ADD COLUMN `a1` int, ADD COLUMN `a2` int AFTER `updated_at`"},
	{name: "move alongside an add", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `score`"},
	{name: "move alongside a drop", alter: "DROP COLUMN `score`, MODIFY `type` int NOT NULL AFTER `updated_at`"},
	{name: "rename", alter: "RENAME COLUMN `score` TO `points`"},
}

// TestRequiresCopyOnServerAgainstMySQL proves, on the server the tests run
// against, that RequiresCopyOnServer answers true exactly when MySQL refuses
// the statement as INSTANT, for each clause whose outcome depends on the
// server's version. Each case alters a fresh table, since a statement MySQL
// performs changes the table the next case would see.
func TestRequiresCopyOnServerAgainstMySQL(t *testing.T) {
	version := serverVersion(t)
	for i, tc := range requiresCopyOnServerCases {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("rcs_items_%d", i)
			tt := testutils.NewTestTable(t, name, strings.Replace(requiresCopyTable, "`feed_items`", "`"+name+"`", 1))
			current, err := ParseCreateTable(showCreateTable(t, tt.DB, name))
			require.NoError(t, err)
			alter := fmt.Sprintf("ALTER TABLE `%s` %s", name, tc.alter)
			requires, reason := MustNew(alter)[0].RequiresCopyOnServer(current, Server{Version: version})
			_, err = tt.DB.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE `%s` ALGORITHM=INSTANT, %s", name, tc.alter))
			if requires {
				require.Error(t, err, "MySQL %s performed %q as INSTANT, but RequiresCopyOnServer answered %q", version, tc.alter, reason)
			} else {
				require.NoError(t, err, "MySQL %s refused %q as INSTANT, but RequiresCopyOnServer answered false", version, tc.alter)
			}
		})
	}
}

func serverVersion(t *testing.T) string {
	t.Helper()
	tt := testutils.NewTestTable(t, "rcs_version", "CREATE TABLE `rcs_version` (`id` int PRIMARY KEY)")
	var version string
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
	return version
}
