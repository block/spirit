package statement

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequiresCopyOnServer(t *testing.T) {
	withVirtual := strings.Replace(requiresCopyTable, "  `thumb`", "  `score_band` int GENERATED ALWAYS AS ((`score` DIV 10)) VIRTUAL,\n  `thumb`", 1)
	current, err := ParseCreateTable(withVirtual)
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		version     string
		rowVersions int
		alter       string
		requires    bool
		reason      string
	}{
		{name: "drop below the limit", version: "8.0.42", rowVersions: 63, alter: "DROP COLUMN `score`"},
		{name: "add at the limit", version: "8.0.42", rowVersions: 64, alter: "ADD COLUMN `extra` int", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.0.42 allows"},
		{name: "drop at the limit on 8.4", version: "8.4.3-log", rowVersions: 64, alter: "DROP COLUMN `score`", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.4.3-log allows"},
		{name: "rename at the limit", version: "8.0.42", rowVersions: 64, alter: "RENAME COLUMN `score` TO `points`"},
		{name: "add a virtual column at the limit", version: "8.0.42", rowVersions: 64, alter: "ADD COLUMN `doubled` int GENERATED ALWAYS AS (`score` * 2) VIRTUAL"},
		{name: "drop a virtual column at the limit", version: "8.0.42", rowVersions: 64, alter: "DROP COLUMN `score_band`"},
		{name: "a stored generated column RequiresCopy answers", version: "8.0.42", rowVersions: 64, alter: "ADD COLUMN `doubled` int GENERATED ALWAYS AS (`score` * 2) STORED", requires: true, reason: "adds stored generated column `doubled`"},
		{name: "a virtual and a regular column at the limit", version: "8.0.42", rowVersions: 64, alter: "ADD COLUMN `doubled` int GENERATED ALWAYS AS (`score` * 2) VIRTUAL, ADD COLUMN `extra` int", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.0.42 allows"},
		{name: "drop a column the table does not have at the limit", version: "8.0.42", rowVersions: 64, alter: "DROP COLUMN `missing`", requires: true, reason: "adds or drops a column on a table that has used all 64 instant row versions MySQL 8.0.42 allows"},
		{name: "before 8.0.29 is not judged", version: "8.0.28", rowVersions: 64, alter: "DROP COLUMN `score`"},
		{name: "9.0 is not judged", version: "9.0.1", rowVersions: 300, alter: "ADD COLUMN `extra` int"},
		{name: "below the 9.1 limit", version: "9.7.4", rowVersions: 254, alter: "ADD COLUMN `extra` int"},
		{name: "at the 9.1 limit", version: "9.7.4", rowVersions: 255, alter: "ADD COLUMN `extra` int", requires: true, reason: "adds or drops a column on a table that has used all 255 instant row versions MySQL 9.7.4 allows"},
		{name: "a version left empty is not judged", rowVersions: 64, alter: "DROP COLUMN `score`"},
		{name: "a clause RequiresCopy answers", version: "9.7.4", alter: "ADD INDEX `idx_type` (`type`)", requires: true, reason: "adds index `idx_type`"},
		{name: "a statement Spirit sends to INPLACE", version: "8.0.42", rowVersions: 64, alter: "DROP INDEX `idx_account`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0]
			requires, reason := stmt.RequiresCopyOnServer(current, Server{Version: tc.version, RowVersions: tc.rowVersions})
			assert.Equal(t, tc.requires, requires)
			assert.Equal(t, tc.reason, reason)
		})
	}
}

// The row version judgement needs the current definition, so without one
// only RequiresCopy's statement-only clauses are judged.
func TestRequiresCopyOnServerWithoutDefinition(t *testing.T) {
	requires, reason := MustNew("ALTER TABLE `feed_items` DROP COLUMN `score`")[0].RequiresCopyOnServer(nil, Server{Version: "8.0.42", RowVersions: 64})
	assert.False(t, requires)
	assert.Empty(t, reason)
}
