package statement

import (
	"errors"
	"fmt"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requiresCopyTable is the table the RequiresCopy cases alter, in the form SHOW
// CREATE TABLE reports it.
const requiresCopyTable = "CREATE TABLE `feed_items` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `account_id` bigint unsigned NOT NULL,\n" +
	"  `type` int NOT NULL,\n" +
	"  `title` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,\n" +
	"  `body` text,\n" +
	"  `note` char(16) CHARACTER SET latin1 COLLATE latin1_swedish_ci DEFAULT NULL,\n" +
	"  `status` enum('new','seen') NOT NULL DEFAULT 'new',\n" +
	"  `score` int DEFAULT NULL,\n" +
	"  `thumb` tinyblob,\n" +
	"  `code` binary(16) DEFAULT NULL,\n" +
	"  `created_at` datetime NOT NULL,\n" +
	"  `updated_at` datetime NOT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `idx_account` (`account_id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

type requiresCopyCase struct {
	name     string
	alter    string // the clauses after ALTER TABLE `feed_items`
	requires bool
	reason   string
}

// requiresCopyCases are judged against requiresCopyTable. Every case that
// answers true is also run against MySQL by TestRequiresCopyAgainstMySQL,
// which proves MySQL refuses it as INSTANT.
var requiresCopyCases = []requiresCopyCase{
	// Clauses MySQL never performs as INSTANT, judged from the statement.
	{name: "add index", alter: "ADD INDEX `idx_type` (`type`)", requires: true, reason: "adds index `idx_type`"},
	{name: "add unnamed index", alter: "ADD INDEX (`type`)", requires: true, reason: "adds an index"},
	{name: "add unique key", alter: "ADD UNIQUE KEY `uk_account_type` (`account_id`, `type`)", requires: true, reason: "adds unique key `uk_account_type`"},
	{name: "replace primary key", alter: "DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `account_id`)", requires: true, reason: "drops the primary key"},
	{name: "add stored generated column", alter: "ADD COLUMN `doubled` int AS (`score` * 2) STORED", requires: true, reason: "adds stored generated column `doubled`"},
	{name: "add unique column", alter: "ADD COLUMN `slug` varchar(64) UNIQUE", requires: true, reason: "adds column `slug` with a unique key"},
	{name: "null rebuild", alter: "ENGINE=InnoDB", requires: true, reason: "sets ENGINE"},
	{name: "row format", alter: "ROW_FORMAT=COMPACT", requires: true, reason: "sets ROW_FORMAT"},
	{name: "disable encryption", alter: "ENCRYPTION='N'", requires: true, reason: "sets ENCRYPTION"},
	{name: "enable encryption", alter: "ENCRYPTION='Y'", requires: true, reason: "sets ENCRYPTION"},
	{name: "force", alter: "FORCE", requires: true, reason: "forces a table rebuild"},

	// Clauses judged against the current definition.
	{name: "move column after", alter: "MODIFY COLUMN `type` int NOT NULL AFTER `updated_at`", requires: true, reason: "moves column `type`"},
	{name: "move column first", alter: "MODIFY `type` int NOT NULL FIRST", requires: true, reason: "moves column `type`"},
	{name: "move renamed column", alter: "CHANGE `type` `kind` int NOT NULL AFTER `score`", requires: true, reason: "moves column `kind`"},
	{name: "move and change type", alter: "MODIFY `type` tinyint NOT NULL AFTER `score`", requires: true, reason: "changes the type of column `type`"},
	{
		name:     "drop, recollate and move",
		alter:    "DROP COLUMN `score`, MODIFY `title` varchar(255) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL, MODIFY `type` int NOT NULL AFTER `updated_at`",
		requires: true, reason: "changes the collation of column `title`",
	},
	{name: "change type", alter: "MODIFY `type` bigint NOT NULL", requires: true, reason: "changes the type of column `type`"},
	{name: "change signedness", alter: "MODIFY `score` int unsigned DEFAULT NULL", requires: true, reason: "changes the type of column `score`"},
	{name: "change string type", alter: "MODIFY `title` text COLLATE utf8mb4_unicode_ci", requires: true, reason: "changes the type of column `title`"},
	{name: "change text size", alter: "MODIFY `body` mediumtext", requires: true, reason: "changes the type of column `body`"},
	{name: "enum to varchar", alter: "MODIFY `status` varchar(8) NOT NULL DEFAULT 'new'", requires: true, reason: "changes the type of column `status`"},
	{name: "text to blob", alter: "MODIFY `body` blob", requires: true, reason: "changes column `body` between a binary and a character type"},
	{name: "blob to text", alter: "MODIFY `thumb` tinytext", requires: true, reason: "changes column `thumb` between a binary and a character type"},
	{name: "char to binary", alter: "MODIFY `note` binary(16) DEFAULT NULL", requires: true, reason: "changes column `note` between a binary and a character type"},
	{name: "binary to char", alter: "MODIFY `code` char(16) DEFAULT NULL", requires: true, reason: "changes column `code` between a binary and a character type"},
	{name: "column named in another case", alter: "MODIFY `TYPE` bigint NOT NULL", requires: true, reason: "changes the type of column `TYPE`"},
	{name: "make not null", alter: "MODIFY `score` int NOT NULL", requires: true, reason: "makes column `score` NOT NULL"},
	{name: "change charset", alter: "MODIFY `note` char(16) CHARACTER SET utf8mb4 DEFAULT NULL", requires: true, reason: "changes the character set of column `note`"},
	{name: "change charset by default", alter: "MODIFY `note` char(16) DEFAULT NULL", requires: true, reason: "changes the character set of column `note`"},
	{name: "change collation", alter: "MODIFY `note` char(16) CHARACTER SET latin1 COLLATE latin1_bin DEFAULT NULL", requires: true, reason: "changes the collation of column `note`"},
	{name: "drop an explicit collation", alter: "MODIFY `title` varchar(255) DEFAULT NULL, ADD COLUMN `extra` int", requires: true, reason: "changes the collation of column `title`"},
	{name: "convert table", alter: "CONVERT TO CHARACTER SET latin1", requires: true, reason: "converts the table to another character set or collation"},
	{name: "convert a latin1 column", alter: "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci", requires: true, reason: "converts the table to another character set or collation"},

	// Clauses that do not require a copy, or that the inputs cannot decide.
	{name: "add column", alter: "ADD COLUMN `extra` int DEFAULT NULL"},
	{name: "add column after", alter: "ADD COLUMN `extra` int DEFAULT NULL AFTER `type`"},
	{name: "add virtual column", alter: "ADD COLUMN `doubled` int AS (`score` * 2) VIRTUAL"},
	{name: "drop column", alter: "DROP COLUMN `score`"},
	{name: "rename column", alter: "RENAME COLUMN `score` TO `points`"},
	{name: "set default", alter: "ALTER COLUMN `score` SET DEFAULT 0"},
	{name: "append enum member", alter: "MODIFY `status` enum('new','seen','done') NOT NULL DEFAULT 'new'"},
	{name: "widen varchar", alter: "MODIFY `title` varchar(512) COLLATE utf8mb4_unicode_ci DEFAULT NULL"},
	{name: "drop index", alter: "DROP INDEX `idx_account`"},
	{name: "table comment", alter: "COMMENT='feed'"},
	{name: "position unchanged", alter: "MODIFY `type` int NOT NULL AFTER `account_id`"},
	{name: "first column stays first", alter: "MODIFY `id` bigint unsigned NOT NULL AUTO_INCREMENT FIRST"},
	{name: "moves that cancel out", alter: "MODIFY `account_id` bigint unsigned NOT NULL FIRST, MODIFY `id` bigint unsigned NOT NULL AUTO_INCREMENT FIRST"},
	{name: "position unchanged after a drop", alter: "DROP COLUMN `account_id`, MODIFY `type` int NOT NULL AFTER `id`"},
	{name: "already not null", alter: "MODIFY `type` int NOT NULL"},
	{name: "integer display width", alter: "MODIFY `type` int(11) NOT NULL"},
	{name: "text written with a length", alter: "MODIFY `body` text(70000)"},
	{name: "blob written with a zero length", alter: "MODIFY `thumb` blob(0)"},
	{name: "binary column redeclared", alter: "MODIFY `code` binary(16) DEFAULT NULL"},
	{name: "move after added column", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `extra`"},
	{name: "move alongside an added column", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `score`"},
	{name: "move alongside a dropped column", alter: "DROP COLUMN `score`, MODIFY `type` int NOT NULL AFTER `updated_at`"},
	{name: "utf8mb4 collation left to the server", alter: "MODIFY `body` text CHARACTER SET utf8mb4"},
	{name: "same charset", alter: "MODIFY `note` char(16) CHARACTER SET latin1 DEFAULT NULL"},
	{name: "unknown column", alter: "MODIFY `missing` int AFTER `type`"},
	{name: "unknown after reference", alter: "MODIFY `type` int NOT NULL AFTER `missing`"},
}

func TestRequiresCopy(t *testing.T) {
	current, err := ParseCreateTable(requiresCopyTable)
	require.NoError(t, err)
	for _, tc := range requiresCopyCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0]
			requires, reason := stmt.RequiresCopy(current)
			assert.Equal(t, tc.requires, requires)
			assert.Equal(t, tc.reason, reason)
		})
	}
}

// Without the current definition only the statement-only clauses are judged:
// a reorder or a type change cannot be told from a no-op.
func TestRequiresCopyWithoutDefinition(t *testing.T) {
	for _, tc := range []requiresCopyCase{
		{name: "move column", alter: "MODIFY COLUMN `type` tinyint NOT NULL AFTER `updated_at`"},
		{name: "change type", alter: "MODIFY `type` bigint NOT NULL"},
		{name: "convert table", alter: "CONVERT TO CHARACTER SET latin1"},
		{name: "add index", alter: "ADD INDEX `idx_type` (`type`)", requires: true, reason: "adds index `idx_type`"},
		{name: "null rebuild", alter: "ENGINE=InnoDB", requires: true, reason: "sets ENGINE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requires, reason := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0].RequiresCopy(nil)
			assert.Equal(t, tc.requires, requires)
			assert.Equal(t, tc.reason, reason)
		})
	}
}

// A definition that spells a TEXT or BLOB with a length keeps the type as
// written rather than the size MySQL picks, so a size change cannot be told
// from a no-op against it.
func TestRequiresCopyLengthQualifiedDefinition(t *testing.T) {
	current, err := ParseCreateTable("CREATE TABLE `t` (`id` int NOT NULL, `b` blob(100), PRIMARY KEY (`id`))")
	require.NoError(t, err)
	requires, reason := MustNew("ALTER TABLE `t` MODIFY `b` tinyblob")[0].RequiresCopy(current)
	assert.False(t, requires)
	assert.Empty(t, reason)
}

func TestRequiresCopyNotAlter(t *testing.T) {
	for _, stmt := range []string{
		"CREATE TABLE `t` (`id` int PRIMARY KEY)",
		"DROP TABLE `t`",
		"RENAME TABLE `t` TO `u`",
	} {
		requires, reason := MustNew(stmt)[0].RequiresCopy(nil)
		assert.False(t, requires, stmt)
		assert.Empty(t, reason, stmt)
	}
}

// TestRequiresCopyAgainstMySQL proves, on the server the tests run against,
// that every statement RequiresCopy answers true for is one MySQL refuses as
// INSTANT. Spirit sends none of them to INPLACE (AlgorithmInplaceConsideredSafe
// refuses each), so that refusal is the whole of Spirit's native attempt
// failing.
//
// Each case also runs alongside an ADD COLUMN and a DROP COLUMN, which change
// what MySQL can do as INSTANT: from 8.0.29 a reorder is INSTANT next to
// either, so RequiresCopy must not answer true there.
func TestRequiresCopyAgainstMySQL(t *testing.T) {
	tt := testutils.NewTestTable(t, "feed_items", requiresCopyTable)
	current, err := ParseCreateTable(showCreateTable(t, tt.DB, tt.Name))
	require.NoError(t, err)
	variants := []struct{ name, prefix string }{
		{name: "alone"},
		{name: "with an added column", prefix: "ADD COLUMN `probe` int, "},
		{name: "with a dropped column", prefix: "DROP COLUMN `created_at`, "},
	}
	for _, tc := range requiresCopyCases {
		for _, variant := range variants {
			t.Run(tc.name+"/"+variant.name, func(t *testing.T) {
				alter := variant.prefix + tc.alter
				stmt := MustNew(fmt.Sprintf("ALTER TABLE `%s` %s", tt.Name, alter))[0]
				if requires, _ := stmt.RequiresCopy(current); !requires {
					return
				}
				require.Error(t, stmt.AlgorithmInplaceConsideredSafe())
				_, err := tt.DB.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE `%s` ALGORITHM=INSTANT, %s", tt.Name, alter))
				require.Error(t, err, "MySQL performed %q as INSTANT", alter)
				requireInstantRefused(t, err)
			})
		}
	}
}

// requireInstantRefused requires err to be MySQL refusing the algorithm, so a
// case cannot pass on an unrelated error such as a missing encryption keyring.
func requireInstantRefused(t *testing.T, err error) {
	t.Helper()
	myErr, ok := errors.AsType[*mysql.MySQLError](err)
	require.True(t, ok, "expected a MySQL error, got %v", err)
	assert.Contains(t, []uint16{
		1845, // ER_ALTER_OPERATION_NOT_SUPPORTED
		1846, // ER_ALTER_OPERATION_NOT_SUPPORTED_REASON
	}, myErr.Number, "MySQL refused the change for another reason: %v", err)
}
