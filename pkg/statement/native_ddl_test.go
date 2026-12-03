package statement

import (
	"fmt"
	"testing"

	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nativeDDLTable is the table the native DDL cases alter, in the form SHOW
// CREATE TABLE reports it.
const nativeDDLTable = "CREATE TABLE `feed_items` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `account_id` bigint unsigned NOT NULL,\n" +
	"  `type` int NOT NULL,\n" +
	"  `title` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,\n" +
	"  `body` text,\n" +
	"  `note` char(16) CHARACTER SET latin1 COLLATE latin1_swedish_ci DEFAULT NULL,\n" +
	"  `status` enum('new','seen') NOT NULL DEFAULT 'new',\n" +
	"  `score` int DEFAULT NULL,\n" +
	"  `created_at` datetime NOT NULL,\n" +
	"  `updated_at` datetime NOT NULL,\n" +
	"  PRIMARY KEY (`id`),\n" +
	"  KEY `idx_account` (`account_id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

type nativeDDLCase struct {
	name    string
	alter   string // the clauses after ALTER TABLE `feed_items`
	might   bool
	blocker string
}

// nativeDDLCases are judged against nativeDDLTable. Every case that answers
// false is also run against MySQL by TestNativeDDLMightCompleteAgainstMySQL,
// which proves MySQL refuses it as INSTANT.
var nativeDDLCases = []nativeDDLCase{
	// Clauses MySQL never performs as INSTANT, judged from the statement.
	{name: "add index", alter: "ADD INDEX `idx_type` (`type`)", blocker: "adds index `idx_type`"},
	{name: "add unnamed index", alter: "ADD INDEX (`type`)", blocker: "adds an index"},
	{name: "add unique key", alter: "ADD UNIQUE KEY `uk_account_type` (`account_id`, `type`)", blocker: "adds unique key `uk_account_type`"},
	{name: "replace primary key", alter: "DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `account_id`)", blocker: "drops the primary key"},
	{name: "add stored generated column", alter: "ADD COLUMN `doubled` int AS (`score` * 2) STORED", blocker: "adds stored generated column `doubled`"},
	{name: "add unique column", alter: "ADD COLUMN `slug` varchar(64) UNIQUE", blocker: "adds column `slug` with a unique key"},
	{name: "null rebuild", alter: "ENGINE=InnoDB", blocker: "sets ENGINE"},
	{name: "row format", alter: "ROW_FORMAT=COMPACT", blocker: "sets ROW_FORMAT"},
	{name: "force", alter: "FORCE", blocker: "forces a table rebuild"},

	// Clauses judged against the current definition.
	{name: "move column after", alter: "MODIFY COLUMN `type` int NOT NULL AFTER `updated_at`", blocker: "moves column `type`"},
	{name: "move column first", alter: "MODIFY `type` int NOT NULL FIRST", blocker: "moves column `type`"},
	{name: "move renamed column", alter: "CHANGE `type` `kind` int NOT NULL AFTER `score`", blocker: "moves column `kind`"},
	{name: "move and change type", alter: "MODIFY `type` tinyint NOT NULL AFTER `score`", blocker: "changes the type of column `type`"},
	{
		name:    "drop, recollate and move",
		alter:   "DROP COLUMN `score`, MODIFY `title` varchar(255) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL, MODIFY `type` int NOT NULL AFTER `updated_at`",
		blocker: "changes the collation of column `title`",
	},
	{name: "change type", alter: "MODIFY `type` bigint NOT NULL", blocker: "changes the type of column `type`"},
	{name: "change signedness", alter: "MODIFY `score` int unsigned DEFAULT NULL", blocker: "changes the type of column `score`"},
	{name: "change string type", alter: "MODIFY `title` text COLLATE utf8mb4_unicode_ci", blocker: "changes the type of column `title`"},
	{name: "change text size", alter: "MODIFY `body` mediumtext", blocker: "changes the type of column `body`"},
	{name: "enum to varchar", alter: "MODIFY `status` varchar(8) NOT NULL DEFAULT 'new'", blocker: "changes the type of column `status`"},
	{name: "make not null", alter: "MODIFY `score` int NOT NULL", blocker: "makes column `score` NOT NULL"},
	{name: "change charset", alter: "MODIFY `note` char(16) CHARACTER SET utf8mb4 DEFAULT NULL", blocker: "changes the character set of column `note`"},
	{name: "change charset by default", alter: "MODIFY `note` char(16) DEFAULT NULL", blocker: "changes the character set of column `note`"},
	{name: "change collation", alter: "MODIFY `note` char(16) CHARACTER SET latin1 COLLATE latin1_bin DEFAULT NULL", blocker: "changes the collation of column `note`"},
	{name: "drop an explicit collation", alter: "MODIFY `title` varchar(255) DEFAULT NULL, ADD COLUMN `extra` int", blocker: "changes the collation of column `title`"},
	{name: "convert table", alter: "CONVERT TO CHARACTER SET latin1", blocker: "converts the table to another character set or collation"},
	{name: "convert a latin1 column", alter: "CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci", blocker: "converts the table to another character set or collation"},

	// Clauses native DDL might complete.
	{name: "add column", alter: "ADD COLUMN `extra` int DEFAULT NULL", might: true},
	{name: "add column after", alter: "ADD COLUMN `extra` int DEFAULT NULL AFTER `type`", might: true},
	{name: "add virtual column", alter: "ADD COLUMN `doubled` int AS (`score` * 2) VIRTUAL", might: true},
	{name: "drop column", alter: "DROP COLUMN `score`", might: true},
	{name: "rename column", alter: "RENAME COLUMN `score` TO `points`", might: true},
	{name: "set default", alter: "ALTER COLUMN `score` SET DEFAULT 0", might: true},
	{name: "append enum member", alter: "MODIFY `status` enum('new','seen','done') NOT NULL DEFAULT 'new'", might: true},
	{name: "widen varchar", alter: "MODIFY `title` varchar(512) COLLATE utf8mb4_unicode_ci DEFAULT NULL", might: true},
	{name: "drop index", alter: "DROP INDEX `idx_account`", might: true},
	{name: "table comment", alter: "COMMENT='feed'", might: true},
	{name: "position unchanged", alter: "MODIFY `type` int NOT NULL AFTER `account_id`", might: true},
	{name: "first column stays first", alter: "MODIFY `id` bigint unsigned NOT NULL AUTO_INCREMENT FIRST", might: true},
	{name: "moves that cancel out", alter: "MODIFY `account_id` bigint unsigned NOT NULL FIRST, MODIFY `id` bigint unsigned NOT NULL AUTO_INCREMENT FIRST", might: true},
	{name: "position unchanged after a drop", alter: "DROP COLUMN `account_id`, MODIFY `type` int NOT NULL AFTER `id`", might: true},
	{name: "already not null", alter: "MODIFY `type` int NOT NULL", might: true},
	{name: "integer display width", alter: "MODIFY `type` int(11) NOT NULL", might: true},
	{name: "text written with a length", alter: "MODIFY `body` text(70000)", might: true},
	{name: "move after added column", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `extra`", might: true},
	{name: "move alongside an added column", alter: "ADD COLUMN `extra` int, MODIFY `type` int NOT NULL AFTER `score`", might: true},
	{name: "move alongside a dropped column", alter: "DROP COLUMN `score`, MODIFY `type` int NOT NULL AFTER `updated_at`", might: true},
	{name: "utf8mb4 collation left to the server", alter: "MODIFY `body` text CHARACTER SET utf8mb4", might: true},
	{name: "same charset", alter: "MODIFY `note` char(16) CHARACTER SET latin1 DEFAULT NULL", might: true},
	{name: "unknown column", alter: "MODIFY `missing` int AFTER `type`", might: true},
	{name: "unknown after reference", alter: "MODIFY `type` int NOT NULL AFTER `missing`", might: true},
}

func TestNativeDDLMightComplete(t *testing.T) {
	current, err := ParseCreateTable(nativeDDLTable)
	require.NoError(t, err)
	for _, tc := range nativeDDLCases {
		t.Run(tc.name, func(t *testing.T) {
			stmt := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0]
			might, blocker := stmt.NativeDDLMightComplete(current)
			assert.Equal(t, tc.might, might)
			assert.Equal(t, tc.blocker, blocker)
		})
	}
}

// Without the current definition only the statement-only clauses are judged:
// a reorder or a type change cannot be told from a no-op.
func TestNativeDDLMightCompleteWithoutDefinition(t *testing.T) {
	for _, tc := range []nativeDDLCase{
		{name: "move column", alter: "MODIFY COLUMN `type` tinyint NOT NULL AFTER `updated_at`", might: true},
		{name: "change type", alter: "MODIFY `type` bigint NOT NULL", might: true},
		{name: "convert table", alter: "CONVERT TO CHARACTER SET latin1", might: true},
		{name: "add index", alter: "ADD INDEX `idx_type` (`type`)", blocker: "adds index `idx_type`"},
		{name: "null rebuild", alter: "ENGINE=InnoDB", blocker: "sets ENGINE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			might, blocker := MustNew("ALTER TABLE `feed_items` " + tc.alter)[0].NativeDDLMightComplete(nil)
			assert.Equal(t, tc.might, might)
			assert.Equal(t, tc.blocker, blocker)
		})
	}
}

func TestNativeDDLMightCompleteNotAlter(t *testing.T) {
	for _, stmt := range []string{
		"CREATE TABLE `t` (`id` int PRIMARY KEY)",
		"DROP TABLE `t`",
		"RENAME TABLE `t` TO `u`",
	} {
		might, blocker := MustNew(stmt)[0].NativeDDLMightComplete(nil)
		assert.True(t, might, stmt)
		assert.Empty(t, blocker, stmt)
	}
}

// TestNativeDDLMightCompleteAgainstMySQL proves, on the server the tests run
// against, that every statement the predicate reports native DDL cannot
// complete is one MySQL refuses as INSTANT. Spirit sends none of them to
// INPLACE (AlgorithmInplaceConsideredSafe refuses each), so that refusal is
// the whole of Spirit's native attempt failing.
//
// Each case also runs alongside an ADD COLUMN and a DROP COLUMN, which change
// what MySQL can do as INSTANT: from 8.0.29 a reorder is INSTANT next to
// either, so the predicate must not report one there.
func TestNativeDDLMightCompleteAgainstMySQL(t *testing.T) {
	tt := testutils.NewTestTable(t, "feed_items", nativeDDLTable)
	current, err := ParseCreateTable(showCreateTable(t, tt.DB, tt.Name))
	require.NoError(t, err)
	variants := []struct{ name, prefix string }{
		{name: "alone"},
		{name: "with an added column", prefix: "ADD COLUMN `probe` int, "},
		{name: "with a dropped column", prefix: "DROP COLUMN `created_at`, "},
	}
	for _, tc := range nativeDDLCases {
		for _, variant := range variants {
			t.Run(tc.name+"/"+variant.name, func(t *testing.T) {
				alter := variant.prefix + tc.alter
				stmt := MustNew(fmt.Sprintf("ALTER TABLE `%s` %s", tt.Name, alter))[0]
				might, _ := stmt.NativeDDLMightComplete(current)
				if might {
					return
				}
				require.Error(t, stmt.AlgorithmInplaceConsideredSafe())
				_, err := tt.DB.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE `%s` ALGORITHM=INSTANT, %s", tt.Name, alter))
				require.Error(t, err, "MySQL performed %q as INSTANT", alter)
			})
		}
	}
}
