package check

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const nativeDDLCurrent = "CREATE TABLE `feed_items` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `type` int NOT NULL,\n" +
	"  `updated_at` datetime NOT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

func TestNativeDDLMightComplete(t *testing.T) {
	t.Run("judged against the current definition", func(t *testing.T) {
		might, blocker, err := NativeDDLMightComplete("ALTER TABLE `feed_items` MODIFY `type` int NOT NULL AFTER `updated_at`", nativeDDLCurrent)
		require.NoError(t, err)
		assert.False(t, might)
		assert.Equal(t, "moves column `type`", blocker)
	})
	t.Run("without a definition only the statement is judged", func(t *testing.T) {
		might, blocker, err := NativeDDLMightComplete("ALTER TABLE `feed_items` MODIFY `type` int NOT NULL AFTER `updated_at`", "")
		require.NoError(t, err)
		assert.True(t, might)
		assert.Empty(t, blocker)

		might, blocker, err = NativeDDLMightComplete("ALTER TABLE `feed_items` ADD INDEX `idx_type` (`type`)", "")
		require.NoError(t, err)
		assert.False(t, might)
		assert.Equal(t, "adds index `idx_type`", blocker)
	})
	t.Run("an instant change might complete", func(t *testing.T) {
		might, blocker, err := NativeDDLMightComplete("ALTER TABLE `feed_items` ADD COLUMN `extra` int", nativeDDLCurrent)
		require.NoError(t, err)
		assert.True(t, might)
		assert.Empty(t, blocker)
	})
	t.Run("a statement that is not an ALTER TABLE might complete", func(t *testing.T) {
		might, blocker, err := NativeDDLMightComplete("CREATE TABLE `other` (`id` int PRIMARY KEY)", "")
		require.NoError(t, err)
		assert.True(t, might)
		assert.Empty(t, blocker)
	})
}

func TestNativeDDLMightCompleteRejectsInput(t *testing.T) {
	for _, tc := range []struct {
		name, stmt, current, wantErr string
	}{
		{name: "unparseable statement", stmt: "ALTER TABLE", wantErr: "parse statement"},
		{name: "two statements", stmt: "ALTER TABLE `a` ADD COLUMN `x` int; ALTER TABLE `b` ADD COLUMN `y` int", wantErr: "exactly one statement, got 2"},
		{name: "unparseable definition", stmt: "ALTER TABLE `feed_items` ADD COLUMN `x` int", current: "CREATE TABLE", wantErr: "parse current definition of table \"feed_items\""},
		{name: "definition of another table", stmt: "ALTER TABLE `other` ADD COLUMN `x` int", current: nativeDDLCurrent, wantErr: "current definition is for table \"feed_items\" but the statement alters table \"other\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := NativeDDLMightComplete(tc.stmt, tc.current)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
