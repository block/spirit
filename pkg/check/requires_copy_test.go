package check

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const requiresCopyCurrent = "CREATE TABLE `feed_items` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `type` int NOT NULL,\n" +
	"  `updated_at` datetime NOT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

func TestRequiresCopy(t *testing.T) {
	t.Run("judged against the current definition", func(t *testing.T) {
		requires, reason, err := RequiresCopy("ALTER TABLE `feed_items` MODIFY `type` int NOT NULL AFTER `updated_at`", requiresCopyCurrent)
		require.NoError(t, err)
		assert.True(t, requires)
		assert.Equal(t, "moves column `type`", reason)
	})
	t.Run("without a definition only the statement is judged", func(t *testing.T) {
		requires, reason, err := RequiresCopy("ALTER TABLE `feed_items` MODIFY `type` int NOT NULL AFTER `updated_at`", "")
		require.NoError(t, err)
		assert.False(t, requires)
		assert.Empty(t, reason)

		requires, reason, err = RequiresCopy("ALTER TABLE `feed_items` ADD INDEX `idx_type` (`type`)", "")
		require.NoError(t, err)
		assert.True(t, requires)
		assert.Equal(t, "adds index `idx_type`", reason)
	})
	t.Run("an instant change does not require a copy", func(t *testing.T) {
		requires, reason, err := RequiresCopy("ALTER TABLE `feed_items` ADD COLUMN `extra` int", requiresCopyCurrent)
		require.NoError(t, err)
		assert.False(t, requires)
		assert.Empty(t, reason)
	})
	t.Run("a statement that is not an ALTER TABLE does not require a copy", func(t *testing.T) {
		requires, reason, err := RequiresCopy("CREATE TABLE `other` (`id` int PRIMARY KEY)", "")
		require.NoError(t, err)
		assert.False(t, requires)
		assert.Empty(t, reason)
	})
}

func TestRequiresCopyRejectsInput(t *testing.T) {
	for _, tc := range []struct {
		name, stmt, current, wantErr string
	}{
		{name: "unparseable statement", stmt: "ALTER TABLE", wantErr: "parse statement"},
		{name: "two statements", stmt: "ALTER TABLE `a` ADD COLUMN `x` int; ALTER TABLE `b` ADD COLUMN `y` int", wantErr: "exactly one statement, got 2"},
		{name: "unparseable definition", stmt: "ALTER TABLE `feed_items` ADD COLUMN `x` int", current: "CREATE TABLE", wantErr: "parse current definition of table \"feed_items\""},
		{name: "definition in another schema", stmt: "ALTER TABLE `live`.`feed_items` MODIFY `type` int NOT NULL FIRST", current: strings.Replace(requiresCopyCurrent, "CREATE TABLE `feed_items`", "CREATE TABLE `archive`.`feed_items`", 1), wantErr: "current definition is for table \"feed_items\" in schema \"archive\" but the statement alters it in schema \"live\""},
		{name: "definition of another table", stmt: "ALTER TABLE `other` ADD COLUMN `x` int", current: requiresCopyCurrent, wantErr: "current definition is for table \"feed_items\" but the statement alters table \"other\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := RequiresCopy(tc.stmt, tc.current)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
