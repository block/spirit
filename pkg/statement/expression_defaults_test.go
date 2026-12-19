package statement

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSplitAddColumnExpressionDefaults(t *testing.T) {
	for _, tc := range []struct{ name, alter, add, defaults string }{
		{"uuid", "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()) AFTER id", "ADD COLUMN `uuid` CHAR(36) NOT NULL AFTER `id`", "ALTER COLUMN `uuid` SET DEFAULT (UUID())"},
		{"multiple", "ADD COLUMN (u CHAR(36) DEFAULT (UUID()), b BINARY(16) DEFAULT (UUID_TO_BIN(UUID())), n INT DEFAULT 7)", "ADD COLUMN (`u` CHAR(36), `b` BINARY(16), `n` INT DEFAULT 7)", "ALTER COLUMN `u` SET DEFAULT (UUID()), ALTER COLUMN `b` SET DEFAULT (UUID_TO_BIN(UUID()))"},
		{"quoted", "ADD COLUMN `u``id` CHAR(36) NOT NULL DEFAULT (UUID()) COMMENT '100% ready' FIRST", "ADD COLUMN `u``id` CHAR(36) NOT NULL COMMENT '100% ready' FIRST", "ALTER COLUMN `u``id` SET DEFAULT (UUID())"},
		{"literal", "ADD COLUMN n INT DEFAULT 42", "", ""},
		{"timestamp", "ADD COLUMN ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP", "", ""},
		{"mixed", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), DROP COLUMN old", "", ""},
		{"unique index", "ADD COLUMN u CHAR(36) NOT NULL DEFAULT (UUID()), ADD UNIQUE INDEX uidx(u)", "ADD COLUMN `u` CHAR(36) NOT NULL, ADD UNIQUE `uidx`(`u`)", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		// The ALTER that Diff produces for a target schema adding a UUID column with a unique key.
		{"diff output", "ADD COLUMN `uuid` char(36) NOT NULL DEFAULT (uuid()) AFTER `id`, ADD UNIQUE INDEX `uuid` (`uuid`)", "ADD COLUMN `uuid` CHAR(36) NOT NULL AFTER `id`, ADD UNIQUE `uuid`(`uuid`)", "ALTER COLUMN `uuid` SET DEFAULT (UUID())"},
		{"inline unique", "ADD COLUMN u CHAR(36) NOT NULL DEFAULT (UUID()) UNIQUE", "ADD COLUMN `u` CHAR(36) NOT NULL UNIQUE KEY", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		{"secondary index", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD INDEX idx(u)", "ADD COLUMN `u` CHAR(36), ADD INDEX `idx`(`u`)", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		{"primary key", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD PRIMARY KEY (u)", "", ""},
		{"inline primary key", "ADD COLUMN u CHAR(36) DEFAULT (UUID()) PRIMARY KEY", "", ""},
		{"foreign key", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD FOREIGN KEY (u) REFERENCES p(u)", "", ""},
		{"inline foreign key", "ADD COLUMN u CHAR(36) DEFAULT (UUID()) REFERENCES p(u)", "", ""},
		{"auto increment", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD COLUMN n BIGINT AUTO_INCREMENT", "", ""},
		{"column reference", "ADD COLUMN u VARCHAR(80) DEFAULT (CONCAT(UUID(), id))", "", ""},
		{"dependent default", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD COLUMN v CHAR(36) DEFAULT (u)", "", ""},
		{"generated", "ADD COLUMN u CHAR(36) NOT NULL DEFAULT (UUID()), ADD COLUMN h CHAR(32) AS (REPLACE(u, '-', '')) STORED", "ADD COLUMN `u` CHAR(36) NOT NULL, ADD COLUMN `h` CHAR(32) GENERATED ALWAYS AS(REPLACE(`u`, _UTF8MB4'-', _UTF8MB4'')) STORED", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		{"check", "ADD COLUMN u CHAR(36) DEFAULT (UUID()) CHECK (IS_UUID(u))", "ADD COLUMN `u` CHAR(36) CHECK(IS_UUID(`u`)) ENFORCED", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		{"table check", "ADD COLUMN u CHAR(36) DEFAULT (UUID()), ADD CONSTRAINT chk_u CHECK (IS_UUID(u))", "ADD COLUMN `u` CHAR(36), ADD CONSTRAINT `chk_u` CHECK(IS_UUID(`u`)) ENFORCED", "ALTER COLUMN `u` SET DEFAULT (UUID())"},
		{"constraints only", "ADD UNIQUE INDEX uidx(u), ADD CONSTRAINT chk_u CHECK (IS_UUID(u))", "", ""},
		{"duplicate default", "ADD COLUMN u CHAR(36) DEFAULT (UUID()) DEFAULT 'x'", "", ""},
		{"multiple statements", "ADD COLUMN u CHAR(36) DEFAULT (UUID()); ALTER TABLE t ADD COLUMN n INT", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			add, defaults, err := SplitAddColumnExpressionDefaults(tc.alter)
			require.NoError(t, err)
			require.Equal(t, tc.add, add)
			require.Equal(t, tc.defaults, defaults)
		})
	}
	_, _, err := SplitAddColumnExpressionDefaults("not valid sql")
	require.Error(t, err)
	// The parser itself rejects a generated column with a default, so the
	// split never sees one.
	_, _, err = SplitAddColumnExpressionDefaults("ADD COLUMN n INT AS (id+1) DEFAULT (RAND())")
	require.Error(t, err)
}
