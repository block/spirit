package migration

import (
	"context"
	"log/slog"
	"testing"

	"github.com/block/mysql"
	parsermysql "github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/status"
	"github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/testutils"
	"github.com/stretchr/testify/require"
)

func TestAddExpressionDefault(t *testing.T) {
	t.Parallel()
	tt := testutils.NewTestTable(t, "expression_defaults", `CREATE TABLE expression_defaults (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, payload VARCHAR(32) NOT NULL)`)
	tt.SeedRows(t, "INSERT INTO expression_defaults (payload) SELECT 'original'", 128)
	r := NewTestRunner(t, "expression_defaults", "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()) AFTER id, ADD COLUMN token BINARY(16) NOT NULL DEFAULT (UUID_TO_BIN(UUID()))")
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	require.NoError(t, r.Run(t.Context()))
	require.False(t, r.usedInstantDDL)
	var count, uuids, tokens, valid int
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), `SELECT COUNT(*), COUNT(DISTINCT uuid), COUNT(DISTINCT token), SUM(IS_UUID(uuid)) FROM expression_defaults`).Scan(&count, &uuids, &tokens, &valid))
	require.Equal(t, 128, count)
	require.Equal(t, count, uuids)
	require.Equal(t, count, tokens)
	require.Equal(t, count, valid)
	_, err := tt.DB.ExecContext(t.Context(), "INSERT INTO expression_defaults (payload) VALUES ('after cutover')")
	require.NoError(t, err)
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), `SELECT IS_UUID(uuid), LENGTH(token) FROM expression_defaults WHERE payload = 'after cutover'`).Scan(&valid, &count))
	require.Equal(t, 1, valid)
	require.Equal(t, 16, count)
}

// The expression default can be added together with a unique index on the
// new column, a generated column computed from it, and a CHECK constraint on
// it. MySQL rejects each of these with 1674 just as it does the bare column.
func TestAddExpressionDefaultWithDependents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, table, alter string
		verify             func(t *testing.T, tt *testutils.TestTable)
	}{
		{
			name:  "unique index",
			table: "uuid_unique",
			alter: "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()), ADD UNIQUE INDEX uuid_idx (uuid)",
			verify: func(t *testing.T, tt *testutils.TestTable) {
				var nonUnique int
				require.NoError(t, tt.DB.QueryRowContext(t.Context(), `SELECT NON_UNIQUE FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'uuid_unique' AND INDEX_NAME = 'uuid_idx' AND COLUMN_NAME = 'uuid'`).Scan(&nonUnique))
				require.Zero(t, nonUnique)
				_, err := tt.DB.ExecContext(t.Context(), "INSERT INTO uuid_unique (payload, uuid) SELECT 'dup', uuid FROM uuid_unique LIMIT 1")
				require.ErrorIs(t, err, &mysql.MySQLError{Number: parsermysql.ErrDupEntry})
			},
		},
		{
			// Not MD5: MySQL 9.7 and later reject it in a generated column (3763).
			name:  "generated column",
			table: "uuid_generated",
			alter: "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()), ADD COLUMN uuid_hex CHAR(32) AS (REPLACE(uuid, '-', '')) STORED, ADD COLUMN uuid_prefix CHAR(8) AS (LEFT(uuid, 8)) VIRTUAL",
			verify: func(t *testing.T, tt *testutils.TestTable) {
				var mismatched int
				require.NoError(t, tt.DB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM uuid_generated
WHERE NOT (uuid_hex <=> REPLACE(uuid, '-', '')) OR NOT (uuid_prefix <=> LEFT(uuid, 8))`).Scan(&mismatched))
				require.Zero(t, mismatched)
			},
		},
		{
			name:  "check constraint",
			table: "uuid_check",
			alter: "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()) CHECK (IS_UUID(uuid)), ADD CONSTRAINT uuid_len CHECK (CHAR_LENGTH(uuid) = 36)",
			verify: func(t *testing.T, tt *testutils.TestTable) {
				var checks int
				require.NoError(t, tt.DB.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'uuid_check' AND CONSTRAINT_TYPE = 'CHECK'`).Scan(&checks))
				require.Equal(t, 2, checks)
				_, err := tt.DB.ExecContext(t.Context(), "INSERT INTO uuid_check (payload, uuid) VALUES ('bad', 'not-a-uuid')")
				require.ErrorIs(t, err, &mysql.MySQLError{Number: parsermysql.ErrCheckConstraintViolated})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tt := testutils.NewTestTable(t, tc.table, "CREATE TABLE "+tc.table+` (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, payload VARCHAR(32) NOT NULL)`)
			tt.SeedRows(t, "INSERT INTO "+tc.table+" (payload) SELECT 'original'", 128)
			r := NewTestRunner(t, tc.table, tc.alter)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			require.NoError(t, r.Run(t.Context()))
			require.False(t, r.usedInstantDDL)
			_, err := tt.DB.ExecContext(t.Context(), "INSERT INTO "+tc.table+" (payload) VALUES ('after cutover')")
			require.NoError(t, err)
			var count, distinct, valid int
			require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT COUNT(*), COUNT(DISTINCT uuid), SUM(IS_UUID(uuid)) FROM "+tc.table).Scan(&count, &distinct, &valid))
			require.Equal(t, 129, count)
			require.Equal(t, count, distinct)
			require.Equal(t, count, valid)
			tc.verify(t, tt)
		})
	}
}

// retryExpressionDefaults runs the fallback only for 1674 on a splittable
// ALTER, runs its two statements in order, stops at the first failure, and
// keeps the underlying MySQL error inspectable.
func TestRetryExpressionDefaults(t *testing.T) {
	t.Parallel()
	unsafe := &mysql.MySQLError{Number: parsermysql.ErrBinlogUnsafeSystemFunction, Message: "unsafe"}
	const alter = "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()), ADD UNIQUE INDEX uuid_idx (uuid)"
	addStmt := "ALTER TABLE `_t_new` ADD COLUMN `uuid` CHAR(36) NOT NULL, ADD UNIQUE `uuid_idx`(`uuid`), ALGORITHM=COPY"
	defaultStmt := "ALTER TABLE `_t_new` ALTER COLUMN `uuid` SET DEFAULT (UUID())"
	for _, tc := range []struct {
		name     string
		alter    string
		original error
		failAt   int // 1-based exec call that fails; 0 means none
		wantSQL  []string
		wantErr  error
	}{
		{name: "other mysql error", alter: alter, original: &mysql.MySQLError{Number: parsermysql.ErrDupFieldName}, wantErr: &mysql.MySQLError{Number: parsermysql.ErrDupFieldName}},
		{name: "non-mysql error", alter: alter, original: context.Canceled, wantErr: context.Canceled},
		{name: "unsplittable", alter: "ADD COLUMN uuid CHAR(36) DEFAULT (UUID()), DROP COLUMN payload", original: unsafe, wantErr: unsafe},
		{name: "add fails", alter: alter, original: unsafe, failAt: 1, wantSQL: []string{addStmt}, wantErr: &mysql.MySQLError{Number: parsermysql.ErrDupKeyName}},
		{name: "set default fails", alter: alter, original: unsafe, failAt: 2, wantSQL: []string{addStmt, defaultStmt}, wantErr: &mysql.MySQLError{Number: parsermysql.ErrDupKeyName}},
		{name: "success", alter: alter, original: unsafe, wantSQL: []string{addStmt, defaultStmt}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := &tableChange{
				newTable: &table.TableInfo{TableName: "_t_new"},
				runner:   &Runner{logger: slog.New(slog.DiscardHandler)},
			}
			var executed []string
			exec := func(_ context.Context, stmt string) error {
				executed = append(executed, stmt)
				if len(executed) == tc.failAt {
					return &mysql.MySQLError{Number: parsermysql.ErrDupKeyName, Message: "injected"}
				}
				return nil
			}
			err := c.retryExpressionDefaults(t.Context(), exec, tc.alter, tc.original)
			require.Equal(t, tc.wantSQL, executed)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			if tc.failAt == 0 {
				require.Equal(t, tc.original, err, "the original error must be returned unchanged")
			}
		})
	}
}

// Resume must use the original ALTER and the fully prepared shadow. Source
// updates replay only the shared columns; the new UUID is generated on insert.
func TestAddExpressionDefaultResume(t *testing.T) {
	t.Parallel()
	dbName, db := testutils.CreateUniqueTestDatabase(t)
	testutils.RunSQLInDatabase(t, dbName, "CREATE TABLE uuid_resume (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, payload INT NOT NULL)")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO uuid_resume (payload) VALUES (10)")
	for range 12 {
		testutils.RunSQLInDatabase(t, dbName, "INSERT INTO uuid_resume (payload) SELECT payload FROM uuid_resume")
	}
	const alter = "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()) AFTER id"
	r := NewTestRunner(t, "uuid_resume", alter, WithDBName(dbName), WithDeferCutOver())
	running := startTestRun(t, r.Run, r.Close)
	waitForStatus(t, r, status.WaitingOnSentinelTable, running)
	require.NoError(t, r.DumpCheckpoint(t.Context()))
	running.cancel()
	require.ErrorIs(t, running.wait(t), context.Canceled)
	require.NoError(t, r.Close())

	// These changes must be replayed from the checkpoint when the run resumes.
	testutils.RunSQLInDatabase(t, dbName, "UPDATE uuid_resume SET payload = 11 WHERE id = 1")
	testutils.RunSQLInDatabase(t, dbName, "DELETE FROM uuid_resume WHERE id = 2")
	testutils.RunSQLInDatabase(t, dbName, "INSERT INTO uuid_resume (payload) VALUES (40)")
	testutils.RunSQLInDatabase(t, dbName, "DROP TABLE _spirit_sentinel")
	r2 := NewTestRunner(t, "uuid_resume", alter, WithDBName(dbName))
	t.Cleanup(func() { require.NoError(t, r2.Close()) })
	require.NoError(t, r2.Run(t.Context()))
	require.True(t, r2.usedResumeFromCheckpoint.Load())
	var count, distinct, valid, total int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*), COUNT(DISTINCT uuid), SUM(IS_UUID(uuid)), SUM(payload) FROM uuid_resume").Scan(&count, &distinct, &valid, &total))
	require.Equal(t, 4096, count)
	require.Equal(t, count, distinct)
	require.Equal(t, count, valid)
	require.Equal(t, 40991, total)
}

func TestExpressionDefaultMixedAlterStillFails(t *testing.T) {
	t.Parallel()
	tt := testutils.NewTestTable(t, "uuid_mixed", "CREATE TABLE uuid_mixed (id BIGINT NOT NULL PRIMARY KEY, payload INT NOT NULL)")
	_, err := tt.DB.ExecContext(t.Context(), "INSERT INTO uuid_mixed VALUES (1, 42)")
	require.NoError(t, err)
	r := NewTestRunner(t, "uuid_mixed", "ADD COLUMN uuid CHAR(36) NOT NULL DEFAULT (UUID()), DROP COLUMN payload")
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	require.ErrorIs(t, r.Run(t.Context()), &mysql.MySQLError{Number: parsermysql.ErrBinlogUnsafeSystemFunction})
	var payload int
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT payload FROM uuid_mixed WHERE id = 1").Scan(&payload))
	require.Equal(t, 42, payload)
	var columns int
	require.NoError(t, tt.DB.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'uuid_mixed' AND COLUMN_NAME = 'uuid'").Scan(&columns))
	require.Zero(t, columns)
}
