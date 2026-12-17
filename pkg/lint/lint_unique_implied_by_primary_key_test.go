package lint

import (
	"testing"

	"github.com/block/spirit/pkg/statement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lintImpliedUnique runs the linter on createSQL and returns its violations.
func lintImpliedUnique(t *testing.T, createSQL string) []Violation {
	t.Helper()
	ct, err := statement.ParseCreateTable(createSQL)
	require.NoError(t, err)
	return (&UniqueImpliedByPrimaryKeyLinter{}).Lint([]*statement.CreateTable{ct}, nil)
}

func TestUniqueImpliedByPrimaryKey_HoldsEveryPKColumn(t *testing.T) {
	violations := lintImpliedUnique(t, `CREATE TABLE t1 (
		a INT, b INT, c INT, n INT,
		PRIMARY KEY (a, b, c),
		UNIQUE KEY ux (c, a, b, n)
	)`)
	require.Len(t, violations, 1)
	v := violations[0]
	assert.Equal(t, SeverityWarning, v.Severity)
	assert.Equal(t, `UNIQUE index "ux" on columns ("c", "a", "b", "n") holds every PRIMARY KEY column ("a", "b", "c"). The PRIMARY KEY already makes every row unique, so this constraint can never reject a row.`, v.Message)
	require.NotNil(t, v.Suggestion)
	assert.Equal(t, `Redefine index "ux" as INDEX (c, a, b, n), or drop it if no query needs it.`, *v.Suggestion)
}

// The suggestion drops trailing PK columns InnoDB appends anyway, so the
// non-unique index it proposes is not itself reported by redundant_indexes.
func TestUniqueImpliedByPrimaryKey_SuggestionDropsPKSuffix(t *testing.T) {
	tests := []struct {
		name, createTable, suggested string
	}{
		{
			name:        "full PK at the end",
			createTable: `CREATE TABLE t1 (a INT, b INT, x INT, PRIMARY KEY (a, b), UNIQUE KEY ux (x, a, b))`,
			suggested:   "x",
		},
		{
			name:        "PK completed out of order",
			createTable: `CREATE TABLE t1 (a INT, b INT, x INT, PRIMARY KEY (a, b), UNIQUE KEY ux (a, x, b))`,
			suggested:   "a, x",
		},
		{
			name:        "PK columns in reverse order",
			createTable: `CREATE TABLE t1 (a INT, b INT, PRIMARY KEY (a, b), UNIQUE KEY ux (b, a))`,
			suggested:   "b",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			violations := lintImpliedUnique(t, tt.createTable)
			require.Len(t, violations, 1)
			assert.Equal(t, tt.suggested, violations[0].Context["useful_columns"])
		})
	}
}

func TestUniqueImpliedByPrimaryKey_NotImplied(t *testing.T) {
	tests := []struct {
		name, createTable string
	}{
		{
			// Two rows can share x and a and differ in b.
			name:        "missing a PK column",
			createTable: `CREATE TABLE t1 (a INT, b INT, x INT, PRIMARY KEY (a, b), UNIQUE KEY ux (x, a))`,
		},
		{
			// Two rows can share the first 4 characters of code.
			name:        "shorter prefix of a PK column",
			createTable: `CREATE TABLE t1 (id INT, code VARCHAR(64), PRIMARY KEY (code(8)), UNIQUE KEY ux (id, code(4)))`,
		},
		{
			// redundant_indexes reports this one as a duplicate of the PK.
			name:        "same key parts as the PK",
			createTable: `CREATE TABLE t1 (a INT, b INT, PRIMARY KEY (a, b), UNIQUE KEY ux (a, b))`,
		},
		{
			name:        "non-unique index",
			createTable: `CREATE TABLE t1 (a INT, b INT, x INT, PRIMARY KEY (a, b), INDEX idx (x, a, b))`,
		},
		{
			name:        "no PK",
			createTable: `CREATE TABLE t1 (a INT, b INT, UNIQUE KEY ux (a, b))`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Empty(t, lintImpliedUnique(t, tt.createTable))
		})
	}
}

// Uniqueness depends on which values a key holds, not their order, so a
// descending part or a longer prefix still holds the PK column.
func TestUniqueImpliedByPrimaryKey_DirectionAndPrefix(t *testing.T) {
	tests := []struct {
		name, createTable string
	}{
		{
			name:        "descending part",
			createTable: `CREATE TABLE t1 (a INT, b INT, x INT, PRIMARY KEY (a, b), UNIQUE KEY ux (x, b DESC, a))`,
		},
		{
			name:        "whole column holds a PK prefix",
			createTable: `CREATE TABLE t1 (id INT, code VARCHAR(64), PRIMARY KEY (code(8)), UNIQUE KEY ux (id, code))`,
		},
		{
			name:        "same prefix as the PK",
			createTable: `CREATE TABLE t1 (id INT, code VARCHAR(64), PRIMARY KEY (code(8)), UNIQUE KEY ux (id, code(8)))`,
		},
		{
			name:        "longer prefix holds a shorter PK prefix",
			createTable: `CREATE TABLE t1 (id INT, code VARCHAR(64), PRIMARY KEY (code(8)), UNIQUE KEY ux (id, code(10)))`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Len(t, lintImpliedUnique(t, tt.createTable), 1)
		})
	}
}

// An ALTER that widens the PK to cover an existing UNIQUE index is the
// refactor that usually leaves one behind.
func TestUniqueImpliedByPrimaryKey_AlterPostState(t *testing.T) {
	ct, err := statement.ParseCreateTable(`CREATE TABLE t1 (id INT NOT NULL, b INT NOT NULL, c INT NOT NULL, n INT, PRIMARY KEY (id), UNIQUE KEY ux (b, c, n))`)
	require.NoError(t, err)
	linter := &UniqueImpliedByPrimaryKeyLinter{}
	require.Empty(t, linter.Lint([]*statement.CreateTable{ct}, nil), "PK (id) does not imply UNIQUE (b, c, n)")

	stmts, err := statement.New("ALTER TABLE t1 DROP PRIMARY KEY, ADD PRIMARY KEY (b, c)")
	require.NoError(t, err)
	violations := linter.Lint([]*statement.CreateTable{ct}, stmts)
	require.Len(t, violations, 1)
	assert.Equal(t, "ux", *violations[0].Location.Index)
}
