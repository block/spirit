package lint

import (
	"testing"

	"github.com/block/spirit/pkg/statement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// uncoveredDropMessage is the finding for dropping idx_a with no index left
// to cover it. on names its key parts, or is empty when the table is unknown.
func uncoveredDropMessage(on string) string {
	if on == "" {
		return `Index "idx_a" should be made invisible before dropping to ensure it's not needed`
	}
	return `Index "idx_a" on ` + on + ` should be made invisible before dropping to ensure it's not needed`
}

// lintIndexDrop runs the linter, configured to raise errors, on alterSQL
// against the table createSQL defines, and returns its single violation.
func lintIndexDrop(t *testing.T, createSQL, alterSQL string) Violation {
	t.Helper()
	ct, err := statement.ParseCreateTable(createSQL)
	require.NoError(t, err)
	stmts, err := statement.New(alterSQL)
	require.NoError(t, err)

	linter := &InvisibleIndexBeforeDropLinter{}
	require.NoError(t, linter.Configure(map[string]string{"raiseError": "true"}))
	violations := linter.Lint([]*statement.CreateTable{ct}, stmts)
	require.Len(t, violations, 1)
	return violations[0]
}

func requireCovered(t *testing.T, v Violation, message string) {
	t.Helper()
	assert.Equal(t, SeverityInfo, v.Severity)
	assert.Equal(t, message, v.Message)
	assert.Nil(t, v.Suggestion)
}

func requireUncovered(t *testing.T, v Violation, on string) {
	t.Helper()
	assert.Equal(t, SeverityError, v.Severity)
	assert.Equal(t, uncoveredDropMessage(on), v.Message)
	require.NotNil(t, v.Suggestion)
	assert.Contains(t, *v.Suggestion, "ALTER INDEX idx_a INVISIBLE")
}

func TestInvisibleIndexBeforeDrop_RebuiltOnSameColumnsIsInfo(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a))",
		"ALTER TABLE t DROP INDEX idx_a, ADD UNIQUE INDEX idx_a (a)")
	requireCovered(t, v, `Index "idx_a" is rebuilt on the same column "a", so queries that use it now can still use it. It does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_RebuiltWithPrimaryKeyAppendedIsInfo(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a))",
		"ALTER TABLE t DROP INDEX idx_a, ADD INDEX idx_a (a, id)")
	requireCovered(t, v, `Index "idx_a" is rebuilt as an index on columns ("a", "id"), which starts with its current column "a" followed by the primary key, the order it already keeps rows in. Queries that use it now can still use it, so it does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_DuplicateKeptIndexIsInfo(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" has the same column "a" as index "idx_a_copy", which the table keeps, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_KeptIndexContinuingWithPrimaryKeyIsInfo(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, b INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_id_b (a, id, b))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" is covered by index "idx_a_id_b" on columns ("a", "id", "b"), which the table keeps. That index starts with "idx_a"'s column "a" followed by the primary key, the order "idx_a" already keeps rows in, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_IndexAddedInSameAlterIsInfo(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a))",
		"ALTER TABLE t ADD INDEX idx_a_new (a), DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" has the same column "a" as index "idx_a_new", which this ALTER TABLE adds, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

// An index on (a, b) keeps rows with the same a ordered by b, not by the
// primary key, so a query that pages through one value of a by id has to sort.
func TestInvisibleIndexBeforeDrop_WiderIndexDoesNotCover(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, b INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_ab (a, b))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireUncovered(t, v, `column "a"`)
}

func TestInvisibleIndexBeforeDrop_WiderRebuildNamesTheOrderChange(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, b INT, PRIMARY KEY (id), INDEX idx_a (a))",
		"ALTER TABLE t DROP INDEX idx_a, ADD INDEX idx_a (a, b)")
	assert.Equal(t, SeverityError, v.Severity)
	assert.Equal(t, `Index "idx_a" is rebuilt as an index on columns ("a", "b") instead of column "a", which changes the order it keeps rows in, so queries that rely on its current order will have to sort.`, v.Message)
	require.NotNil(t, v.Suggestion)
	assert.Equal(t, "Add the new index under another name, make idx_a invisible, and drop it once no query needs it", *v.Suggestion)
}

func TestInvisibleIndexBeforeDrop_NarrowerRebuildNamesTheColumnsItLoses(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE ledger (id BIGINT NOT NULL, transaction_id BIGINT, tenant_id BIGINT, account_id BIGINT, PRIMARY KEY (id), UNIQUE KEY uq_txn (transaction_id, tenant_id, account_id))",
		"ALTER TABLE ledger DROP INDEX uq_txn, ADD UNIQUE INDEX uq_txn (transaction_id)")
	assert.Equal(t, SeverityError, v.Severity)
	assert.Equal(t, `Index "uq_txn" is rebuilt as an index on column "transaction_id" without "tenant_id" and "account_id", so queries that use it to filter or sort on "tenant_id" and "account_id" will read more rows.`, v.Message)
	require.NotNil(t, v.Suggestion)
	assert.Equal(t, "Add the new index under another name, make uq_txn invisible, and drop it once no query needs it", *v.Suggestion)
}

// Coverage depends on the primary key InnoDB appends to every secondary
// index, so it is never claimed when that key is unknown or changing.
func TestInvisibleIndexBeforeDrop_NoCoverageWithoutAStablePrimaryKey(t *testing.T) {
	tests := []struct {
		name   string
		create string
		alter  string
	}{
		{
			name:   "no primary key",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, INDEX idx_a (a), INDEX idx_a_copy (a))",
			alter:  "ALTER TABLE t DROP INDEX idx_a",
		},
		{
			name:   "primary key replaced",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))",
			alter:  "ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a, id), DROP INDEX idx_a",
		},
		{
			name:   "primary key column renamed",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))",
			alter:  "ALTER TABLE t RENAME COLUMN id TO t_id, DROP INDEX idx_a",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireUncovered(t, lintIndexDrop(t, tt.create, tt.alter), `column "a"`)
		})
	}
}

func TestInvisibleIndexBeforeDrop_UnknownTableIsNotCovered(t *testing.T) {
	stmts, err := statement.New("ALTER TABLE t DROP INDEX idx_a, ADD INDEX idx_a (a)")
	require.NoError(t, err)
	linter := &InvisibleIndexBeforeDropLinter{}
	require.NoError(t, linter.Configure(map[string]string{"raiseError": "true"}))
	violations := linter.Lint(nil, stmts)
	require.Len(t, violations, 1)
	requireUncovered(t, violations[0], "")
}

// Only an index queries can use covers the dropped one: not one that is or
// becomes invisible, and not one on a column the same ALTER TABLE removes.
func TestInvisibleIndexBeforeDrop_UnusableIndexesDoNotCover(t *testing.T) {
	tests := []struct {
		name   string
		create string
		alter  string
	}{
		{
			name:   "kept index is invisible",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a) INVISIBLE)",
			alter:  "ALTER TABLE t DROP INDEX idx_a",
		},
		{
			name:   "kept index made invisible in the same alter",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))",
			alter:  "ALTER TABLE t ALTER INDEX idx_a_copy INVISIBLE, DROP INDEX idx_a",
		},
		{
			name:   "added index is invisible",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a))",
			alter:  "ALTER TABLE t ADD INDEX idx_a_new (a) INVISIBLE, DROP INDEX idx_a",
		},
		{
			name:   "kept index uses a dropped column",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a INT, b INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_id_b (a, id, b))",
			alter:  "ALTER TABLE t DROP COLUMN b, DROP INDEX idx_a",
		},
		{
			name:   "kept full-text index",
			create: "CREATE TABLE t (id BIGINT NOT NULL, a VARCHAR(100), PRIMARY KEY (id), INDEX idx_a (a), FULLTEXT INDEX ft_a (a))",
			alter:  "ALTER TABLE t DROP INDEX idx_a",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := lintIndexDrop(t, tt.create, tt.alter)
			assert.Equal(t, SeverityError, v.Severity, "dropping idx_a has no usable replacement")
		})
	}
}

func TestInvisibleIndexBeforeDrop_PrefixLengthsAndDirection(t *testing.T) {
	tests := []struct {
		name    string
		dropped string
		kept    string
		covered bool
		// on is how an uncovered finding names the dropped index's key part.
		on string
	}{
		{name: "whole column covers a prefix", dropped: "(a(10))", kept: "(a)", covered: true},
		{name: "longer prefix covers a shorter one", dropped: "(a(10))", kept: "(a(20))", covered: true},
		{name: "shorter prefix does not cover a longer one", dropped: "(a(20))", kept: "(a(10))", on: `column "a(20)"`},
		{name: "prefix does not cover the whole column", dropped: "(a)", kept: "(a(10))", on: `column "a"`},
		{name: "same direction covers", dropped: "(a DESC)", kept: "(a DESC)", covered: true},
		{name: "opposite direction does not cover", dropped: "(a DESC)", kept: "(a)", on: `column "a DESC"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := lintIndexDrop(t,
				"CREATE TABLE t (id BIGINT NOT NULL, a VARCHAR(100), PRIMARY KEY (id), INDEX idx_a "+tt.dropped+", INDEX idx_kept "+tt.kept+")",
				"ALTER TABLE t DROP INDEX idx_a")
			if tt.covered {
				assert.Equal(t, SeverityInfo, v.Severity)
				assert.Contains(t, v.Message, `index "idx_kept"`)
				return
			}
			requireUncovered(t, v, tt.on)
		})
	}
}

func TestInvisibleIndexBeforeDrop_CompositePrimaryKeyIsAppendedOnlyWhereMissing(t *testing.T) {
	// idx_a stores (a, tenant_id, id); idx_a_tenant stores (a, tenant_id, id)
	// too, because InnoDB does not repeat tenant_id after holding it whole.
	v := lintIndexDrop(t,
		"CREATE TABLE t (tenant_id BIGINT NOT NULL, id BIGINT NOT NULL, a INT, PRIMARY KEY (tenant_id, id), INDEX idx_a (a), INDEX idx_a_tenant (a, tenant_id))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" is covered by index "idx_a_tenant" on columns ("a", "tenant_id"), which the table keeps. That index starts with "idx_a"'s column "a" followed by the primary key, the order "idx_a" already keeps rows in, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

// lintIndexDrops runs the linter, configured to raise errors, on alterSQL
// against the table createSQL defines, and returns every violation.
func lintIndexDrops(t *testing.T, createSQL, alterSQL string) []Violation {
	t.Helper()
	ct, err := statement.ParseCreateTable(createSQL)
	require.NoError(t, err)
	stmts, err := statement.New(alterSQL)
	require.NoError(t, err)
	linter := &InvisibleIndexBeforeDropLinter{}
	require.NoError(t, linter.Configure(map[string]string{"raiseError": "true"}))
	return linter.Lint([]*statement.CreateTable{ct}, stmts)
}

// Two copies of an index dropped together do not cover each other, whether one
// ALTER TABLE drops both or two ALTER TABLEs drop one each. After both run,
// nothing indexes a.
func TestInvisibleIndexBeforeDrop_CopiesDroppedTogetherAreNotCovered(t *testing.T) {
	for name, alter := range map[string]string{
		"one alter":  "ALTER TABLE t DROP INDEX idx_a_copy, DROP INDEX idx_a",
		"two alters": "ALTER TABLE t DROP INDEX idx_a_copy; ALTER TABLE t DROP INDEX idx_a",
	} {
		t.Run(name, func(t *testing.T) {
			violations := lintIndexDrops(t,
				"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))", alter)
			require.Len(t, violations, 2)
			for _, v := range violations {
				assert.Equal(t, SeverityError, v.Severity)
				assert.Contains(t, v.Message, "should be made invisible before dropping")
			}
		})
	}
}

// Making a unique index invisible keeps its constraint in force, so an index
// that serves its queries but not its uniqueness does not replace it. The
// finding keeps the configured severity and says what the table will accept.
func TestInvisibleIndexBeforeDrop_UniquenessMustSurvive(t *testing.T) {
	create := "CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), UNIQUE KEY idx_a (a))"
	tests := []struct {
		name       string
		alter      string
		message    string
		infoReason string
	}{
		{
			name:    "rebuilt as non-unique",
			alter:   "ALTER TABLE t DROP INDEX idx_a, ADD INDEX idx_a (a)",
			message: `Index "idx_a" enforces unique values of column "a", and no index left after this ALTER TABLE enforces that, so the table will accept duplicate values once it is dropped. Queries that use it now can use index "idx_a" on column "a", which this ALTER TABLE adds.`,
		},
		{
			name:    "rebuilt as unique on more columns",
			alter:   "ALTER TABLE t DROP INDEX idx_a, ADD UNIQUE INDEX idx_a (a, id)",
			message: `Index "idx_a" enforces unique values of column "a", and no index left after this ALTER TABLE enforces that, so the table will accept duplicate values once it is dropped. Queries that use it now can use index "idx_a" on columns ("a", "id"), which this ALTER TABLE adds.`,
		},
		{
			name:       "rebuilt as unique on the same column",
			alter:      "ALTER TABLE t DROP INDEX idx_a, ADD UNIQUE INDEX idx_a (a)",
			infoReason: `Index "idx_a" is rebuilt on the same column "a"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := lintIndexDrop(t, create, tt.alter)
			if tt.infoReason != "" {
				assert.Equal(t, SeverityInfo, v.Severity)
				assert.Contains(t, v.Message, tt.infoReason)
				return
			}
			assert.Equal(t, SeverityError, v.Severity)
			assert.Equal(t, tt.message, v.Message)
			require.NotNil(t, v.Suggestion)
			assert.Equal(t, `Keep a unique index on column "a" unless the table now allows duplicate values`, *v.Suggestion)
		})
	}
}

func TestInvisibleIndexBeforeDrop_UnnamedAddedIndexIsDescribedByItsColumns(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a))",
		"ALTER TABLE t ADD INDEX (a), DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" has the same column "a" as the index this ALTER TABLE adds on column "a", so queries that use it now can use that index. It does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_LongerPrefixIsNotDescribedAsTheSameColumns(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a VARCHAR(100), PRIMARY KEY (id), INDEX idx_a (a(10)), INDEX idx_a20 (a(20)))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" is covered by index "idx_a20" on column "a(20)", which the table keeps. That index starts with "idx_a"'s column "a(10)" followed by the primary key, the order "idx_a" already keeps rows in, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

func TestInvisibleIndexBeforeDrop_RenamedIndexIsNamedByItsNewName(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id), INDEX idx_a (a), INDEX idx_a_copy (a))",
		"ALTER TABLE t RENAME INDEX idx_a_copy TO idx_b, DROP INDEX idx_a")
	requireCovered(t, v, `Index "idx_a" has the same column "a" as index "idx_b", which the table keeps, so queries that use it now can use that index. It does not need to be made invisible first.`)
}

// With a descending primary key, idx_a stores (a, id DESC), so an index on
// (a, id) keeps rows in a different order and does not cover it.
func TestInvisibleIndexBeforeDrop_AppendedPrimaryKeyKeepsItsDirection(t *testing.T) {
	v := lintIndexDrop(t,
		"CREATE TABLE t (id BIGINT NOT NULL, a INT, PRIMARY KEY (id DESC), INDEX idx_a (a), INDEX idx_a_id (a, id))",
		"ALTER TABLE t DROP INDEX idx_a")
	requireUncovered(t, v, `column "a"`)
}
