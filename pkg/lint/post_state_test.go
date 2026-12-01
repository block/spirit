package lint

import (
	"strings"
	"testing"

	"github.com/block/spirit/pkg/statement"
	"github.com/stretchr/testify/require"
)

// findTable returns the post-state table with the given name (case-insensitive)
// or nil if none matches. PostState keys its internal map by lower-cased name
// but preserves the original casing on TableName, so callers shouldn't have to
// guess the case the post-state produced.
func findTable(tables []*statement.CreateTable, name string) *statement.CreateTable {
	for _, t := range tables {
		if strings.EqualFold(t.TableName, name) {
			return t
		}
	}
	return nil
}

// TestPostState_RenameTable verifies that ALTER … RENAME TO surfaces the
// table under its new name in the post-state, and that the old name is gone.
func TestPostState_RenameTable(t *testing.T) {
	existing, err := statement.ParseCreateTable("CREATE TABLE Foo (id INT PRIMARY KEY)")
	require.NoError(t, err)

	rename, err := statement.New("ALTER TABLE Foo RENAME TO bar")
	require.NoError(t, err)

	post := PostState([]*statement.CreateTable{existing}, rename)
	require.Len(t, post, 1)
	require.Equal(t, "bar", post[0].TableName)
}

// TestPostState_TableOptionEngine verifies that ALTER TABLE … ENGINE=… is
// applied to TableOptions in the post-state.
func TestPostState_TableOptionEngine(t *testing.T) {
	existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY) ENGINE=MyISAM")
	require.NoError(t, err)
	require.NotNil(t, existing.TableOptions)
	require.NotNil(t, existing.TableOptions.Engine)
	require.Equal(t, "MyISAM", *existing.TableOptions.Engine)

	alter, err := statement.New("ALTER TABLE t1 ENGINE=InnoDB")
	require.NoError(t, err)

	post := PostState([]*statement.CreateTable{existing}, alter)
	t1 := findTable(post, "t1")
	require.NotNil(t, t1)
	require.NotNil(t, t1.TableOptions)
	require.NotNil(t, t1.TableOptions.Engine)
	require.Equal(t, "InnoDB", *t1.TableOptions.Engine)
}

// TestPostState_TableOptionAutoIncrement verifies that ALTER TABLE …
// AUTO_INCREMENT=… is applied to TableOptions in the post-state.
func TestPostState_TableOptionAutoIncrement(t *testing.T) {
	existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT NOT NULL AUTO_INCREMENT, PRIMARY KEY (id)) AUTO_INCREMENT=100")
	require.NoError(t, err)

	alter, err := statement.New("ALTER TABLE t1 AUTO_INCREMENT=1000000000")
	require.NoError(t, err)

	post := PostState([]*statement.CreateTable{existing}, alter)
	t1 := findTable(post, "t1")
	require.NotNil(t, t1)
	require.NotNil(t, t1.TableOptions)
	require.NotNil(t, t1.TableOptions.AutoIncrement)
	require.Equal(t, uint64(1000000000), *t1.TableOptions.AutoIncrement)
}

// TestPostState_AddDropForeignKey verifies that ADD CONSTRAINT FOREIGN KEY
// and DROP FOREIGN KEY mutate the Constraints slice in the post-state.
func TestPostState_AddDropForeignKey(t *testing.T) {
	existing, err := statement.ParseCreateTable(`CREATE TABLE orders (
		id INT PRIMARY KEY,
		user_id INT,
		CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id)
	)`)
	require.NoError(t, err)
	require.Len(t, existing.Constraints, 1)

	drop, err := statement.New("ALTER TABLE orders DROP FOREIGN KEY fk_user")
	require.NoError(t, err)
	postAfterDrop := PostState([]*statement.CreateTable{existing}, drop)
	t1 := findTable(postAfterDrop, "orders")
	require.NotNil(t, t1)
	fkCount := 0
	for _, c := range t1.Constraints {
		if c.Type == "FOREIGN KEY" {
			fkCount++
		}
	}
	require.Equal(t, 0, fkCount, "DROP FOREIGN KEY should remove the constraint from post-state")

	clean, err := statement.ParseCreateTable(`CREATE TABLE orders (
		id INT PRIMARY KEY,
		user_id INT
	)`)
	require.NoError(t, err)
	add, err := statement.New("ALTER TABLE orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id)")
	require.NoError(t, err)
	postAfterAdd := PostState([]*statement.CreateTable{clean}, add)
	t1 = findTable(postAfterAdd, "orders")
	require.NotNil(t, t1)
	fkCount = 0
	for _, c := range t1.Constraints {
		if c.Type == "FOREIGN KEY" {
			fkCount++
		}
	}
	require.Equal(t, 1, fkCount, "ADD CONSTRAINT FOREIGN KEY should appear in post-state")
}

// constraintNames returns the names of post-state constraints of the given
// type, and indexNames the same for indexes. Both keep the assertions below
// readable when a table carries several constraints.
func constraintNames(t *statement.CreateTable, typeMatch string) []string {
	var out []string
	for _, c := range t.Constraints {
		if c.Type == typeMatch {
			out = append(out, c.Name)
		}
	}
	return out
}

func indexNames(t *statement.CreateTable, typeMatch string) []string {
	var out []string
	for _, idx := range t.Indexes {
		if idx.Type == typeMatch {
			out = append(out, idx.Name)
		}
	}
	return out
}

// TestPostState_DropCheck is a regression test for a latent bug found while
// fixing block/spirit#1183: the DROP CHECK branch read the constraint name
// from spec.Name, but that production stores it on spec.Constraint. spec.Name
// is empty, and removeConstraint short-circuits on an empty name, so the
// branch removed nothing and DROP CHECK was a no-op in the post-state.
func TestPostState_DropCheck(t *testing.T) {
	existing, err := statement.ParseCreateTable(`CREATE TABLE t1 (
		id INT PRIMARY KEY,
		age INT,
		CONSTRAINT chk_age CHECK (age >= 18)
	)`)
	require.NoError(t, err)
	require.Equal(t, []string{"chk_age"}, constraintNames(existing, "CHECK"))

	drop, err := statement.New("ALTER TABLE t1 DROP CHECK chk_age")
	require.NoError(t, err)

	post := findTable(PostState([]*statement.CreateTable{existing}, drop), "t1")
	require.NotNil(t, post)
	require.Empty(t, constraintNames(post, "CHECK"), "DROP CHECK should remove the constraint from post-state")
}

// TestPostState_DropConstraint verifies that DROP CONSTRAINT resolves against
// whichever of the table's CHECK, FOREIGN KEY and UNIQUE constraints owns the
// name — the set MySQL resolves it against — and leaves the rest alone.
func TestPostState_DropConstraint(t *testing.T) {
	const create = `CREATE TABLE t1 (
		id INT PRIMARY KEY,
		name VARCHAR(50),
		user_id INT,
		age INT,
		CONSTRAINT uq_name UNIQUE (name),
		CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id),
		CONSTRAINT chk_age CHECK (age >= 18),
		KEY idx_age (age)
	)`

	testCases := []struct {
		name          string
		alter         string
		wantChecks    []string
		wantFKs       []string
		wantUniques   []string
		wantPlainKeys []string
	}{
		{
			name:          "unique",
			alter:         "ALTER TABLE t1 DROP CONSTRAINT uq_name",
			wantChecks:    []string{"chk_age"},
			wantFKs:       []string{"fk_user"},
			wantUniques:   nil,
			wantPlainKeys: []string{"idx_age"},
		},
		{
			name:          "foreign key",
			alter:         "ALTER TABLE t1 DROP CONSTRAINT fk_user",
			wantChecks:    []string{"chk_age"},
			wantFKs:       nil,
			wantUniques:   []string{"uq_name"},
			wantPlainKeys: []string{"idx_age"},
		},
		{
			name:          "check",
			alter:         "ALTER TABLE t1 DROP CONSTRAINT chk_age",
			wantChecks:    nil,
			wantFKs:       []string{"fk_user"},
			wantUniques:   []string{"uq_name"},
			wantPlainKeys: []string{"idx_age"},
		},
		{
			// MySQL rejects this (the name is a non-unique index, which
			// DROP CONSTRAINT does not resolve against). The post-state
			// must not remove it either.
			name:          "non-unique index is not a constraint",
			alter:         "ALTER TABLE t1 DROP CONSTRAINT idx_age",
			wantChecks:    []string{"chk_age"},
			wantFKs:       []string{"fk_user"},
			wantUniques:   []string{"uq_name"},
			wantPlainKeys: []string{"idx_age"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			existing, err := statement.ParseCreateTable(create)
			require.NoError(t, err)
			alter, err := statement.New(tc.alter)
			require.NoError(t, err)

			post := findTable(PostState([]*statement.CreateTable{existing}, alter), "t1")
			require.NotNil(t, post)
			require.Equal(t, tc.wantChecks, constraintNames(post, "CHECK"))
			require.Equal(t, tc.wantFKs, constraintNames(post, "FOREIGN KEY"))
			require.Equal(t, tc.wantUniques, indexNames(post, "UNIQUE"))
			require.Equal(t, tc.wantPlainKeys, indexNames(post, "INDEX"))
		})
	}
}

// TestPostState_DropConstraintInlineUnique covers the inline
// `col TYPE UNIQUE` form, whose implicit index takes the column's name and
// never appears in Indexes.
func TestPostState_DropConstraintInlineUnique(t *testing.T) {
	existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY, name VARCHAR(50) UNIQUE)")
	require.NoError(t, err)

	drop, err := statement.New("ALTER TABLE t1 DROP CONSTRAINT name")
	require.NoError(t, err)

	post := findTable(PostState([]*statement.CreateTable{existing}, drop), "t1")
	require.NotNil(t, post)
	for _, c := range post.Columns {
		if strings.EqualFold(c.Name, "name") {
			require.False(t, c.Unique, "DROP CONSTRAINT should clear the inline UNIQUE flag")
		}
	}
}

// TestPostState_MigratedLinters_FixingAltersSilenceWarnings verifies the
// post-state convention across the six linters migrated in this change:
// an ALTER that fixes the legacy issue should silence the warning.
func TestPostState_MigratedLinters_FixingAltersSilenceWarnings(t *testing.T) {
	t.Run("allow_engine: ALTER ENGINE=InnoDB silences legacy MyISAM", func(t *testing.T) {
		existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY) ENGINE=MyISAM")
		require.NoError(t, err)
		fix, err := statement.New("ALTER TABLE t1 ENGINE=InnoDB")
		require.NoError(t, err)

		linter := &AllowEngine{}
		require.NoError(t, linter.Configure(linter.DefaultConfig()))
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})

	t.Run("allow_charset: MODIFY COLUMN to utf8mb4 silences legacy latin1", func(t *testing.T) {
		existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY, n VARCHAR(50) CHARACTER SET latin1)")
		require.NoError(t, err)
		fix, err := statement.New("ALTER TABLE t1 MODIFY COLUMN n VARCHAR(50) CHARACTER SET utf8mb4")
		require.NoError(t, err)

		linter := &AllowCharset{charsets: []string{"utf8mb4"}}
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})

	t.Run("has_foreign_key: DROP FOREIGN KEY silences the FK warning", func(t *testing.T) {
		existing, err := statement.ParseCreateTable(`CREATE TABLE orders (
			id INT PRIMARY KEY,
			user_id INT,
			CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id)
		)`)
		require.NoError(t, err)
		fix, err := statement.New("ALTER TABLE orders DROP FOREIGN KEY fk_user")
		require.NoError(t, err)

		linter := &HasFKLinter{}
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})

	t.Run("name_case: RENAME to lowercase silences legacy uppercase", func(t *testing.T) {
		existing, err := statement.ParseCreateTable("CREATE TABLE USERS (id INT PRIMARY KEY)")
		require.NoError(t, err)
		fix, err := statement.New("ALTER TABLE USERS RENAME TO users")
		require.NoError(t, err)

		linter := &NameCaseLinter{}
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})

	t.Run("reserved_words: DROP COLUMN silences legacy reserved column name", func(t *testing.T) {
		existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY, `select` INT)")
		require.NoError(t, err)
		fix, err := statement.New("ALTER TABLE t1 DROP COLUMN `select`")
		require.NoError(t, err)

		linter := &ReservedWordsLinter{}
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})

	t.Run("auto_inc_capacity: ALTER MODIFY widens column type silences capacity warning", func(t *testing.T) {
		// Legacy table: SMALLINT auto-inc at 60000 (~91% of 65535, over the 85% default threshold).
		existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id SMALLINT UNSIGNED NOT NULL AUTO_INCREMENT, PRIMARY KEY (id)) AUTO_INCREMENT=60000")
		require.NoError(t, err)
		linter := &AutoIncCapacityLinter{}
		require.NoError(t, linter.Configure(linter.DefaultConfig()))
		// Sanity: linter fires without any change.
		require.NotEmpty(t, linter.Lint([]*statement.CreateTable{existing}, nil))

		// Widen to BIGINT: post-state column is BIGINT, 60000 is far below threshold.
		fix, err := statement.New("ALTER TABLE t1 MODIFY COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT")
		require.NoError(t, err)
		require.Empty(t, linter.Lint([]*statement.CreateTable{existing}, fix))
	})
}

// TestPostState_ColumnCharsetCollation verifies that ADD/MODIFY COLUMN carries
// the column's charset and collation into the post-state column, whether they
// were written on the type or as a separate COLLATE option. type_pedantic's
// collation rule reads these, so without them an ALTER that converges a
// collation would keep reporting the violation it fixes.
func TestPostState_ColumnCharsetCollation(t *testing.T) {
	existing, err := statement.ParseCreateTable("CREATE TABLE t1 (id INT PRIMARY KEY, n VARCHAR(50)) DEFAULT CHARSET=latin1")
	require.NoError(t, err)

	t.Run("charset and collation on the type", func(t *testing.T) {
		fix, err := statement.New("ALTER TABLE t1 MODIFY COLUMN n VARCHAR(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
		require.NoError(t, err)
		post := findTable(PostState([]*statement.CreateTable{existing}, fix), "t1")
		require.NotNil(t, post)
		col := post.Columns.ByName("n")
		require.NotNil(t, col)
		require.NotNil(t, col.Charset)
		require.Equal(t, "utf8mb4", *col.Charset)
		require.NotNil(t, col.Collation)
		require.Equal(t, "utf8mb4_general_ci", *col.Collation)
	})

	t.Run("distinct COLLATE options in one ALTER do not alias", func(t *testing.T) {
		// ColumnDef.Options is a slice of *ColumnOption, so &opt.StrValue
		// addresses a field inside a distinct heap object per option — no
		// iteration can overwrite another's value.
		fix, err := statement.New("ALTER TABLE t1 ADD COLUMN x VARCHAR(50) COLLATE utf8mb4_bin, ADD COLUMN y VARCHAR(50) COLLATE utf8mb4_general_ci")
		require.NoError(t, err)
		post := findTable(PostState([]*statement.CreateTable{existing}, fix), "t1")
		require.NotNil(t, post)
		for name, want := range map[string]string{"x": "utf8mb4_bin", "y": "utf8mb4_general_ci"} {
			col := post.Columns.ByName(name)
			require.NotNil(t, col, "column %s", name)
			require.NotNil(t, col.Collation, "column %s", name)
			require.Equal(t, want, *col.Collation, "column %s", name)
		}
	})

	t.Run("bare COLLATE option", func(t *testing.T) {
		fix, err := statement.New("ALTER TABLE t1 ADD COLUMN n2 VARCHAR(50) COLLATE utf8mb4_0900_ai_ci")
		require.NoError(t, err)
		post := findTable(PostState([]*statement.CreateTable{existing}, fix), "t1")
		require.NotNil(t, post)
		col := post.Columns.ByName("n2")
		require.NotNil(t, col)
		require.NotNil(t, col.Collation)
		require.Equal(t, "utf8mb4_0900_ai_ci", *col.Collation)
	})
}

// TestPostState_CreateTableLike verifies a CREATE TABLE ... LIKE takes the
// source's definition, without its foreign keys, which LIKE does not copy.
func TestPostState_CreateTableLike(t *testing.T) {
	existing, err := statement.ParseCreateTable(`CREATE TABLE src (
		id BIGINT NOT NULL PRIMARY KEY,
		parent_id BIGINT,
		CONSTRAINT chk_id CHECK (id > 0),
		CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES parent (id)
	) ENGINE=InnoDB`)
	require.NoError(t, err)
	like, err := statement.New("CREATE TABLE dst LIKE src")
	require.NoError(t, err)

	post := PostState([]*statement.CreateTable{existing}, like)
	dst := findTable(post, "dst")
	require.NotNil(t, dst)
	require.Equal(t, "dst", dst.TableName)
	require.Nil(t, dst.Raw)
	require.Len(t, dst.Columns, 2)
	require.Equal(t, []string{"id"}, primaryKeyColumns(dst))
	require.Len(t, dst.Constraints, 1)
	require.Equal(t, "CHECK", dst.Constraints[0].Type)
	require.Equal(t, "InnoDB", *dst.TableOptions.Engine)

	// The source is unchanged.
	src := findTable(post, "src")
	require.Len(t, src.Constraints, 2)
}

// TestPostState_CreateTableLikeUnknownSource verifies a LIKE whose source is
// not known keeps its own definition, with the LIKE in Raw.
func TestPostState_CreateTableLikeUnknownSource(t *testing.T) {
	like, err := statement.New("CREATE TABLE dst LIKE missing")
	require.NoError(t, err)
	post := PostState(nil, like)
	require.Len(t, post, 1)
	require.True(t, isUnresolvedLike(post[0]))
}

// TestNewTablesInChanges_FollowsRename verifies a created table renamed later
// in the changes is known by its new name, as PostState keys it.
func TestNewTablesInChanges_FollowsRename(t *testing.T) {
	var changes []*statement.AbstractStatement
	for _, sql := range []string{
		"CREATE TABLE t1 (id BIGINT PRIMARY KEY)",
		"ALTER TABLE t1 RENAME TO T2",
		"ALTER TABLE existing RENAME TO t3",
	} {
		stmts, err := statement.New(sql)
		require.NoError(t, err)
		changes = append(changes, stmts...)
	}
	require.Equal(t, map[string]bool{"t2": true}, newTablesInChanges(changes))
}

// TestPostState_DropTable verifies that a table the changes drop is not in the
// post-state, including every table a single DROP TABLE names.
func TestPostState_DropTable(t *testing.T) {
	existing := parseTables(t,
		"CREATE TABLE orders (id INT PRIMARY KEY)",
		"CREATE TABLE legacy_events (id INT PRIMARY KEY)",
		"CREATE TABLE legacy_jobs (id INT PRIMARY KEY)",
	)

	drop, err := statement.New("DROP TABLE legacy_events, LEGACY_JOBS")
	require.NoError(t, err)

	post := PostState(existing, drop)
	require.Len(t, post, 1)
	require.Equal(t, "orders", post[0].TableName)
}

// TestPostState_DropTableNotInExisting verifies that dropping a table the
// existing schema does not hold leaves the post-state unchanged.
func TestPostState_DropTableNotInExisting(t *testing.T) {
	existing := parseTables(t, "CREATE TABLE orders (id INT PRIMARY KEY)")

	drop, err := statement.New("DROP TABLE IF EXISTS legacy_events")
	require.NoError(t, err)

	post := PostState(existing, drop)
	require.Len(t, post, 1)
	require.Equal(t, "orders", post[0].TableName)
}
