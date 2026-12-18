package check

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/utils"
)

func init() {
	register(check{name: "referencesprivilege", run: referencesPrivilegeCheck, phases: PhasePrivileges, runtimes: Migration})
}

// inlineForeignKeyVersion is the first MySQL version that creates a foreign
// key from a column's inline REFERENCES. Earlier versions parse it and ignore
// it, so it needs no privilege there.
const inlineForeignKeyVersion = "9.0.0"

// referencesPrivilegeCheck refuses a CREATE TABLE whose foreign keys reference
// a table the user has no REFERENCES privilege on. MySQL requires REFERENCES
// on a foreign key's parent table to create it, and checks it however the
// statement runs, so the statement would fail with error 1142.
//
// The user holds REFERENCES on a parent table through a global grant, a
// database-level grant on every database-level name that matches the parent's
// schema (see utils.DBLevelGrantsAll), or a table-level grant on the table,
// read from SHOW GRANTS like the privileges check. A column-level REFERENCES
// does not count: MySQL refuses the foreign key without REFERENCES on the
// whole table. A foreign key that references the table being created needs no
// privilege, so it is not checked. A column's inline REFERENCES is checked on
// the versions that create a foreign key from it (inlineForeignKeyVersion).
// Table names are compared the way the server compares them: exactly when
// lower_case_table_names is 0, and ignoring case otherwise.
func referencesPrivilegeCheck(ctx context.Context, r Resources, logger *slog.Logger) error {
	stmt := r.Change.Statement
	if stmt == nil || !stmt.IsCreateTable() {
		return nil
	}
	createTable, err := stmt.ParseCreateTable()
	if err != nil {
		return fmt.Errorf("parse CREATE TABLE to check its foreign key privileges: %w", err)
	}
	refs := constraintReferences(createTable.Constraints)
	inline := inlineReferences(createTable.Columns)
	if len(refs) == 0 && len(inline) == 0 {
		return nil
	}
	db := r.sourceDB()
	if db == nil {
		return errors.New("database connection is not initialized")
	}
	var version string
	var lowerCaseTableNames int
	if err := db.QueryRowContext(ctx, "SELECT VERSION(), @@lower_case_table_names").Scan(&version, &lowerCaseTableNames); err != nil {
		return fmt.Errorf("read the server version and lower_case_table_names to check foreign key privileges: %w", err)
	}
	if utils.CompareMySQLVersions(version, inlineForeignKeyVersion) >= 0 {
		refs = append(refs, inline...)
	}
	foldCase := lowerCaseTableNames != 0
	schema := stmt.Schema
	if schema == "" && len(r.Sources) > 0 {
		schema = r.Sources[0].schema()
	}
	parents := parentTables(refs, schema, stmt.Table, foldCase)
	if len(parents) == 0 {
		return nil
	}
	grants, err := readGrants(ctx, db)
	if err != nil {
		return fmt.Errorf("read grants to check foreign key privileges: %w", err)
	}
	var missing []TableName
	for _, parent := range parents {
		if !holdsReferences(grants, parent.schema, parent.table, foldCase) {
			missing = append(missing, TableName{Schema: parent.schema, Table: parent.table})
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return refuse(&MissingReferencesError{Table: stmt.Table, Parents: missing})
}

// TableName names a table by its schema and name.
type TableName struct {
	Schema string
	Table  string
}

// MissingReferencesError is the refusal of a CREATE TABLE whose foreign keys
// reference tables the user holds no REFERENCES privilege on. A caller that
// words the refusal itself finds it with errors.As.
type MissingReferencesError struct {
	// Table is the table the statement creates.
	Table string
	// Parents are the referenced tables the user lacks REFERENCES on, in the
	// order the statement names them.
	Parents []TableName
}

func (e *MissingReferencesError) Error() string {
	parents := make([]string, len(e.Parents))
	for i, parent := range e.Parents {
		parents[i] = fmt.Sprintf("%q.%q", parent.Schema, parent.Table)
	}
	return fmt.Sprintf("insufficient privileges to create table %q: its foreign keys need REFERENCES on %s. Grant it to the user, then run the statement again", e.Table, strings.Join(parents, ", "))
}

// tableRef names a table by schema and name.
type tableRef struct {
	schema string
	table  string
}

// constraintReferences returns the tables the FOREIGN KEY constraints in
// constraints reference. A reference with no schema has an empty schema.
func constraintReferences(constraints statement.Constraints) []tableRef {
	var refs []tableRef
	for _, constraint := range constraints {
		if constraint.Type != "FOREIGN KEY" || constraint.References == nil {
			continue
		}
		refs = append(refs, tableRef{schema: constraint.References.Schema, table: constraint.References.Table})
	}
	return refs
}

// inlineReferences returns the tables the columns' inline REFERENCES name,
// such as `parent_id BIGINT REFERENCES parent (id)`. A reference with no
// schema has an empty schema.
func inlineReferences(columns statement.Columns) []tableRef {
	var refs []tableRef
	for _, column := range columns {
		if column.Raw == nil {
			continue
		}
		for _, option := range column.Raw.Options {
			if option.Tp != ast.ColumnOptionReference || option.Refer == nil || option.Refer.Table == nil {
				continue
			}
			refs = append(refs, tableRef{schema: option.Refer.Table.Schema.String(), table: option.Refer.Table.Name.String()})
		}
	}
	return refs
}

// parentTables returns, sorted and without duplicates, the tables in refs,
// leaving out the table being created. A reference with no schema is to a
// table in schema. foldCase compares names ignoring case, as the server does
// when lower_case_table_names is not 0.
func parentTables(refs []tableRef, schema, table string, foldCase bool) []tableRef {
	seen := map[tableRef]bool{}
	var parents []tableRef
	for _, parent := range refs {
		if parent.schema == "" {
			parent.schema = schema
		}
		if utils.TableNamesEqual(parent.schema, schema, foldCase) && utils.TableNamesEqual(parent.table, table, foldCase) {
			continue
		}
		key := parent
		if foldCase {
			key = tableRef{schema: strings.ToLower(parent.schema), table: strings.ToLower(parent.table)}
		}
		if !seen[key] {
			seen[key] = true
			parents = append(parents, parent)
		}
	}
	slices.SortFunc(parents, func(a, b tableRef) int {
		if c := strings.Compare(a.schema, b.schema); c != 0 {
			return c
		}
		return strings.Compare(a.table, b.table)
	})
	return parents
}

// holdsReferences reports whether grants (SHOW GRANTS lines) confer
// REFERENCES on schema.table.
func holdsReferences(grants []string, schema, table string, foldCase bool) bool {
	for _, grant := range grants {
		if utils.GlobalGrantHasAny(grant, "REFERENCES") || utils.TableGrantHasAny(grant, schema, table, foldCase, "REFERENCES") {
			return true
		}
	}
	return utils.DBLevelGrantsAll(grants, schema, func(grant string) bool {
		return utils.DBLevelGrantHasAny(grant, schema, "REFERENCES")
	})
}
