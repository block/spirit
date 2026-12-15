package check

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/utils"
)

func init() {
	register(check{name: "referencesprivilege", run: referencesPrivilegeCheck, phases: PhasePrivileges, runtimes: Migration})
}

// referencesPrivilegeCheck refuses a CREATE TABLE whose foreign keys reference
// a table the user has no REFERENCES privilege on. MySQL requires REFERENCES
// on a foreign key's parent table to create it, and checks it however the
// statement runs, so the statement would fail with error 1142.
//
// The user holds REFERENCES on a parent table through a global grant, a
// database-level grant on every database-level name that matches the parent's
// schema (see utils.DBLevelGrantsAll), or a table-level grant on the table,
// read from SHOW GRANTS like the privileges check. A column-level
// REFERENCES does not count: MySQL refuses the foreign key without
// REFERENCES on the whole table. A
// foreign key that references the table being created needs no privilege, so
// it is not checked. Neither is a column's inline REFERENCES: MySQL 8.0
// ignores it, so only MySQL 9.0 and later need the privilege for it.
func referencesPrivilegeCheck(ctx context.Context, r Resources, logger *slog.Logger) error {
	stmt := r.Change.Statement
	if stmt == nil || !stmt.IsCreateTable() {
		return nil
	}
	createTable, err := stmt.ParseCreateTable()
	if err != nil {
		return fmt.Errorf("parse CREATE TABLE to check its foreign key privileges: %w", err)
	}
	schema := stmt.Schema
	if schema == "" && len(r.Sources) > 0 {
		schema = r.Sources[0].schema()
	}
	parents := foreignKeyParents(createTable.Constraints, schema, stmt.Table)
	if len(parents) == 0 {
		return nil
	}
	db := r.sourceDB()
	if db == nil {
		return errors.New("database connection is not initialized")
	}
	grants, err := readGrants(ctx, db)
	if err != nil {
		return fmt.Errorf("read grants to check foreign key privileges: %w", err)
	}
	var missing []string
	for _, parent := range parents {
		if !holdsReferences(grants, parent.schema, parent.table) {
			missing = append(missing, fmt.Sprintf("`%s`.`%s`", parent.schema, parent.table))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return refuse(fmt.Errorf("insufficient privileges to create table `%s`: its foreign keys need REFERENCES on %s. Grant it to the user, then run the statement again", stmt.Table, strings.Join(missing, ", ")))
}

// tableRef names a table by schema and name.
type tableRef struct {
	schema string
	table  string
}

// foreignKeyParents returns, sorted and without duplicates, the parent tables
// of the foreign keys in constraints, leaving out the table being created. A
// reference with no schema is to a table in schema.
func foreignKeyParents(constraints statement.Constraints, schema, table string) []tableRef {
	seen := map[tableRef]bool{}
	var parents []tableRef
	for _, constraint := range constraints {
		if constraint.Type != "FOREIGN KEY" || constraint.References == nil {
			continue
		}
		parent := tableRef{schema: constraint.References.Schema, table: constraint.References.Table}
		if parent.schema == "" {
			parent.schema = schema
		}
		if strings.EqualFold(parent.schema, schema) && strings.EqualFold(parent.table, table) {
			continue
		}
		if !seen[parent] {
			seen[parent] = true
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
func holdsReferences(grants []string, schema, table string) bool {
	for _, grant := range grants {
		if utils.GlobalGrantHasAny(grant, "REFERENCES") || utils.TableGrantHasAny(grant, schema, table, "REFERENCES") {
			return true
		}
	}
	return utils.DBLevelGrantsAll(grants, schema, func(grant string) bool {
		return utils.DBLevelGrantHasAny(grant, schema, "REFERENCES")
	})
}
