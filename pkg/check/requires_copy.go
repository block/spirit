package check

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/statement"
)

// RequiresCopy reports whether MySQL can only apply stmt by copying the table:
// Spirit's native attempt for a single-table change cannot succeed on any
// version Spirit supports (see statement.AbstractStatement.RequiresCopy for the
// clauses that answer true). When it returns true, reason describes the clause
// MySQL cannot perform natively, naming only what the statement spells.
//
// It completes TableRefusal for a caller deciding ahead of an apply whether a
// statement can succeed: when the copy process refuses the table and this
// answers true, the change fails whatever runs it through Spirit. A false
// answer means only that the statement has none of those clauses.
//
// currentCreateTable is the table's current definition, normally its
// SHOW CREATE TABLE, and must describe the table stmt alters. Pass an empty
// string when it is not available: only the clauses that need no table
// definition are judged then. A statement that is not an ALTER TABLE answers
// false. err reports input that cannot be judged — an unparseable statement or
// definition, more than one statement, or a definition of another table or of the
// same table in another schema — and
// is never itself an answer.
func RequiresCopy(stmt, currentCreateTable string) (requires bool, reason string, err error) {
	stmts, err := statement.New(stmt)
	if err != nil {
		return false, "", fmt.Errorf("parse statement to judge whether it requires a copy: %w", err)
	}
	if len(stmts) != 1 {
		return false, "", fmt.Errorf("copy judgement requires exactly one statement, got %d", len(stmts))
	}
	abs := stmts[0]
	if !abs.IsAlterTable() {
		return false, "", nil
	}
	var current *statement.CreateTable
	if currentCreateTable != "" {
		current, err = statement.ParseCreateTable(currentCreateTable)
		if err != nil {
			return false, "", fmt.Errorf("parse current definition of table %q: %w", abs.Table, err)
		}
		if !strings.EqualFold(current.TableName, abs.Table) {
			return false, "", fmt.Errorf("current definition is for table %q but the statement alters table %q", current.TableName, abs.Table)
		}
		if schema := definitionSchema(current); schema != "" && abs.Schema != "" && !strings.EqualFold(schema, abs.Schema) {
			return false, "", fmt.Errorf("current definition is for table %q in schema %q but the statement alters it in schema %q", current.TableName, schema, abs.Schema)
		}
	}
	requires, reason = abs.RequiresCopy(current)
	return requires, reason, nil
}

// definitionSchema is the schema a definition names its table in, "" when it
// names none, as SHOW CREATE TABLE does.
func definitionSchema(current *statement.CreateTable) string {
	if current.Raw == nil || current.Raw.Table == nil {
		return ""
	}
	return current.Raw.Table.Schema.O
}
