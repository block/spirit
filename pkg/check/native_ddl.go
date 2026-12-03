package check

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/statement"
)

// NativeDDLMightComplete reports whether MySQL's native DDL might complete
// stmt, the attempt Spirit makes for a single-table change before its copy
// process (see statement.AbstractStatement.NativeDDLMightComplete for the
// clauses it judges). When it returns false, blocker describes the clause
// MySQL cannot perform natively, naming only what the statement spells.
//
// It completes TableRefusal for a caller deciding ahead of an apply whether a
// statement can succeed: when the copy process refuses the table and this
// answers false, the change fails whatever runs it through Spirit. The answer
// is conservative, so true means only that the native attempt might succeed.
//
// currentCreateTable is the table's current definition, normally its
// SHOW CREATE TABLE, and must describe the table stmt alters. Pass an empty
// string when it is not available: only the clauses that need no table
// definition are judged then. A statement that is not an ALTER TABLE answers
// true. err reports input that cannot be judged — an unparseable statement or
// definition, more than one statement, or a definition of another table — and
// is never itself an answer.
func NativeDDLMightComplete(stmt, currentCreateTable string) (might bool, blocker string, err error) {
	stmts, err := statement.New(stmt)
	if err != nil {
		return false, "", fmt.Errorf("parse statement to judge native DDL: %w", err)
	}
	if len(stmts) != 1 {
		return false, "", fmt.Errorf("native DDL judgement requires exactly one statement, got %d", len(stmts))
	}
	abs := stmts[0]
	if !abs.IsAlterTable() {
		return true, "", nil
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
	}
	might, blocker = abs.NativeDDLMightComplete(current)
	return might, blocker, nil
}
