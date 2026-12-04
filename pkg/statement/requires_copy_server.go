package statement

import (
	"fmt"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/utils"
)

// instantAnywhereVersion is the first MySQL version that drops a column as
// INSTANT and adds one as INSTANT anywhere in the table. Before it, INSTANT
// adds columns only after every column the table already has.
const instantAnywhereVersion = "8.0.29"

// Server is what the server holding a table adds to the inputs of
// RequiresCopy: the facts that decide whether MySQL can add or drop a column
// as INSTANT.
type Server struct {
	// Version is the server's VERSION(), such as 8.0.28 or 8.4.3-log.
	Version string
	// RowVersions is the table's TOTAL_ROW_VERSIONS in
	// INFORMATION_SCHEMA.INNODB_TABLES, the INSTANT ADD and DROP COLUMN
	// operations MySQL has recorded since the table was last rebuilt, and the
	// largest across its partitions for a partitioned table. Servers before
	// 8.0.29 do not keep it; leave it 0 there.
	RowVersions int
}

// RequiresCopyOnServer is RequiresCopy judged on the server that holds the
// table. It answers true for every statement RequiresCopy does, and also for
// the statements whose native attempt fails because of the server's version
// or because the table has used all its instant row versions:
//
//   - Before MySQL 8.0.29: DROP COLUMN, an ADD COLUMN that leaves the new
//     column ahead of a column the table already has, and a MODIFY or CHANGE
//     COLUMN that moves a column with FIRST or AFTER, whatever else the
//     statement does.
//   - From MySQL 8.0.29: an ADD or DROP COLUMN on a table whose RowVersions
//     has reached the limit its version allows, 64 before MySQL 9.0 and 255
//     from MySQL 9.1. MySQL 9.0 is not judged.
//
// Like RequiresCopy, a true answer is a guarantee and reason describes the
// clause. A false answer still means only that the statement has none of the
// clauses either function judges.
//
// current is required for the server clauses, which compare column positions
// against it; with current nil only RequiresCopy's statement-only clauses
// are judged. A server whose Version is empty is not judged either.
func (a *AbstractStatement) RequiresCopyOnServer(current *CreateTable, server Server) (requires bool, reason string) {
	if requires, reason := a.RequiresCopy(current); requires {
		return true, reason
	}
	alter, ok := a.AsAlterTable()
	if !ok || a.AlgorithmInplaceConsideredSafe() == nil {
		return false, ""
	}
	if current == nil || server.Version == "" {
		return false, ""
	}
	if utils.CompareMySQLVersions(server.Version, instantAnywhereVersion) < 0 {
		return beforeInstantAnywhere(alter, current, server.Version)
	}
	if !addsOrDropsColumns(alter) {
		return false, ""
	}
	limit, known := rowVersionLimit(server.Version)
	if known && server.RowVersions >= limit {
		return true, fmt.Sprintf("adds or drops a column on a table that has used all %d instant row versions MySQL %s allows", limit, server.Version)
	}
	return false, ""
}

// AddsOrDropsColumns reports whether the statement is an ALTER TABLE that adds
// or drops a column, which MySQL records as a new instant row version when it
// performs the statement as INSTANT.
func (a *AbstractStatement) AddsOrDropsColumns() bool {
	alter, ok := a.AsAlterTable()
	return ok && addsOrDropsColumns(alter)
}

// beforeInstantAnywhere describes the clause a server older than
// instantAnywhereVersion cannot perform as INSTANT, and returns "" when the
// statement has none.
func beforeInstantAnywhere(alter *ast.AlterTableStmt, current *CreateTable, version string) (bool, string) {
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableDropColumn && spec.OldColumnName != nil {
			return true, fmt.Sprintf("drops column `%s` on MySQL %s", spec.OldColumnName.Name.O, version)
		}
	}
	if moved, changed := columnOrderChanges(alter, current); changed {
		return true, fmt.Sprintf("moves column `%s` on MySQL %s", moved, version)
	}
	order, _, ok := simulateColumnOrder(alter, current)
	if !ok {
		return false, ""
	}
	if added := addedAheadOfExisting(order); added != "" {
		return true, fmt.Sprintf("adds column `%s` ahead of existing columns on MySQL %s", added, version)
	}
	return false, ""
}

// addedAheadOfExisting names the first added column that order places ahead of
// a column the table already has, or returns "".
func addedAheadOfExisting(order []orderedColumn) string {
	added := ""
	for _, col := range order {
		if col.original == "" {
			if added == "" {
				added = col.name
			}
			continue
		}
		if added != "" {
			return added
		}
	}
	return ""
}

// rowVersionLimit is the number of instant row versions a table can use on
// version before MySQL requires a rebuild to add or drop a column, and false
// for a version whose limit is not known.
func rowVersionLimit(version string) (int, bool) {
	switch {
	case utils.CompareMySQLVersions(version, instantAnywhereVersion) < 0:
		return 0, false
	case utils.CompareMySQLVersions(version, "9.0.0") < 0:
		return 64, true
	case utils.CompareMySQLVersions(version, "9.1.0") < 0:
		return 0, false
	default:
		return 255, true
	}
}
