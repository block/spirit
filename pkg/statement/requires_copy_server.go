package statement

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/utils"
)

// MinRowVersionsVersion is the first MySQL version that counts a table's
// instant row versions in INFORMATION_SCHEMA.INNODB_TABLES.TOTAL_ROW_VERSIONS
// and limits how many a table can use.
const MinRowVersionsVersion = "8.0.29"

// Server is what the server holding a table adds to the inputs of
// RequiresCopy: the facts that decide whether MySQL can still add or drop a
// column as INSTANT.
type Server struct {
	// Version is the server's VERSION(), such as 8.0.42 or 8.4.3-log.
	Version string
	// RowVersions is the table's TOTAL_ROW_VERSIONS in
	// INFORMATION_SCHEMA.INNODB_TABLES, the INSTANT ADD and DROP COLUMN
	// operations MySQL has recorded since the table was last rebuilt, and the
	// largest across its partitions for a partitioned table.
	RowVersions int
}

// requiresCopyOnServer is the judgement behind
// AbstractStatement.RequiresCopyOnServer, for a statement RequiresCopy
// answers false for.
func requiresCopyOnServer(alter *ast.AlterTableStmt, current *CreateTable, server Server) (requires bool, reason string) {
	if current == nil || server.Version == "" || !usesRowVersion(alter, current) {
		return false, ""
	}
	limit, known := rowVersionLimit(server.Version)
	if known && server.RowVersions >= limit {
		return true, fmt.Sprintf("adds or drops a column on a table that has used all %d instant row versions MySQL %s allows", limit, server.Version)
	}
	return false, ""
}

// usesRowVersion reports whether MySQL records a new instant row version when
// it performs alter as INSTANT: whether alter adds or drops a column other
// than a VIRTUAL generated one, which changes only metadata. A dropped column
// current does not have counts, since the statement cannot run natively
// either way.
func usesRowVersion(alter *ast.AlterTableStmt, current *CreateTable) bool {
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableAddColumns {
			for _, col := range spec.NewColumns {
				if !isVirtualGeneratedDef(col) {
					return true
				}
			}
		}
		if spec.Tp == ast.AlterTableDropColumn {
			if spec.OldColumnName == nil {
				return true
			}
			col := columnNamed(current, spec.OldColumnName.Name.O)
			if col == nil || !isVirtualGenerated(col) {
				return true
			}
		}
	}
	return false
}

// isVirtualGeneratedDef reports whether def declares a VIRTUAL generated
// column.
func isVirtualGeneratedDef(def *ast.ColumnDef) bool {
	for _, opt := range def.Options {
		if opt.Tp == ast.ColumnOptionGenerated {
			return !opt.Stored
		}
	}
	return false
}

// columnNamed returns the column of ct named name, matched case-insensitively
// as MySQL matches column names, or nil.
func columnNamed(ct *CreateTable, name string) *Column {
	for i := range ct.Columns {
		if strings.EqualFold(ct.Columns[i].Name, name) {
			return &ct.Columns[i]
		}
	}
	return nil
}

// rowVersionLimit is the number of instant row versions a table can use on
// version before MySQL requires a rebuild to add or drop a column, and false
// for a version whose limit is not known.
func rowVersionLimit(version string) (int, bool) {
	switch {
	case utils.CompareMySQLVersions(version, MinRowVersionsVersion) < 0:
		return 0, false
	case utils.CompareMySQLVersions(version, "9.0.0") < 0:
		return 64, true
	case utils.CompareMySQLVersions(version, "9.1.0") < 0:
		return 0, false
	default:
		return 255, true
	}
}
