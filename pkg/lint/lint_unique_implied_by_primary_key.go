package lint

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/statement"
)

func init() {
	Register(&UniqueImpliedByPrimaryKeyLinter{})
}

// UniqueImpliedByPrimaryKeyLinter reports a UNIQUE index that holds every
// PRIMARY KEY column. The PRIMARY KEY already makes each row unique, so the
// UNIQUE constraint can never reject a row: the index is at most a secondary
// index. With PRIMARY KEY (a, b, c), UNIQUE (c, a, b, n) says something the
// table already guarantees.
//
// This is about meaning, not performance. With the change buffer off (the
// default since MySQL 8.4), a UNIQUE and a non-unique secondary index cost
// the same to maintain. The index itself may be needed; only the UNIQUE
// keyword is misleading. Such indexes are often left behind by refactors that
// widen the PRIMARY KEY.
//
// The linter evaluates the post-state of the schema, like redundant_indexes.
type UniqueImpliedByPrimaryKeyLinter struct{}

func (l *UniqueImpliedByPrimaryKeyLinter) Name() string {
	return "unique_implied_by_primary_key"
}

func (l *UniqueImpliedByPrimaryKeyLinter) Description() string {
	return "Detects UNIQUE indexes that hold every PRIMARY KEY column, so their constraint can never reject a row"
}

func (l *UniqueImpliedByPrimaryKeyLinter) String() string {
	return Stringer(l)
}

func (l *UniqueImpliedByPrimaryKeyLinter) Lint(existingTables []*statement.CreateTable, changes []*statement.AbstractStatement) []Violation {
	var violations []Violation
	for _, table := range PostState(existingTables, changes) {
		indexes := table.GetIndexes()
		primaryKey := indexes.ByName("PRIMARY")
		if primaryKey == nil {
			continue
		}
		for _, index := range indexes {
			if index.Type == "UNIQUE" && isUniqueImpliedByPK(index, *primaryKey) {
				violations = append(violations, l.violation(table.GetTableName(), index, *primaryKey))
			}
		}
	}
	return violations
}

// violation reports an index whose UNIQUE constraint the PRIMARY KEY already
// enforces. The suggested non-unique index also drops the PRIMARY KEY columns
// redundant_indexes would otherwise report next: the whole PRIMARY KEY at the
// start, or trailing PRIMARY KEY columns InnoDB appends anyway. An index has
// at most one of the two, because leading with the whole PRIMARY KEY leaves
// InnoDB nothing to append.
func (l *UniqueImpliedByPrimaryKeyLinter) violation(tableName string, index statement.Index, primaryKey statement.Index) Violation {
	parts := indexParts(index)
	usefulParts := parts
	if hasRedundant, colCount := hasRedundantPKPrefix(index, primaryKey); hasRedundant {
		usefulParts = parts[colCount:]
	} else if hasRedundant, colCount := hasRedundantPKSuffix(index, primaryKey); hasRedundant {
		usefulParts = parts[:len(parts)-colCount]
	}
	usefulStr := renderIndexParts(usefulParts)

	message := fmt.Sprintf(
		"UNIQUE index %q on %s holds every PRIMARY KEY column %s. "+
			"The PRIMARY KEY already makes every row unique, so this constraint can never reject a row.",
		index.Name,
		keyPartsPhrase(parts),
		quotedList(primaryKey.Columns),
	)
	suggestion := fmt.Sprintf(
		"Redefine index %q as INDEX (%s), or drop it if no query needs it. "+
			"First check that no foreign key in another table references it: MySQL refuses to drop an index a foreign key needs.",
		index.Name,
		usefulStr,
	)
	return Violation{
		Linter:     l,
		Severity:   SeverityWarning,
		Message:    message,
		Location:   &Location{Table: tableName, Index: &index.Name},
		Suggestion: &suggestion,
		Context: map[string]any{
			"index_name":          index.Name,
			"useful_columns":      usefulStr,
			"primary_key_columns": primaryKey.Columns,
		},
	}
}

// isUniqueImpliedByPK reports whether a UNIQUE index's key parts hold every
// PRIMARY KEY column, so that two rows with the same key would also have the
// same PRIMARY KEY. An index with the same key parts as the PRIMARY KEY is
// left to redundant_indexes, which reports it as a duplicate.
func isUniqueImpliedByPK(index statement.Index, primaryKey statement.Index) bool {
	parts, pkParts := indexParts(index), indexParts(primaryKey)
	if indexColumnsEqual(parts, pkParts) {
		return false
	}
	for _, pkPart := range pkParts {
		holds := func(p statement.IndexColumn) bool { return holdsForUniqueness(p, pkPart) }
		if !slices.ContainsFunc(parts, holds) {
			return false
		}
	}
	return true
}

// holdsForUniqueness reports whether two rows that differ in pkPart always
// differ in part: part indexes the same column, either whole or by a prefix
// at least as long as pkPart's. Direction does not matter for uniqueness. A
// functional key part has no column name, so it never holds a PK column.
func holdsForUniqueness(part, pkPart statement.IndexColumn) bool {
	if !strings.EqualFold(part.Name, pkPart.Name) {
		return false
	}
	return part.Length == nil || (pkPart.Length != nil && *part.Length >= *pkPart.Length)
}
