package lint

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
)

// indexPart is one key part of a B-tree index: a column, its prefix length
// (zero for the whole column), and whether it is descending.
type indexPart struct {
	column string
	length int
	desc   bool
}

// secondaryIndex is a visible B-tree secondary index as the table will have it
// after an ALTER TABLE runs.
type secondaryIndex struct {
	name  string
	parts []indexPart
}

// indexReplacement is what an ALTER TABLE leaves in place of an index it drops.
type indexReplacement struct {
	// covering is an index the table keeps or gains that serves every lookup
	// and scan the dropped index serves, or nil when there is none.
	covering *secondaryIndex
	// rebuilt is the index the same ALTER TABLE adds under the dropped index's
	// name, or nil when it adds none.
	rebuilt *secondaryIndex
	// dropped is the dropped index as the table has it now.
	dropped *secondaryIndex
}

// replacementFor works out what alter leaves in place of the index named
// dropName, given the table as it is before alter runs. It returns false when
// the table, the index, or its primary key cannot be read with certainty, in
// which case no replacement can be claimed.
//
// InnoDB stores every secondary index entry with the primary key columns the
// index does not already hold, and keeps entries in that order. So an index
// covers the dropped one when its key, with the primary key appended the same
// way, starts with the dropped index's key with the primary key appended. A
// wider index that does not continue with the primary key does not cover it:
// a query that reads one value of the dropped index's columns in primary key
// order, such as paging by id, would have to sort.
func replacementFor(existing *statement.CreateTable, alter *ast.AlterTableStmt, dropName string) (indexReplacement, bool) {
	if existing == nil {
		return indexReplacement{}, false
	}
	var result indexReplacement
	pk, ok := primaryKeyParts(existing)
	if !ok || changesPrimaryKey(alter, pk) {
		return result, false
	}
	removedColumns := removedColumnNames(alter)

	var candidates []secondaryIndex
	for _, idx := range existing.GetIndexes() {
		if strings.EqualFold(idx.Name, dropName) {
			if idx.Type == "PRIMARY KEY" {
				return result, false
			}
			parts, ok := btreeParts(idx)
			if !ok {
				return result, false
			}
			result.dropped = &secondaryIndex{name: idx.Name, parts: parts}
			continue
		}
		if !keepsVisibleIndex(alter, idx) {
			continue
		}
		parts, ok := btreeParts(idx)
		if !ok {
			continue
		}
		candidates = append(candidates, secondaryIndex{name: idx.Name, parts: parts})
	}
	if result.dropped == nil {
		return result, false
	}
	for _, spec := range alter.Specs {
		if spec.Tp != ast.AlterTableAddConstraint || spec.Constraint == nil {
			continue
		}
		added, ok := addedSecondaryIndex(spec.Constraint)
		if !ok {
			continue
		}
		if strings.EqualFold(added.name, dropName) {
			rebuilt := added.secondaryIndex
			result.rebuilt = &rebuilt
		}
		if added.visible {
			candidates = append(candidates, added.secondaryIndex)
		}
	}

	want := withPrimaryKey(result.dropped.parts, pk)
	for i := range candidates {
		if usesAny(candidates[i].parts, removedColumns) {
			continue
		}
		if startsWith(withPrimaryKey(candidates[i].parts, pk), want) {
			result.covering = &candidates[i]
			break
		}
	}
	return result, true
}

// primaryKeyParts returns the table's primary key columns. It returns false
// when the table has no primary key, because InnoDB then orders secondary
// indexes by a key the table definition does not show.
func primaryKeyParts(ct *statement.CreateTable) ([]indexPart, bool) {
	for _, idx := range ct.GetIndexes() {
		if idx.Type == "PRIMARY KEY" {
			return btreeParts(idx)
		}
	}
	return nil, false
}

// btreeParts returns an index's key parts. It returns false for a full-text or
// spatial index, and for one with an expression key part, whose use by a query
// does not follow from its columns.
func btreeParts(idx statement.Index) ([]indexPart, bool) {
	switch idx.Type {
	case "PRIMARY KEY", "INDEX", "UNIQUE":
	default:
		return nil, false
	}
	if idx.Using != nil && !strings.EqualFold(*idx.Using, "BTREE") {
		return nil, false
	}
	columns := idx.ColumnList
	if len(columns) == 0 {
		for _, name := range idx.Columns {
			columns = append(columns, statement.IndexColumn{Name: name})
		}
	}
	parts := make([]indexPart, 0, len(columns))
	for _, col := range columns {
		if col.Expression != nil || col.Name == "" {
			return nil, false
		}
		part := indexPart{column: col.Name, desc: col.Desc}
		if col.Length != nil {
			part.length = *col.Length
		}
		parts = append(parts, part)
	}
	return parts, len(parts) > 0
}

// addedIndex is an index an ALTER TABLE adds.
type addedIndex struct {
	secondaryIndex
	visible bool
}

// addedSecondaryIndex reads an index an ALTER TABLE adds. It returns false for
// anything that is not a B-tree secondary index on columns.
func addedSecondaryIndex(constraint *ast.Constraint) (addedIndex, bool) {
	if !isSecondaryIndexConstraint(constraint.Tp) {
		return addedIndex{}, false
	}
	added := addedIndex{secondaryIndex: secondaryIndex{name: constraint.Name}, visible: true}
	if opt := constraint.Option; opt != nil {
		if opt.Visibility == ast.IndexVisibilityInvisible {
			added.visible = false
		}
		if opt.Tp != ast.IndexTypeInvalid && !strings.EqualFold(opt.Tp.String(), "BTREE") {
			return addedIndex{}, false
		}
	}
	for _, key := range constraint.Keys {
		if key.Column == nil || key.Expr != nil {
			return addedIndex{}, false
		}
		part := indexPart{column: key.Column.Name.String(), desc: key.Desc}
		// The parser reports a key part with no prefix length as -1.
		if key.Length > 0 {
			part.length = key.Length
		}
		added.parts = append(added.parts, part)
	}
	return added, len(added.parts) > 0
}

// keepsVisibleIndex reports whether an existing index is still there and
// visible after alter runs.
func keepsVisibleIndex(alter *ast.AlterTableStmt, idx statement.Index) bool {
	visible := idx.Invisible == nil || !*idx.Invisible
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableDropIndex && strings.EqualFold(spec.Name, idx.Name) {
			return false
		}
		if spec.Tp == ast.AlterTableIndexInvisible && strings.EqualFold(spec.IndexName.O, idx.Name) {
			visible = spec.Visibility != ast.IndexVisibilityInvisible
		}
	}
	return visible
}

// changesPrimaryKey reports whether alter drops or adds a primary key, or
// removes or renames one of its columns, any of which changes the key every
// secondary index is ordered by.
func changesPrimaryKey(alter *ast.AlterTableStmt, pk []indexPart) bool {
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableDropPrimaryKey {
			return true
		}
		if spec.Tp == ast.AlterTableAddConstraint && spec.Constraint != nil && spec.Constraint.Tp == ast.ConstraintPrimaryKey {
			return true
		}
	}
	return usesAny(pk, removedColumnNames(alter))
}

// removedColumnNames returns the columns alter drops or renames, by their
// current names.
func removedColumnNames(alter *ast.AlterTableStmt) map[string]bool {
	removed := map[string]bool{}
	for _, spec := range alter.Specs {
		if spec.OldColumnName != nil && removesColumn(spec) {
			removed[strings.ToLower(spec.OldColumnName.Name.String())] = true
		}
	}
	return removed
}

// removesColumn reports whether spec drops or renames the column it names
// in OldColumnName.
func removesColumn(spec *ast.AlterTableSpec) bool {
	if spec.Tp == ast.AlterTableDropColumn || spec.Tp == ast.AlterTableRenameColumn {
		return true
	}
	return spec.Tp == ast.AlterTableChangeColumn && len(spec.NewColumns) > 0 &&
		!strings.EqualFold(spec.OldColumnName.Name.String(), spec.NewColumns[0].Name.Name.String())
}

// isSecondaryIndexConstraint reports whether an ADD constraint adds a plain or
// unique index.
func isSecondaryIndexConstraint(tp ast.ConstraintType) bool {
	return tp == ast.ConstraintKey || tp == ast.ConstraintIndex ||
		tp == ast.ConstraintUniq || tp == ast.ConstraintUniqKey || tp == ast.ConstraintUniqIndex
}

func usesAny(parts []indexPart, columns map[string]bool) bool {
	for _, part := range parts {
		if columns[strings.ToLower(part.column)] {
			return true
		}
	}
	return false
}

// withPrimaryKey appends the primary key columns that parts does not already
// hold as whole columns, the way InnoDB stores a secondary index entry.
func withPrimaryKey(parts, pk []indexPart) []indexPart {
	key := append([]indexPart(nil), parts...)
	for _, pkPart := range pk {
		held := false
		for _, part := range parts {
			if strings.EqualFold(part.column, pkPart.column) && part.length == 0 {
				held = true
				break
			}
		}
		if !held {
			key = append(key, indexPart{column: pkPart.column})
		}
	}
	return key
}

// startsWith reports whether key begins with every part of prefix, each on
// the same column and direction, and at least as long.
func startsWith(key, prefix []indexPart) bool {
	if len(key) < len(prefix) {
		return false
	}
	for i, want := range prefix {
		got := key[i]
		if !strings.EqualFold(got.column, want.column) || got.desc != want.desc {
			return false
		}
		if got.length != 0 && (want.length == 0 || got.length < want.length) {
			return false
		}
	}
	return true
}

// sameColumns reports whether two indexes have the same key parts.
func sameColumns(a, b []indexPart) bool {
	return len(a) == len(b) && startsWith(a, b)
}

// columnList formats an index's key parts for a message, such as
// (`a`, `b`(10) DESC).
func columnList(parts []indexPart) string {
	names := make([]string, len(parts))
	for i, part := range parts {
		names[i] = "`" + part.column + "`"
		if part.length > 0 {
			names[i] += fmt.Sprintf("(%d)", part.length)
		}
		if part.desc {
			names[i] += " DESC"
		}
	}
	return "(" + strings.Join(names, ", ") + ")"
}

// missingColumns returns the columns of from that to does not have, in from's
// order, each quoted for a message.
func missingColumns(from, to []indexPart) []string {
	var missing []string
	for _, f := range from {
		found := false
		for _, t := range to {
			if strings.EqualFold(f.column, t.column) {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, "`"+f.column+"`")
		}
	}
	return missing
}

// joinWithAnd joins items as "a", "a and b", or "a, b and c".
func joinWithAnd(items []string) string {
	switch len(items) {
	case 0:
		return ""
	case 1:
		return items[0]
	}
	return strings.Join(items[:len(items)-1], ", ") + " and " + items[len(items)-1]
}
