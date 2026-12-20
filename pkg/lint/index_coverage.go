package lint

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
)

// secondaryIndex is a B-tree secondary index as the table will have it after
// an ALTER TABLE runs.
type secondaryIndex struct {
	// name is empty for an index the ALTER TABLE adds without naming it.
	name   string
	unique bool
	parts  []statement.IndexColumn
	// added is true for an index the same ALTER TABLE adds.
	added bool
}

// indexReplacement is what an ALTER TABLE leaves in place of an index it drops.
type indexReplacement struct {
	// covering is an index the table keeps or gains that serves every lookup
	// and scan the dropped index serves, and that enforces the same uniqueness
	// when the dropped index is unique. It is nil when there is none.
	covering *secondaryIndex
	// coveringWithoutUnique is an index that serves every lookup and scan of a
	// dropped unique index but does not enforce its uniqueness. It is set only
	// when covering is nil.
	coveringWithoutUnique *secondaryIndex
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
//
// A unique index is covered only by a unique index on the same key parts.
// Making an index invisible keeps its constraint in force, so the invisible
// step never tested whether the table still needs the uniqueness.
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
			result.dropped = &secondaryIndex{name: idx.Name, unique: idx.Type == "UNIQUE", parts: parts}
			continue
		}
		name, kept := keptVisibleIndexName(alter, idx)
		if !kept {
			continue
		}
		parts, ok := btreeParts(idx)
		if !ok {
			continue
		}
		candidates = append(candidates, secondaryIndex{name: name, unique: idx.Type == "UNIQUE", parts: parts})
	}
	if result.dropped == nil {
		return result, false
	}
	for _, spec := range alter.Specs {
		if spec.Tp != ast.AlterTableAddConstraint || spec.Constraint == nil {
			continue
		}
		added, visible, ok := addedSecondaryIndex(spec.Constraint)
		if !ok {
			continue
		}
		if added.name != "" && strings.EqualFold(added.name, dropName) {
			rebuilt := added
			result.rebuilt = &rebuilt
		}
		if visible {
			candidates = append(candidates, added)
		}
	}

	want := withPrimaryKey(result.dropped.parts, pk)
	for i := range candidates {
		candidate := &candidates[i]
		if usesAny(candidate.parts, removedColumns) {
			continue
		}
		if !isColumnListPrefixCoveredBy(want, withPrimaryKey(candidate.parts, pk)) {
			continue
		}
		if enforcesSameUniqueness(candidate, result.dropped) {
			result.covering = candidate
			result.coveringWithoutUnique = nil
			break
		}
		if result.coveringWithoutUnique == nil {
			result.coveringWithoutUnique = candidate
		}
	}
	return result, true
}

// enforcesSameUniqueness reports whether candidate rejects every row the
// dropped index rejects. Only a unique index on the same key parts does: a
// unique index on more columns, or on a longer prefix, allows rows the dropped
// one rejects.
func enforcesSameUniqueness(candidate, dropped *secondaryIndex) bool {
	if !dropped.unique {
		return true
	}
	return candidate.unique && indexColumnsEqual(candidate.parts, dropped.parts)
}

// primaryKeyParts returns the table's primary key columns. It returns false
// when the table has no primary key, because InnoDB then orders secondary
// indexes by a key the table definition does not show.
func primaryKeyParts(ct *statement.CreateTable) ([]statement.IndexColumn, bool) {
	for _, idx := range ct.GetIndexes() {
		if idx.Type == "PRIMARY KEY" {
			return btreeParts(idx)
		}
	}
	return nil, false
}

// btreeParts returns an index's key parts. It returns false for a full-text or
// spatial index, and for one with an expression key part, because which
// columns an expression reads, and so whether this ALTER TABLE removes one of
// them, does not follow from the key parts.
func btreeParts(idx statement.Index) ([]statement.IndexColumn, bool) {
	switch idx.Type {
	case "PRIMARY KEY", "INDEX", "UNIQUE":
	default:
		return nil, false
	}
	if idx.Using != nil && !strings.EqualFold(*idx.Using, "BTREE") {
		return nil, false
	}
	parts := indexParts(idx)
	for _, part := range parts {
		if part.Expression != nil || part.Name == "" {
			return nil, false
		}
	}
	return parts, len(parts) > 0
}

// addedSecondaryIndex reads an index an ALTER TABLE adds and whether it is
// visible. It returns false for anything that is not a B-tree secondary index
// on columns.
func addedSecondaryIndex(constraint *ast.Constraint) (secondaryIndex, bool, bool) {
	if !isSecondaryIndexConstraint(constraint.Tp) {
		return secondaryIndex{}, false, false
	}
	added := secondaryIndex{name: constraint.Name, unique: isUniqueConstraint(constraint.Tp), added: true}
	visible := true
	if opt := constraint.Option; opt != nil {
		if opt.Visibility == ast.IndexVisibilityInvisible {
			visible = false
		}
		if opt.Tp != ast.IndexTypeInvalid && !strings.EqualFold(opt.Tp.String(), "BTREE") {
			return secondaryIndex{}, false, false
		}
	}
	for _, key := range constraint.Keys {
		if key.Column == nil || key.Expr != nil {
			return secondaryIndex{}, false, false
		}
		part := statement.IndexColumn{Name: key.Column.Name.String(), Desc: key.Desc}
		// The parser reports a key part with no prefix length as -1.
		if key.Length > 0 {
			length := key.Length
			part.Length = &length
		}
		added.parts = append(added.parts, part)
	}
	return added, visible, len(added.parts) > 0
}

// keptVisibleIndexName reports whether an existing index is still there and
// visible after alter runs, and the name it has then.
func keptVisibleIndexName(alter *ast.AlterTableStmt, idx statement.Index) (string, bool) {
	name := idx.Name
	visible := idx.Invisible == nil || !*idx.Invisible
	for _, spec := range alter.Specs {
		if spec.Tp == ast.AlterTableDropIndex && strings.EqualFold(spec.Name, idx.Name) {
			return "", false
		}
		if spec.Tp == ast.AlterTableRenameIndex && strings.EqualFold(spec.FromKey.O, idx.Name) {
			name = spec.ToKey.O
		}
		if spec.Tp == ast.AlterTableIndexInvisible && strings.EqualFold(spec.IndexName.O, idx.Name) {
			visible = spec.Visibility != ast.IndexVisibilityInvisible
		}
	}
	return name, visible
}

// changesPrimaryKey reports whether alter drops or adds a primary key, or
// removes or renames one of its columns, any of which changes the key every
// secondary index is ordered by.
func changesPrimaryKey(alter *ast.AlterTableStmt, pk []statement.IndexColumn) bool {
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
	return tp == ast.ConstraintKey || tp == ast.ConstraintIndex || isUniqueConstraint(tp)
}

func isUniqueConstraint(tp ast.ConstraintType) bool {
	return tp == ast.ConstraintUniq || tp == ast.ConstraintUniqKey || tp == ast.ConstraintUniqIndex
}

func usesAny(parts []statement.IndexColumn, columns map[string]bool) bool {
	for _, part := range parts {
		if columns[strings.ToLower(part.Name)] {
			return true
		}
	}
	return false
}

// withPrimaryKey appends the primary key columns that parts does not already
// hold as whole columns, in the primary key's own direction, the way InnoDB
// stores a secondary index entry.
func withPrimaryKey(parts, pk []statement.IndexColumn) []statement.IndexColumn {
	key := append([]statement.IndexColumn(nil), parts...)
	for _, pkPart := range pk {
		held := false
		for _, part := range parts {
			if strings.EqualFold(part.Name, pkPart.Name) && part.Length == nil {
				held = true
				break
			}
		}
		if !held {
			key = append(key, statement.IndexColumn{Name: pkPart.Name, Desc: pkPart.Desc})
		}
	}
	return key
}

// missingColumns returns the columns of from that to does not have, in from's
// order, each quoted for a message.
func missingColumns(from, to []statement.IndexColumn) []string {
	var missing []string
	for _, f := range from {
		found := false
		for _, t := range to {
			if strings.EqualFold(f.Name, t.Name) {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, fmt.Sprintf("%q", f.Name))
		}
	}
	return missing
}
