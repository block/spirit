package statement

import (
	"fmt"

	"github.com/block/spirit/pkg/dbconn/sqlescape"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/format"
)

// SplitAddColumnExpressionDefaults separates expression defaults from an ALTER
// that adds columns, so MySQL does not reject it with error 1674. The returned
// clauses must only be applied to an empty table, before any inserts: removing
// a default on a populated table would change the values assigned to existing
// rows.
//
// The ALTER may add ordinary or generated columns, indexes (including UNIQUE)
// and CHECK constraints, inline or as separate clauses. On an empty table none
// of these depend on a column's default: indexes and checks are evaluated per
// row by the later inserts, and a generated column is computed from the value
// the default produces. Every other operation is refused, as are foreign keys,
// primary keys, auto-increment columns and defaults that read columns:
// splitting those can change dependency validation or the meaning of the ALTER.
//
// Empty strings mean the ALTER cannot be split. Parsing a private AST leaves
// the caller's original statement unchanged.
func SplitAddColumnExpressionDefaults(alter string) (add, defaults string, err error) {
	stmts, err := New(fmt.Sprintf("ALTER TABLE %s %s", sqlescape.EscapeIdentifier(rewritePlaceholderTable), alter))
	if err != nil {
		return "", "", err
	}
	if len(stmts) != 1 {
		return "", "", nil
	}
	node, ok := stmts[0].AsAlterTable()
	if !ok {
		return "", "", nil
	}
	var deferred []*ast.AlterTableSpec
	for _, spec := range node.Specs {
		switch spec.Tp { //nolint:exhaustive
		case ast.AlterTableAddColumns:
			for _, constraint := range spec.NewConstraints {
				if !splittableConstraint(constraint) {
					return "", "", nil
				}
			}
			for _, col := range spec.NewColumns {
				d, ok := splitColumnDefault(col)
				if !ok {
					return "", "", nil
				}
				if d != nil {
					deferred = append(deferred, d)
				}
			}
		case ast.AlterTableAddConstraint:
			if !splittableConstraint(spec.Constraint) {
				return "", "", nil
			}
		default:
			return "", "", nil
		}
	}
	if len(deferred) == 0 {
		return "", "", nil
	}
	add, err = alterClauses(node, format.DefaultRestoreFlags)
	if err != nil {
		return "", "", err
	}
	node.Specs = deferred
	defaults, err = alterClauses(node, format.DefaultRestoreFlags)
	return add, defaults, err
}

// splittableConstraint reports whether a constraint added in the same ALTER
// as the split columns is independent of their defaults on an empty table.
func splittableConstraint(constraint *ast.Constraint) bool {
	if constraint == nil {
		return false
	}
	switch constraint.Tp { //nolint:exhaustive
	case ast.ConstraintKey, ast.ConstraintIndex,
		ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex,
		ast.ConstraintCheck:
		return true
	default:
		return false
	}
}

// splitColumnDefault removes an expression default from col, returning the
// ALTER COLUMN ... SET DEFAULT spec that restores it (nil when col has none).
// ok is false when the column cannot be split, and col is then left in an
// unspecified state: the caller discards the whole AST.
func splitColumnDefault(col *ast.ColumnDef) (deferred *ast.AlterTableSpec, ok bool) {
	options := make([]*ast.ColumnOption, 0, len(col.Options))
	var defaultOption *ast.ColumnOption
	generated := false
	for _, option := range col.Options {
		switch option.Tp { //nolint:exhaustive
		case ast.ColumnOptionReference, ast.ColumnOptionAutoIncrement, ast.ColumnOptionPrimaryKey:
			return nil, false
		case ast.ColumnOptionGenerated:
			generated = true
		case ast.ColumnOptionDefaultValue:
			if defaultOption != nil {
				return nil, false // Do not turn an invalid definition into a valid one.
			}
			defaultOption = option
			if isExpressionDefault(option.Expr) {
				continue
			}
		}
		options = append(options, option)
	}
	if defaultOption == nil || !isExpressionDefault(defaultOption.Expr) {
		return nil, true
	}
	if generated {
		return nil, false // A generated column cannot have a default; keep MySQL's error.
	}
	var columns columnNameCollector
	if _, ok := defaultOption.Expr.Accept(&columns); !ok || len(columns.names) != 0 {
		return nil, false
	}
	col.Options = options
	return &ast.AlterTableSpec{
		Tp:         ast.AlterTableAlterColumn,
		NewColumns: []*ast.ColumnDef{{Name: col.Name, Options: []*ast.ColumnOption{{Expr: defaultOption.Expr}}}},
	}, true
}
