package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/format"
	"github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/parser/opcode"
)

// ParseQuery parses query, which must be a SELECT from exactly one table with
// a WHERE clause, and nothing else that limits the rows it selects.
func ParseQuery(query string) (*ast.SelectStmt, error) {
	p := parser.New()
	p.SetSQLMode(mysql.ModeStrictAllTables)
	node, err := p.ParseOneStmt(query, "", "")
	if err != nil {
		return nil, fmt.Errorf("could not parse query %q: %w", query, err)
	}
	stmt, ok := node.(*ast.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("query %q is not a SELECT statement", query)
	}
	if stmt.Where == nil {
		return nil, fmt.Errorf("query %q has no WHERE clause", query)
	}
	if clause := limitingClause(stmt); clause != "" {
		return nil, fmt.Errorf("query %q has a %s clause: the archive moves every row the WHERE clause matches", query, clause)
	}
	if hasSubquery(stmt.Where) {
		return nil, fmt.Errorf("query %q has a subquery in its WHERE clause: the archive runs the clause against the staging table too, where a subquery would match other rows", query)
	}
	if _, err := queryTable(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
}

// limitingClause returns the first clause of stmt, other than WHERE, that
// limits the rows it selects. The archive walks the table with the WHERE
// clause alone, so it would move rows these clauses leave out.
func limitingClause(stmt *ast.SelectStmt) string {
	switch {
	case stmt.Limit != nil:
		return "LIMIT"
	case stmt.GroupBy != nil:
		return "GROUP BY"
	case stmt.Having != nil:
		return "HAVING"
	}
	return ""
}

// queryTable returns the table the SELECT reads from, refusing joins,
// subqueries and tables in another schema than the connection's.
func queryTable(stmt *ast.SelectStmt) (string, error) {
	if stmt.From == nil || stmt.From.TableRefs.Right != nil {
		return "", errors.New("query must select from exactly one table")
	}
	src, ok := stmt.From.TableRefs.Left.(*ast.TableSource)
	if !ok {
		return "", errors.New("query must select from exactly one table")
	}
	name, ok := src.Source.(*ast.TableName)
	if !ok {
		return "", errors.New("query must select from a table, not a subquery")
	}
	if name.Schema.O != "" {
		return "", fmt.Errorf("query must name the table without a schema, found %s.%s", name.Schema.O, name.Name.O)
	}
	if len(name.PartitionNames) > 0 {
		return "", errors.New("query must not select from named partitions: the archive moves every row the WHERE clause matches")
	}
	return name.Name.O, nil
}

// whereClause checks that MySQL accepts query, and returns its WHERE clause
// with unqualified column names. The archive runs the clause against the
// source and the staging table, without the query's table name or alias.
func whereClause(ctx context.Context, db *sql.DB, query string) (string, error) {
	stmt, err := ParseQuery(query)
	if err != nil {
		return "", err
	}
	if _, err := db.ExecContext(ctx, "EXPLAIN "+query); err != nil {
		return "", fmt.Errorf("could not EXPLAIN query: %w", err)
	}
	stmt.Where.Accept(unqualifier{})
	return restore(stmt.Where)
}

// hasSubquery reports whether node holds a subquery. The archive runs the
// WHERE clause without the query's table name or alias (see whereClause), so
// a correlated subquery would lose its correlation.
func hasSubquery(node ast.Node) bool {
	v := &subqueryFinder{}
	node.Accept(v)
	return v.found
}

type subqueryFinder struct{ found bool }

func (v *subqueryFinder) Enter(in ast.Node) (ast.Node, bool) {
	_, isSubquery := in.(*ast.SubqueryExpr)
	v.found = v.found || isSubquery
	return in, v.found
}

func (v *subqueryFinder) Leave(in ast.Node) (ast.Node, bool) {
	return in, true
}

// nullRejectingOps are the comparisons that are never true when either side
// is NULL. NullEQ (<=>) is left out: NULL <=> NULL is true.
var nullRejectingOps = map[opcode.Op]bool{
	opcode.EQ: true, opcode.NE: true, opcode.LT: true, opcode.LE: true, opcode.GT: true, opcode.GE: true,
}

// nullRejectedColumns returns the columns, in lower case, in which where
// cannot match a NULL: those a top-level conjunct of where compares, checks
// with BETWEEN or IN, or requires IS NOT NULL. It reads only the AND of
// where's conjuncts, so it can leave out a column that where does reject
// NULL in, but never adds one that it does not.
func nullRejectedColumns(where ast.ExprNode) map[string]bool {
	columns := map[string]bool{}
	for _, conjunct := range conjuncts(where) {
		for _, operand := range nullRejectingOperands(conjunct) {
			if col, ok := operand.(*ast.ColumnNameExpr); ok {
				columns[col.Name.Name.L] = true
			}
		}
	}
	return columns
}

// conjuncts returns the expressions expr is the AND of, without parentheses.
func conjuncts(expr ast.ExprNode) []ast.ExprNode {
	switch e := expr.(type) {
	case *ast.ParenthesesExpr:
		return conjuncts(e.Expr)
	case *ast.BinaryOperationExpr:
		if e.Op == opcode.LogicAnd {
			return append(conjuncts(e.L), conjuncts(e.R)...)
		}
	}
	return []ast.ExprNode{expr}
}

// nullRejectingOperands returns the operands of expr that make it false or
// unknown when they are NULL.
func nullRejectingOperands(expr ast.ExprNode) []ast.ExprNode {
	switch e := expr.(type) {
	case *ast.BinaryOperationExpr:
		if nullRejectingOps[e.Op] {
			return []ast.ExprNode{e.L, e.R}
		}
	case *ast.BetweenExpr:
		return []ast.ExprNode{e.Expr}
	case *ast.PatternInExpr:
		return []ast.ExprNode{e.Expr}
	case *ast.IsNullExpr:
		if e.Not {
			return []ast.ExprNode{e.Expr}
		}
	}
	return nil
}

// unqualifier removes the table and schema from column names. The query reads
// one table, so a qualified name can only refer to that table.
type unqualifier struct{}

func (unqualifier) Enter(in ast.Node) (ast.Node, bool) {
	if col, ok := in.(*ast.ColumnName); ok {
		col.Schema, col.Table = ast.CIStr{}, ast.CIStr{}
	}
	return in, false
}

func (unqualifier) Leave(in ast.Node) (ast.Node, bool) {
	return in, true
}

func restore(node ast.Node) (string, error) {
	var sb strings.Builder
	if err := node.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)); err != nil {
		return "", fmt.Errorf("could not restore SQL: %w", err)
	}
	return sb.String(), nil
}
