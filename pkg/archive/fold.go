package archive

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
)

// foldedTypes lists the functions that are evaluated once, before the archive
// starts, and replaced by their value. Without folding, a cutoff such as
// NOW() - INTERVAL 90 DAY would move forward while the archive runs, and each
// chunk would match a different set of rows. Each maps to the function that
// gives the value its type back, so that it means the same in a numeric
// context: NOW() + 1 is a number, and '2026-12-18 12:14:54' + 1 is 2027.
// UNIX_TIMESTAMP's value is a number already.
var foldedTypes = map[string]string{
	ast.Now:              "TIMESTAMP",
	ast.CurrentTimestamp: "TIMESTAMP",
	ast.UTCTimestamp:     "TIMESTAMP",
	ast.Curdate:          "DATE",
	ast.CurrentDate:      "DATE",
	ast.UTCDate:          "DATE",
	ast.Curtime:          "TIME",
	ast.CurrentTime:      "TIME",
	ast.UTCTime:          "TIME",
	ast.UnixTimestamp:    "",
}

// unfoldableFuncs return a different value on every call, so a query that uses
// them cannot select a stable set of rows.
var unfoldableFuncs = []string{
	ast.RandomBytes,
	ast.Sysdate,
	ast.FoundRows,
	ast.Rand,
	ast.UUID,
	ast.Sleep,
	ast.RowFunc,
	ast.Values,
	ast.SetVar,
	ast.GetVar,
	ast.GetParam,
	ast.Benchmark,
	ast.DayName,
	ast.AnyValue,
}

// foldQuery returns query with every foldable function call replaced by its
// current value, and refuses a query that calls an unfoldable function. The
// calls are evaluated in one statement, so they all see the same time.
func foldQuery(ctx context.Context, db *sql.DB, query string) (string, error) {
	stmt, err := ParseQuery(query)
	if err != nil {
		return "", err
	}
	v := &funcCollector{}
	stmt.Accept(v)
	if v.err != nil || len(v.calls) == 0 {
		return query, v.err
	}
	values, err := evaluate(ctx, db, v.calls)
	if err != nil {
		return "", err
	}
	stmt.Accept(&funcReplacer{values: values})
	return restore(stmt)
}

// evaluate returns the value of each call, as a literal to put in its place.
func evaluate(ctx context.Context, db *sql.DB, calls []*ast.FuncCallExpr) (map[*ast.FuncCallExpr]ast.ExprNode, error) {
	exprs, err := restoreAll(calls)
	if err != nil {
		return nil, err
	}
	results := make([]sql.NullString, len(calls))
	dest := make([]any, len(calls))
	for i := range results {
		dest[i] = &results[i]
	}
	if err := db.QueryRowContext(ctx, "SELECT "+strings.Join(exprs, ", ")).Scan(dest...); err != nil {
		return nil, fmt.Errorf("could not evaluate %s: %w", strings.Join(exprs, ", "), err)
	}
	values := make(map[*ast.FuncCallExpr]ast.ExprNode, len(calls))
	for i, call := range calls {
		if values[call], err = typedLiteral(call, results[i]); err != nil {
			return nil, err
		}
	}
	return values, nil
}

// typedLiteral returns the value of call as an expression of the call's type:
// TIMESTAMP('...'), DATE('...'), TIME('...') or a number. A NULL stays NULL.
func typedLiteral(call *ast.FuncCallExpr, value sql.NullString) (ast.ExprNode, error) {
	if !value.Valid {
		return ast.NewValueExpr(nil, "", ""), nil
	}
	text := value.String // a number, for UNIX_TIMESTAMP
	if typeFunc := foldedTypes[strings.ToLower(call.FnName.String())]; typeFunc != "" {
		quoted, err := restore(ast.NewValueExpr(value.String, "", ""))
		if err != nil {
			return nil, err
		}
		text = typeFunc + "(" + quoted + ")"
	}
	stmt, err := parser.New().ParseOneStmt("SELECT "+text, "", "")
	if err != nil {
		return nil, fmt.Errorf("could not parse the value %s of %s: %w", text, call.FnName.O, err)
	}
	return stmt.(*ast.SelectStmt).Fields.Fields[0].Expr, nil
}

func restoreAll(calls []*ast.FuncCallExpr) ([]string, error) {
	exprs := make([]string, len(calls))
	for i, call := range calls {
		text, err := restore(call)
		if err != nil {
			return nil, err
		}
		exprs[i] = text
	}
	return exprs, nil
}

// funcCollector records the foldable function calls in a statement, and the
// first unfoldable one as an error. A call that reads a column, such as
// UNIX_TIMESTAMP(created_at), depends on the row and is left in the query.
type funcCollector struct {
	calls []*ast.FuncCallExpr
	err   error
}

func (v *funcCollector) Enter(in ast.Node) (ast.Node, bool) {
	call, ok := in.(*ast.FuncCallExpr)
	if !ok {
		return in, false
	}
	name := strings.ToLower(call.FnName.String())
	if slices.Contains(unfoldableFuncs, name) {
		v.err = fmt.Errorf("query calls %s, which returns a different value on every call", name)
		return in, true
	}
	if _, ok := foldedTypes[name]; ok && !readsColumn(call) {
		v.calls = append(v.calls, call)
		return in, true
	}
	return in, false
}

func (v *funcCollector) Leave(in ast.Node) (ast.Node, bool) {
	return in, v.err == nil
}

// funcReplacer replaces each collected call with its value.
type funcReplacer struct {
	values map[*ast.FuncCallExpr]ast.ExprNode
}

func (v *funcReplacer) Enter(in ast.Node) (ast.Node, bool) {
	call, ok := in.(*ast.FuncCallExpr)
	return in, ok && v.values[call] != nil
}

func (v *funcReplacer) Leave(in ast.Node) (ast.Node, bool) {
	if call, ok := in.(*ast.FuncCallExpr); ok && v.values[call] != nil {
		return v.values[call], true
	}
	return in, true
}

// readsColumn reports whether node refers to a column.
func readsColumn(node ast.Node) bool {
	v := &columnFinder{}
	node.Accept(v)
	return v.found
}

type columnFinder struct{ found bool }

func (v *columnFinder) Enter(in ast.Node) (ast.Node, bool) {
	_, isColumn := in.(*ast.ColumnNameExpr)
	v.found = v.found || isColumn
	return in, v.found
}

func (v *columnFinder) Leave(in ast.Node) (ast.Node, bool) {
	return in, true
}
