package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/format"
	"github.com/block/spirit/pkg/parser/mysql"
)

// foldableFuncs are evaluated once, before the archive starts, and replaced by
// their value. Without folding, a cutoff such as NOW() - INTERVAL 90 DAY would
// move forward while the archive runs, and each chunk would match a different
// set of rows. The list is from TiDB's function traits.
var foldableFuncs = []string{
	ast.Now,
	ast.RandomBytes,
	ast.CurrentTimestamp,
	ast.UTCTime,
	ast.Curtime,
	ast.CurrentTime,
	ast.UTCTimestamp,
	ast.UnixTimestamp,
	ast.Curdate,
	ast.CurrentDate,
	ast.UTCDate,
}

// unfoldableFuncs return a different value on every call, so a query that uses
// them cannot select a stable set of rows.
var unfoldableFuncs = []string{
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

// ParseQuery parses query, which must be a SELECT from exactly one table with
// a WHERE clause.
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
	if _, err := queryTable(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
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
	return name.Name.O, nil
}

// foldQuery returns query with every foldable function call replaced by its
// current value, and refuses a query that calls an unfoldable function.
func foldQuery(ctx context.Context, db *sql.DB, query string) (string, error) {
	stmt, err := ParseQuery(query)
	if err != nil {
		return "", err
	}
	v := &funcCollector{foldable: make(map[string]struct{})}
	stmt.Accept(v)
	if v.err != nil {
		return "", v.err
	}
	if len(v.foldable) == 0 {
		return query, nil
	}
	folded, err := restore(stmt)
	if err != nil {
		return "", err
	}
	for call := range v.foldable {
		var value string
		if err := db.QueryRowContext(ctx, "SELECT "+call).Scan(&value); err != nil {
			return "", fmt.Errorf("could not evaluate %s: %w", call, err)
		}
		folded = strings.ReplaceAll(folded, call, "'"+value+"'")
	}
	return folded, nil
}

// whereClause checks that MySQL accepts query, and returns its WHERE clause.
func whereClause(ctx context.Context, db *sql.DB, query string) (string, error) {
	stmt, err := ParseQuery(query)
	if err != nil {
		return "", err
	}
	if _, err := db.ExecContext(ctx, "EXPLAIN "+query); err != nil {
		return "", fmt.Errorf("could not EXPLAIN query: %w", err)
	}
	return restore(stmt.Where)
}

// funcCollector records the foldable function calls in a statement, and the
// first unfoldable one as an error.
type funcCollector struct {
	foldable map[string]struct{}
	err      error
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
	if slices.Contains(foldableFuncs, name) {
		text, err := restore(call)
		if err != nil {
			v.err = err
			return in, true
		}
		v.foldable[text] = struct{}{}
	}
	return in, false
}

func (v *funcCollector) Leave(in ast.Node) (ast.Node, bool) {
	return in, true
}

func restore(node ast.Node) (string, error) {
	var sb strings.Builder
	if err := node.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)); err != nil {
		return "", fmt.Errorf("could not restore SQL: %w", err)
	}
	return sb.String(), nil
}
