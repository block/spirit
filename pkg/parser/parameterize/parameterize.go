// Copyright 2026 Block, Inc.

// Package parameterize replaces the literals of a parsed SQL statement with ?
// markers, which Vitess and TiDB call normalizing a query. See Stmt for the
// rules. It is unrelated to the normalization rules in pkg/statement, which
// canonicalize a CREATE TABLE to the form MySQL stores.
package parameterize

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/format"
	"github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/parser/opcode"
)

// Errors returned by SQL and Stmt. None of them carry any part
// of the statement text, so they are safe to log.
var (
	// ErrSyntax is returned when the input does not parse. The
	// parser's own error is not wrapped: it quotes the text near the error,
	// which may contain a literal.
	ErrSyntax = errors.New("parameterize: syntax error")
	// ErrStatementCount is returned when the input holds zero or
	// more than one statement.
	ErrStatementCount = errors.New("parameterize: input must hold exactly one statement")
	// ErrNotParameterizable is returned for a statement that this package does
	// not parameterize (see Stmt). The error names the statement's AST type
	// or the construct that was refused.
	ErrNotParameterizable = errors.New("parameterize: statement is not parameterizable")
	// ErrRestore is returned when the rewritten statement cannot be
	// rendered. The restore error is not wrapped: it can quote the input
	// (an unknown charset name, for example).
	ErrRestore = errors.New("parameterize: restore failed")
)

// Kind is the type of a value extracted from a statement.
type Kind uint8

// The kinds of Bind. The comment on each kind gives the dynamic type of
// Bind.Value.
const (
	// BindParam is a ? marker that was already in the input. Value is nil;
	// Bind.Param holds the marker's position among the input's markers.
	BindParam Kind = iota + 1
	// BindInt is an integer literal that fits in int64. Value is an int64.
	BindInt
	// BindUint is an integer literal above math.MaxInt64 that fits in
	// uint64. Value is a uint64.
	BindUint
	// BindDecimal is an exact-value number: a literal with a decimal point
	// and no exponent, or an integer too large for uint64. Value is its
	// digits as a string ("1.50", "-99999999999999999999").
	BindDecimal
	// BindFloat is an approximate-value number (a literal with an exponent,
	// such as 1e3). Value is a float64.
	BindFloat
	// BindString is a quoted string literal. Value is a string holding its
	// bytes after unescaping; Bind.Charset and Bind.Collation describe it.
	BindString
	// BindHex is a hexadecimal literal (0x41 or X'41'). Value is a []byte.
	BindHex
	// BindBit is a bit-value literal (0b101 or b'101'). Value is a []byte.
	BindBit
	// BindDate is a DATE '...' literal. Value is the quoted text, a string.
	// The template drops the DATE keyword, so a caller that executes the
	// statement must bind the value as a date, not as a string: MySQL types
	// DATE_ADD(?, INTERVAL 1 DAY) by its argument.
	BindDate
	// BindTime is a TIME '...' literal. Value is the quoted text, a string.
	// As with BindDate, bind it as a time, not as a string.
	BindTime
	// BindTimestamp is a TIMESTAMP '...' literal. Value is the quoted text,
	// a string. As with BindDate, bind it as a datetime, not as a string.
	BindTimestamp
	// BindList is a collapsed IN list. Value is nil; Bind.List holds the
	// list's values. MySQL has no list parameter: a caller that executes
	// the rewritten statement must expand the marker into one marker per
	// element.
	BindList
)

var bindKindNames = [...]string{
	BindParam:     "PARAM",
	BindInt:       "INT",
	BindUint:      "UINT",
	BindDecimal:   "DECIMAL",
	BindFloat:     "FLOAT",
	BindString:    "STRING",
	BindHex:       "HEX",
	BindBit:       "BIT",
	BindDate:      "DATE",
	BindTime:      "TIME",
	BindTimestamp: "TIMESTAMP",
	BindList:      "LIST",
}

// String returns the kind's name, for diagnostics.
func (k Kind) String() string {
	if int(k) < len(bindKindNames) && bindKindNames[k] != "" {
		return bindKindNames[k]
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

// Bind is one value of a parameterized statement: either a literal that
// was replaced with a ? marker, or a marker that was already there.
type Bind struct {
	Kind Kind
	// Value is the literal's value. Its dynamic type depends on Kind.
	Value any
	// Charset is the charset introducer written before a string, hex or bit
	// literal (_utf8mb4'a', _binary X'61'; N'a' reads as utf8), or "" if
	// there was none. The template drops the introducer, because MySQL does
	// not accept one before a ? marker, so a caller that executes the
	// statement must apply it to the value.
	Charset string
	// Collation is the collation of a COLLATE clause applied directly to the
	// literal ('a' COLLATE utf8mb4_bin), or "". The clause itself stays in
	// the template.
	Collation string
	// Param is the position of a BindParam marker among the ? markers of
	// the input, counted from 0 in text order: the index a client binds it
	// by. It is 0 for every other kind.
	Param int
	// List holds the elements of a BindList, in order.
	List []Bind
}

// Statement is a statement with its literals replaced by ? markers.
type Statement struct {
	// Template is the statement with every extracted literal replaced by ?
	// and comments removed, rendered by Restore. It holds no value that
	// was extracted, so it can be logged.
	Template string
	// Stmt is the parsed statement rewritten so that every extracted
	// literal, every collapsed IN list and every input marker is an
	// *ast.ParamMarkerExpr whose Order is its index in Binds. Restoring it
	// yields Template.
	Stmt ast.StmtNode
	// Binds holds one entry per ? in Template, in the order they appear.
	Binds []Bind
}

// SQL parses sql with p, which must hold exactly one statement, and
// parameterizes it with Stmt.
//
// A parse error returns ErrSyntax, which carries the line and column of the
// error but no input text.
func SQL(p *parser.Parser, sql string) (*Statement, error) {
	stmts, _, err := p.ParseSQL(sql)
	if err != nil {
		return nil, syntaxError(err)
	}
	if len(stmts) != 1 {
		return nil, ErrStatementCount
	}
	return Stmt(stmts[0])
}

// syntaxError replaces a parse error with ErrSyntax, keeping only
// the position. The lexer formats errors as `line L column C near "..."`.
func syntaxError(err error) error {
	var line, col int
	if n, _ := fmt.Sscanf(err.Error(), "line %d column %d", &line, &col); n == 2 {
		return fmt.Errorf("%w at line %d column %d", ErrSyntax, line, col)
	}
	return ErrSyntax
}

// Stmt replaces the literals of stmt with ? markers, rewriting stmt
// in place, and returns the template, the rewritten statement and the
// values. It is for log redaction and query fingerprinting (the template),
// and for a planner that caches plans by template (the values).
//
// Only SELECT (including TABLE and VALUES), UNION/EXCEPT/INTERSECT, INSERT,
// REPLACE, UPDATE, DELETE and CALL are parameterized. Any other statement
// returns ErrNotParameterizable: DDL literals are part of the schema, not
// data, and other statements carry values outside expressions (account
// passwords, replication credentials, SET values) that a template could
// leak. So do these constructs, which MySQL accepts only with literals and
// which return ErrNotParameterizable wherever they appear:
//   - SELECT ... INTO OUTFILE and INTO DUMPFILE (the file name and the
//     FIELDS and LINES strings);
//   - JSON_TABLE (its paths and column defaults);
//   - JSON_VALUE ... DEFAULT <value> ON EMPTY / ON ERROR.
//
// A statement refused with ErrNotParameterizable is left unchanged, and the
// caller decides what to log for it. Any other error can leave stmt partly
// rewritten.
//
// These literals are extracted:
//   - integer, decimal, float, string, hex and bit literals, including
//     LIMIT and OFFSET values, INTERVAL values and window function
//     arguments (LAG/LEAD offsets, NTILE);
//   - a unary minus applied to a number literal, folded into a negative
//     value (-1 becomes ? with value -1);
//   - DATE, TIME and TIMESTAMP literals, as one value each;
//   - an IN list whose elements are all extractable scalar literals,
//     collapsed into a single marker (IN (?)) holding a BindList, so lists
//     of different lengths share a template. A list with any other element
//     (a column, a ? marker, NULL, a row) is not collapsed; its literals are
//     extracted one by one.
//
// These stay in the template, following the positions Vitess's normalizer
// leaves alone, plus the ones where MySQL only accepts a literal:
//   - NULL, TRUE and FALSE;
//   - ORDER BY and GROUP BY ordinals (ORDER BY 1), also when written in
//     parentheses or with a unary plus (ORDER BY (+1)), which MySQL reads
//     as the same position;
//   - the path of JSON_VALUE;
//   - window frame bounds (ROWS 1 PRECEDING); a ? written in one is
//     still an input marker with its own Bind;
//   - type lengths in CAST, CONVERT and WEIGHT_STRING, and the charset of
//     CONVERT ... USING and CHAR ... USING;
//   - the fractional-seconds precision of NOW(6) and its siblings;
//   - the GROUP_CONCAT separator;
//   - INTERVAL units, COLLATE names, index and optimizer hints, and
//     identifiers.
//
// A charset introducer moves from the template to Bind.Charset, because
// MySQL rejects an introducer before a marker. The DATE, TIME and TIMESTAMP
// keywords of a temporal literal move to Bind.Kind in the same way, so a
// caller that executes the statement must bind each value with its type.
//
// Values are not deduplicated: each ? has its own Bind, as MySQL prepared
// statements require. Multi-row INSERT ... VALUES lists are not collapsed.
//
// Column names are not preserved: MySQL names an unaliased select-list
// expression after its text, so SELECT 1 returns a column named 1 while the
// template SELECT ? names it ?. Stmt does not add an alias, because the
// alias would carry the literal into the template. A planner that executes
// the rewritten statement must take result column names from the original.
func Stmt(stmt ast.StmtNode) (*Statement, error) {
	switch stmt.(type) {
	case *ast.SelectStmt, *ast.SetOprStmt, *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.CallStmt:
	default:
		return nil, fmt.Errorf("%w: %T", ErrNotParameterizable, stmt)
	}
	nz := &parameterizer{preflight: true}
	stmt.Accept(nz)
	if nz.err != nil {
		return nil, nz.err
	}
	nz.preflight = false
	nz.markers, nz.order = nz.markersBuf[:0], nz.orderBuf[:0]
	stmt.Accept(nz)

	// The walk visits children in Accept order, which is not always the
	// order Restore writes them (LIMIT 10 OFFSET 5 restores as LIMIT 5,10,
	// and TRIM writes its arguments out of order). Each marker records
	// itself when it is restored, so Binds follow the template. A marker
	// that is never restored, or restored twice, fails the call: the
	// template would not match Binds.
	var sb strings.Builder
	err := nz.err
	if err == nil {
		sb.Grow(64)
		if stmt.Restore(format.NewRestoreCtx(templateRestoreFlags, &sb)) != nil {
			err = ErrRestore
		} else if len(nz.order) != len(nz.markers) {
			err = fmt.Errorf("parameterize: restored %d markers, extracted %d", len(nz.order), len(nz.markers))
		}
	}
	// Replace each restore-tracking marker with its *ast.ParamMarkerExpr,
	// on error too, so the statement holds only parser types.
	stmt.Accept(unwrapper{})
	if err != nil {
		return nil, err
	}

	nz.numberInputParams()
	binds := make([]Bind, len(nz.order))
	for i, walkIdx := range nz.order {
		m := nz.markers[walkIdx]
		m.restoreIdx = -1 // mark consumed; a second restore is an error
		m.Order = i
		binds[i] = m.bind
	}
	return &Statement{Template: sb.String(), Stmt: stmt, Binds: binds}, nil
}

// templateRestoreFlags renders the template. A literal that stays in the
// template (a GROUP_CONCAT separator) is written without the default
// charset introducer the parser attaches to every string.
const templateRestoreFlags = format.DefaultRestoreFlags | format.RestoreStringWithoutDefaultCharset

// marker is the ? that replaces a literal while the template is restored.
// It embeds the *ast.ParamMarkerExpr that ends up in the AST and records the
// order Restore writes it in; unwrapper then swaps the embedded marker in.
type marker struct {
	ast.ParamMarkerExpr
	nz         *parameterizer
	walkIdx    int
	restoreIdx int
	bind       Bind
}

// Restore implements ast.Node. It writes ? and records the marker's
// position in the template.
func (m *marker) Restore(ctx *format.RestoreCtx) error {
	if m.restoreIdx != 0 {
		return errors.New("marker restored twice")
	}
	m.nz.order = append(m.nz.order, m.walkIdx)
	m.restoreIdx = len(m.nz.order)
	ctx.WritePlain("?")
	return nil
}

// unwrapper replaces every marker with its embedded *ast.ParamMarkerExpr.
// Accept on a marker is the promoted (*ast.ParamMarkerExpr).Accept, so the
// visitor already receives the embedded marker; returning it is enough for
// the parent to store it in place of the wrapper.
type unwrapper struct{}

func (unwrapper) Enter(n ast.Node) (ast.Node, bool) { return n, false }
func (unwrapper) Leave(n ast.Node) (ast.Node, bool) { return n, true }

// parameterizer is the ast.Visitor that replaces literals with markers.
type parameterizer struct {
	markers []*marker // in walk order
	order   []int     // walk indexes, in restore order
	// keep holds literals that must stay in the template, registered by
	// their parent before the walk reaches them.
	keep []ast.ExprNode
	// call is the procedure of a CALL statement, whose name may shadow a
	// built-in function without being one.
	call *ast.FuncCallExpr
	// inFrame counts the window frame bounds the walk is inside.
	inFrame int
	// preflight is set during the first walk, which only looks for
	// constructs to refuse and changes nothing.
	preflight bool
	err       error
	// Backing arrays that save two allocations for short statements.
	markersBuf [4]*marker
	orderBuf   [4]int
}

// fspFuncs are the functions whose only argument is a fractional-seconds
// precision, which MySQL accepts only as an integer literal.
var fspFuncs = map[string]bool{
	ast.CurrentTime:      true,
	ast.CurrentTimestamp: true,
	ast.Curtime:          true,
	ast.LocalTime:        true,
	ast.LocalTimestamp:   true,
	ast.Now:              true,
	ast.Sysdate:          true,
	ast.UTCTime:          true,
	ast.UTCTimestamp:     true,
}

// Enter implements ast.Visitor.
func (nz *parameterizer) Enter(n ast.Node) (ast.Node, bool) {
	if nz.err != nil {
		return n, true
	}
	if nz.preflight {
		nz.err = refuse(n)
		return n, nz.err != nil
	}
	switch n := n.(type) {
	case *ast.ValueExpr:
		if nz.inFrame > 0 || slices.Contains(nz.keep, ast.ExprNode(n)) {
			return n, true
		}
		if b, ok := literalBind(n); ok {
			return nz.newMarker(b), true
		}
		if !keptLiteral(n) {
			nz.err = fmt.Errorf("parameterize: unsupported literal kind %d", n.Kind())
		}
		return n, true
	case *ast.ParamMarkerExpr:
		m := nz.newMarker(Bind{Kind: BindParam})
		m.ParamMarkerExpr = *n // keep Offset and InExecute
		return m, true
	case *ast.UnaryOperationExpr:
		if b, ok := negatedBind(n); ok {
			return nz.newMarker(b), true
		}
	case *ast.SetCollationExpr:
		if v, ok := n.Expr.(*ast.ValueExpr); ok {
			if b, ok := literalBind(v); ok && (b.Kind == BindString || b.Kind == BindHex || b.Kind == BindBit) {
				b.Collation = n.Collate
				n.Expr = nz.newMarker(b)
				return n, true
			}
		}
	case *ast.PatternInExpr:
		if list, ok := collapsibleList(n); ok {
			node, _ := n.Expr.Accept(nz)
			n.Expr = node.(ast.ExprNode)
			n.List = []ast.ExprNode{nz.newMarker(Bind{Kind: BindList, List: list})}
			return n, true
		}
	case *ast.CallStmt:
		nz.call = n.Procedure
	case *ast.FuncCallExpr:
		if n != nz.call {
			if b, ok := temporalBind(n); ok {
				return nz.newMarker(b), true
			}
		}
	case *ast.FrameBound:
		// Frame bounds define the window, not data (Vitess skips them too),
		// so their literals stay. A ? in one is still an input marker.
		nz.inFrame++
	}
	nz.keepLiterals(n)
	return n, false
}

// keepLiterals registers the literal children of n that must stay in the
// template, because MySQL's grammar takes only a literal there or reads it
// as something other than a value.
func (nz *parameterizer) keepLiterals(n ast.Node) {
	switch n := n.(type) {
	case *ast.FuncCallExpr:
		nz.keepFuncArgs(n)
	case *ast.JSONValueExpr:
		// MySQL accepts only a string literal as the path.
		nz.keep = append(nz.keep, n.Path)
	case *ast.ByItem:
		if v := parenthesizedOrdinal(n.Expr); v != nil {
			nz.keep = append(nz.keep, v)
		}
	case *ast.AggregateFuncExpr:
		// GROUP_CONCAT stores its SEPARATOR, a literal in MySQL's grammar,
		// as its last argument.
		if strings.EqualFold(n.F, ast.AggFuncGroupConcat) && len(n.Args) > 0 {
			nz.keep = append(nz.keep, n.Args[len(n.Args)-1])
		}
	}
}

// refuse returns ErrNotParameterizable for a construct whose literals are
// not expressions (or must stay literals), so a template would either leak
// them or not parse.
func refuse(n ast.Node) error {
	switch n := n.(type) {
	case *ast.SelectIntoOption:
		switch n.Tp {
		case ast.SelectIntoOutfile:
			return fmt.Errorf("%w: SELECT ... INTO OUTFILE", ErrNotParameterizable)
		case ast.SelectIntoDumpfile:
			return fmt.Errorf("%w: SELECT ... INTO DUMPFILE", ErrNotParameterizable)
		case ast.SelectIntoVars:
		}
	case *ast.JSONTableExpr:
		return fmt.Errorf("%w: JSON_TABLE", ErrNotParameterizable)
	case *ast.JSONValueExpr:
		if (n.OnEmpty != nil && n.OnEmpty.Default != nil) || (n.OnError != nil && n.OnError.Default != nil) {
			return fmt.Errorf("%w: JSON_VALUE ... DEFAULT", ErrNotParameterizable)
		}
	}
	return nil
}

// keepFuncArgs registers the arguments of a built-in function that are
// syntax rather than values: MySQL's grammar takes a literal or a keyword
// there, not an expression.
func (nz *parameterizer) keepFuncArgs(f *ast.FuncCallExpr) {
	if f == nz.call || f.Schema.L != "" || f.Tp != ast.FuncCallExprTypeKeyword || len(f.Args) == 0 {
		return
	}
	switch name := f.FnName.L; {
	case name == ast.Convert, name == ast.WeightString:
		// CONVERT(x USING cs): the charset name.
		// WEIGHT_STRING(x AS CHAR(n)): the type keyword and its length.
		nz.keep = append(nz.keep, f.Args[1:]...)
	case name == ast.CharFunc:
		// CHAR(n, ... USING cs): the charset name (NULL when absent).
		nz.keep = append(nz.keep, f.Args[len(f.Args)-1])
	case fspFuncs[name]:
		nz.keep = append(nz.keep, f.Args...)
	}
}

// Leave implements ast.Visitor.
func (nz *parameterizer) Leave(n ast.Node) (ast.Node, bool) {
	if _, ok := n.(*ast.FrameBound); ok && !nz.preflight {
		nz.inFrame--
	}
	return n, nz.err == nil
}

func (nz *parameterizer) newMarker(b Bind) *marker {
	m := &marker{nz: nz, walkIdx: len(nz.markers), bind: b}
	nz.markers = append(nz.markers, m)
	return m
}

// numberInputParams sets Bind.Param of the input's markers to their index in
// text order, which is the order a client binds them in.
func (nz *parameterizer) numberInputParams() {
	var params []*marker
	for _, m := range nz.markers {
		if m.bind.Kind == BindParam {
			params = append(params, m)
		}
	}
	slices.SortFunc(params, func(a, b *marker) int { return a.Offset - b.Offset })
	for i, m := range params {
		m.bind.Param = i
	}
}

// parenthesizedOrdinal returns the integer literal of an ORDER BY or GROUP
// BY item written as (2), +2 or any nesting of the two, or nil. MySQL reads
// it as a column position, like the bare 2 that the parser already turns
// into an ast.PositionExpr, while (?) would sort by a constant.
func parenthesizedOrdinal(e ast.ExprNode) *ast.ValueExpr {
	for {
		switch n := e.(type) {
		case *ast.ParenthesesExpr:
			e = n.Expr
		case *ast.UnaryOperationExpr:
			if n.Op != opcode.Plus {
				return nil
			}
			e = n.V
		case *ast.ValueExpr:
			if n.Kind() == ast.KindInt64 || n.Kind() == ast.KindUint64 {
				return n
			}
			return nil
		default:
			return nil
		}
	}
}

// keptLiteral reports whether v is a literal that stays in the template.
func keptLiteral(v *ast.ValueExpr) bool {
	return v.Kind() == ast.KindNull || isBoolLiteral(v)
}

func isBoolLiteral(v *ast.ValueExpr) bool {
	return v.Kind() == ast.KindInt64 && v.Type.GetFlag()&mysql.IsBooleanFlag != 0
}

// literalBind returns the Bind for an extractable literal.
func literalBind(v *ast.ValueExpr) (Bind, bool) {
	switch v.Kind() {
	case ast.KindInt64:
		if isBoolLiteral(v) {
			return Bind{}, false
		}
		return Bind{Kind: BindInt, Value: v.GetInt64()}, true
	case ast.KindUint64:
		// The grammar types some integers unsigned whatever their value
		// (LIMIT and OFFSET), so the kind follows the value.
		if u := v.GetUint64(); u <= math.MaxInt64 {
			return Bind{Kind: BindInt, Value: int64(u)}, true
		}
		return Bind{Kind: BindUint, Value: v.GetUint64()}, true
	case ast.KindMysqlDecimal:
		return Bind{Kind: BindDecimal, Value: v.GetMysqlDecimal().String()}, true
	case ast.KindFloat32, ast.KindFloat64:
		return Bind{Kind: BindFloat, Value: v.GetFloat64()}, true
	case ast.KindString, ast.KindBytes:
		return Bind{Kind: BindString, Value: v.GetString(), Charset: introducer(v)}, true
	case ast.KindBinaryLiteral:
		kind := BindBit
		if v.Type.GetFlag()&mysql.UnsignedFlag != 0 {
			kind = BindHex // the lexer flags hex literals unsigned; see ValueExpr.Restore
		}
		return Bind{Kind: kind, Value: slices.Clone(v.GetBytes()), Charset: introducer(v)}, true
	}
	return Bind{}, false
}

// introducer returns the charset introducer written before a literal.
func introducer(v *ast.ValueExpr) string {
	if v.Type.GetFlag()&mysql.UnderScoreCharsetFlag == 0 {
		return ""
	}
	return v.Type.GetCharset()
}

// negatedBind folds -<number literal> into one negative value.
func negatedBind(u *ast.UnaryOperationExpr) (Bind, bool) {
	if u.Op != opcode.Minus {
		return Bind{}, false
	}
	v, ok := u.V.(*ast.ValueExpr)
	if !ok {
		return Bind{}, false
	}
	b, ok := literalBind(v)
	if !ok {
		return Bind{}, false
	}
	switch b.Kind {
	case BindInt:
		// A literal is never negative, so this cannot overflow.
		b.Value = -b.Value.(int64)
	case BindUint:
		if u := b.Value.(uint64); u == 1<<63 {
			b = Bind{Kind: BindInt, Value: int64(math.MinInt64)}
		} else {
			b = Bind{Kind: BindDecimal, Value: "-" + strconv.FormatUint(u, 10)}
		}
	case BindDecimal:
		b.Value = "-" + b.Value.(string)
	case BindFloat:
		b.Value = -b.Value.(float64)
	case BindString, BindHex, BindBit:
		// -'a', -X'61': MySQL converts the string to a number at run time.
		return Bind{}, false
	case BindParam, BindDate, BindTime, BindTimestamp, BindList:
		return Bind{}, false // literalBind does not return these
	}
	return b, true
}

// temporalBind returns the Bind for a DATE, TIME or TIMESTAMP literal, which
// the parser represents as a call to an internal function. A quoted or
// schema-qualified call with the same name is a user function; FuncCallExpr
// restores it as a call, so it is left one.
func temporalBind(f *ast.FuncCallExpr) (Bind, bool) {
	if f.Tp != ast.FuncCallExprTypeKeyword || f.Schema.L != "" {
		return Bind{}, false
	}
	var kind Kind
	switch f.FnName.L {
	case ast.DateLiteral:
		kind = BindDate
	case ast.TimeLiteral:
		kind = BindTime
	case ast.TimestampLiteral:
		kind = BindTimestamp
	default:
		return Bind{}, false
	}
	if len(f.Args) != 1 {
		return Bind{}, false
	}
	v, ok := f.Args[0].(*ast.ValueExpr)
	if !ok || v.Kind() != ast.KindString {
		return Bind{}, false
	}
	return Bind{Kind: kind, Value: v.GetString()}, true
}

// collapsibleList returns the values of an IN list whose elements are all
// extractable scalar literals.
func collapsibleList(in *ast.PatternInExpr) ([]Bind, bool) {
	if in.Sel != nil || len(in.List) == 0 {
		return nil, false
	}
	list := make([]Bind, 0, len(in.List))
	for _, e := range in.List {
		var b Bind
		var ok bool
		switch e := e.(type) {
		case *ast.ValueExpr:
			b, ok = literalBind(e)
		case *ast.UnaryOperationExpr:
			b, ok = negatedBind(e)
		case *ast.FuncCallExpr:
			b, ok = temporalBind(e)
		}
		if !ok {
			return nil, false
		}
		list = append(list, b)
	}
	return list, true
}
