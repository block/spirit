// Copyright 2026 Block, Inc.

package parameterize_test

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/format"
	"github.com/block/spirit/pkg/parser/mysql"
	"github.com/block/spirit/pkg/parser/opcode"
	"github.com/block/spirit/pkg/parser/parameterize"
)

// cases is the rule table. Each case states the rule it pins down.
// binds uses fmtBind's notation: KIND:value, with charset and collation
// appended, and LIST[...] for a collapsed IN list.
var cases = []struct {
	rule     string
	in       string
	template string
	binds    []string
	// valueOnly marks a case whose values, put back, restore to a different
	// spelling of the same value.
	valueOnly bool
}{
	// Literal types.
	{
		rule:     "integer",
		in:       "SELECT pad FROM sbtest1 WHERE id=1",
		template: "SELECT `pad` FROM `sbtest1` WHERE `id`=?",
		binds:    []string{"INT:1"},
	},
	{
		rule:     "integer above MaxInt64 is unsigned",
		in:       "SELECT * FROM t WHERE a = 18446744073709551615",
		template: "SELECT * FROM `t` WHERE `a`=?",
		binds:    []string{"UINT:18446744073709551615"},
	},
	{
		rule:     "integer above MaxUint64 is decimal",
		in:       "SELECT * FROM t WHERE a = 99999999999999999999999",
		template: "SELECT * FROM `t` WHERE `a`=?",
		binds:    []string{"DECIMAL:99999999999999999999999"},
	},
	{
		rule:     "leading zeros are dropped from an integer",
		in:       "SELECT * FROM t WHERE zip = 01001",
		template: "SELECT * FROM `t` WHERE `zip`=?",
		binds:    []string{"INT:1001"},
	},
	{
		rule:     "decimal keeps its scale",
		in:       "SELECT * FROM t WHERE a = 1.50",
		template: "SELECT * FROM `t` WHERE `a`=?",
		binds:    []string{"DECIMAL:1.50"},
	},
	{
		rule:     "float (exponent)",
		in:       "SELECT * FROM t WHERE a = 1.5e3",
		template: "SELECT * FROM `t` WHERE `a`=?",
		binds:    []string{"FLOAT:1500"},
	},
	{
		rule:     "string",
		in:       `SELECT * FROM t WHERE name = 'o''brien\n' AND b = "x"`,
		template: "SELECT * FROM `t` WHERE `name`=? AND `b`=?",
		binds:    []string{`STRING:"o'brien\n"`, `STRING:"x"`},
	},
	{
		rule:     "adjacent strings are one literal",
		in:       "SELECT * FROM t WHERE a = 'ab' 'cd'",
		template: "SELECT * FROM `t` WHERE `a`=?",
		binds:    []string{`STRING:"abcd"`},
	},
	{
		rule:     "charset introducer moves to the bind",
		in:       "SELECT * FROM t WHERE a = _utf8mb4'x' AND b = _binary 'y' AND c = N'z'",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=?",
		binds:    []string{`STRING:"x" charset=utf8mb4`, `STRING:"y" charset=binary`, `STRING:"z" charset=utf8`},
	},
	{
		rule:     "COLLATE name stays and is recorded on the bind",
		in:       "SELECT * FROM t WHERE a = _utf8mb4'x' COLLATE utf8mb4_bin AND b = 'y' COLLATE utf8mb4_general_ci",
		template: "SELECT * FROM `t` WHERE `a`=? COLLATE utf8mb4_bin AND `b`=? COLLATE utf8mb4_general_ci",
		binds:    []string{`STRING:"x" charset=utf8mb4 collation=utf8mb4_bin`, `STRING:"y" collation=utf8mb4_general_ci`},
	},
	{
		rule:     "hex",
		in:       "SELECT * FROM t WHERE a = 0x0aff AND b = X'41' AND c = _latin1 X'42'",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=?",
		binds:    []string{"HEX:0aff", "HEX:41", "HEX:42 charset=latin1"},
	},
	{
		rule:     "bit",
		in:       "SELECT * FROM t WHERE a = b'101' AND b = 0b1",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=?",
		binds:    []string{"BIT:05", "BIT:01"},
	},
	{
		rule:     "temporal literals are one value each",
		in:       "SELECT * FROM t WHERE a = DATE '2020-01-02' AND b = TIME '10:11:12' AND c = TIMESTAMP '2020-01-02 10:11:12' AND d = {d '2020-01-03'}",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=? AND `d`=?",
		binds:    []string{`DATE:"2020-01-02"`, `TIME:"10:11:12"`, `TIMESTAMP:"2020-01-02 10:11:12"`, `DATE:"2020-01-03"`},
	},
	{
		rule:     "NULL, TRUE and FALSE stay",
		in:       "SELECT * FROM t WHERE a IS NULL AND b = TRUE AND c = FALSE AND d = NULL AND e <=> NULL",
		template: "SELECT * FROM `t` WHERE `a` IS NULL AND `b`=TRUE AND `c`=FALSE AND `d`=NULL AND `e`<=>NULL",
	},

	// Unary minus.
	{
		rule:     "minus on a number folds into a negative value",
		in:       "SELECT * FROM t WHERE a = -1 AND b = -1.5 AND c = -2e1 AND d = - 3",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=? AND `d`=?",
		binds:    []string{"INT:-1", "DECIMAL:-1.5", "FLOAT:-20", "INT:-3"},
	},
	{
		rule:     "minus folds at the int64 and uint64 limits",
		in:       "SELECT * FROM t WHERE a = -9223372036854775808 AND b = -9223372036854775809 AND c = -18446744073709551616",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=?",
		binds:    []string{"INT:-9223372036854775808", "DECIMAL:-9223372036854775809", "DECIMAL:-18446744073709551616"},
	},
	{
		rule:     "minus on a string or hex literal stays an operator",
		in:       "SELECT * FROM t WHERE a = -'1' AND b = -0x10 AND c = - -1",
		template: "SELECT * FROM `t` WHERE `a`=-? AND `b`=-? AND `c`=-?",
		binds:    []string{`STRING:"1"`, "HEX:10", "INT:-1"},
	},

	// IN lists.
	{
		rule:     "IN list of literals collapses to one list marker",
		in:       "SELECT * FROM t WHERE a IN (1, '2', -3, 0x04, DATE '2020-01-05')",
		template: "SELECT * FROM `t` WHERE `a` IN (?)",
		binds:    []string{`LIST[INT:1, STRING:"2", INT:-3, HEX:04, DATE:"2020-01-05"]`},
	},
	{
		rule:     "lists of different lengths share a template",
		in:       "SELECT * FROM t WHERE a IN (7)",
		template: "SELECT * FROM `t` WHERE `a` IN (?)",
		binds:    []string{"LIST[INT:7]"},
	},
	{
		rule:     "NOT IN collapses too, and its left side is still walked",
		in:       "SELECT * FROM t WHERE CONCAT(a, 'x') NOT IN ('p', 'q')",
		template: "SELECT * FROM `t` WHERE CONCAT(`a`, ?) NOT IN (?)",
		binds:    []string{`STRING:"x"`, `LIST[STRING:"p", STRING:"q"]`},
	},
	{
		rule:     "IN list with a column is not collapsed",
		in:       "SELECT * FROM t WHERE a IN (1, b, 2)",
		template: "SELECT * FROM `t` WHERE `a` IN (?,`b`,?)",
		binds:    []string{"INT:1", "INT:2"},
	},
	{
		rule:     "IN list with an input marker is not collapsed",
		in:       "SELECT * FROM t WHERE a IN (1, ?, 2)",
		template: "SELECT * FROM `t` WHERE `a` IN (?,?,?)",
		binds:    []string{"INT:1", "PARAM:0", "INT:2"},
	},
	{
		rule:     "IN list with NULL is not collapsed, and NULL stays",
		in:       "SELECT * FROM t WHERE a IN (1, NULL)",
		template: "SELECT * FROM `t` WHERE `a` IN (?,NULL)",
		binds:    []string{"INT:1"},
	},
	{
		rule:     "row IN list is not collapsed",
		in:       "SELECT * FROM t WHERE (a, b) IN ((1, 2), (3, 4))",
		template: "SELECT * FROM `t` WHERE ROW(`a`,`b`) IN (ROW(?,?),ROW(?,?))",
		binds:    []string{"INT:1", "INT:2", "INT:3", "INT:4"},
	},
	{
		rule:     "IN subquery is walked, not collapsed",
		in:       "SELECT * FROM t WHERE a IN (SELECT b FROM u WHERE c = 5)",
		template: "SELECT * FROM `t` WHERE `a` IN (SELECT `b` FROM `u` WHERE `c`=?)",
		binds:    []string{"INT:5"},
	},

	// Input markers.
	{
		rule:     "input markers keep their place among extracted values",
		in:       "SELECT * FROM t WHERE a = ? AND b = 1 AND c = ? AND d = 'x'",
		template: "SELECT * FROM `t` WHERE `a`=? AND `b`=? AND `c`=? AND `d`=?",
		binds:    []string{"PARAM:0", "INT:1", "PARAM:1", `STRING:"x"`},
	},
	{
		rule:     "input marker numbers follow the input text when restore reorders (LIMIT n OFFSET m restores as LIMIT m,n)",
		in:       "SELECT * FROM t LIMIT ? OFFSET ?",
		template: "SELECT * FROM `t` LIMIT ?,?",
		binds:    []string{"PARAM:1", "PARAM:0"},
	},

	// Positions that stay in the template.
	{
		rule:     "ORDER BY and GROUP BY ordinals stay; other literals there do not",
		in:       "SELECT a, b FROM t GROUP BY 1, FIELD(a, 3, 4) ORDER BY 2 DESC, 'k'",
		template: "SELECT `a`,`b` FROM `t` GROUP BY 1,FIELD(`a`, ?, ?) ORDER BY 2 DESC,?",
		binds:    []string{"INT:3", "INT:4", `STRING:"k"`},
	},
	{
		rule:     "an ordinal in parentheses or after a unary plus stays; a non-integer there does not",
		in:       "SELECT a, b FROM t GROUP BY ((1)) ORDER BY (+2), +(2), (2.0)",
		template: "SELECT `a`,`b` FROM `t` GROUP BY ((1)) ORDER BY (+2),+(2),(?)",
		binds:    []string{"DECIMAL:2.0"},
	},
	{
		rule:     "a ! after a comparison gets a space, which MySQL needs",
		in:       "UPDATE t SET a = !1 WHERE b <> !c AND d = !2",
		template: "UPDATE `t` SET `a`= !? WHERE `b`!= !`c` AND `d`= !?",
		binds:    []string{"INT:1", "INT:2"},
	},
	{
		rule:     "ordinal in a set operation's ORDER BY stays",
		in:       "SELECT a FROM t UNION ALL SELECT 1 FROM u ORDER BY 1 LIMIT 3",
		template: "SELECT `a` FROM `t` UNION ALL SELECT ? FROM `u` ORDER BY 1 LIMIT ?",
		binds:    []string{"INT:1", "INT:3"},
	},
	{
		rule:     "CAST and CONVERT type lengths stay",
		in:       "SELECT CAST(a AS CHAR(10)), CAST('x' AS DECIMAL(10,2)), CONVERT(b, CHAR(5)), CAST(c AS DATETIME(3)) FROM t",
		template: "SELECT CAST(`a` AS CHAR(10)),CAST(? AS DECIMAL(10, 2)),CONVERT(`b`, CHAR(5)),CAST(`c` AS DATETIME(3)) FROM `t`",
		binds:    []string{`STRING:"x"`},
	},
	{
		rule:     "CONVERT ... USING and CHAR ... USING charsets stay",
		in:       "SELECT CONVERT('x' USING utf8mb4), CHAR(65, 66 USING latin1), CHAR(67) FROM t",
		template: "SELECT CONVERT(? USING 'utf8mb4'),CHAR(?, ? USING LATIN1),CHAR(?) FROM `t`",
		binds:    []string{`STRING:"x"`, "INT:65", "INT:66", "INT:67"},
	},
	{
		rule:     "WEIGHT_STRING type and length stay",
		in:       "SELECT WEIGHT_STRING('x' AS CHAR(10)) FROM t",
		template: "SELECT WEIGHT_STRING(? AS CHAR(10)) FROM `t`",
		binds:    []string{`STRING:"x"`},
	},
	{
		rule:     "INTERVAL value is extracted, its unit stays",
		in:       "SELECT * FROM t WHERE d > NOW() - INTERVAL 1 DAY AND e < DATE_ADD(d, INTERVAL '1:2' HOUR_MINUTE) AND f = TIMESTAMPADD(MONTH, 2, d) AND EXTRACT(YEAR FROM d) = 2020",
		template: "SELECT * FROM `t` WHERE `d`>DATE_SUB(NOW(), INTERVAL ? DAY) AND `e`<DATE_ADD(`d`, INTERVAL ? HOUR_MINUTE) AND `f`=TIMESTAMPADD(MONTH, ?, `d`) AND EXTRACT(YEAR FROM `d`)=?",
		binds:    []string{"INT:1", `STRING:"1:2"`, "INT:2", "INT:2020"},
	},
	{
		rule:     "fractional-seconds precision stays",
		in:       "SELECT NOW(6), CURRENT_TIMESTAMP(3), CURTIME(2), SYSDATE(1), UTC_TIMESTAMP(4), LOCALTIME(5) FROM t",
		template: "SELECT NOW(6),CURRENT_TIMESTAMP(3),CURTIME(2),SYSDATE(1),UTC_TIMESTAMP(4),LOCALTIME(5) FROM `t`",
	},
	{
		rule:     "GROUP_CONCAT separator stays, its other literals do not",
		in:       "SELECT GROUP_CONCAT(DISTINCT a, 'x' ORDER BY b SEPARATOR ';'), GROUP_CONCAT(c) FROM t",
		template: "SELECT GROUP_CONCAT(DISTINCT `a`, ? ORDER BY `b` SEPARATOR ';'),GROUP_CONCAT(`c` SEPARATOR ',') FROM `t`",
		binds:    []string{`STRING:"x"`},
	},
	{
		rule:     "window frame bounds stay; window function arguments do not (as in Vitess)",
		in:       "SELECT SUM(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), LAG(a, 2, 0) OVER w, NTILE(4) OVER w FROM t WINDOW w AS (ORDER BY c RANGE INTERVAL 1 DAY PRECEDING)",
		template: "SELECT SUM(`a`) OVER (ORDER BY `b` ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING),LAG(`a`, ?, ?) OVER `w`,NTILE(?) OVER `w` FROM `t` WINDOW `w` AS (ORDER BY `c` RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW)",
		binds:    []string{"INT:2", "INT:0", "INT:4"},
	},
	{
		rule:     "index hints, optimizer hints and identifiers stay; comments are dropped",
		in:       "SELECT /*+ MAX_EXECUTION_TIME(1000) */ /* a comment */ a FROM db1.t1 AS x USE INDEX (idx_a) WHERE x.a = 5 -- trailing",
		template: "SELECT /*+ MAX_EXECUTION_TIME(1000)*/ `a` FROM `db1`.`t1` AS `x` USE INDEX (`idx_a`) WHERE `x`.`a`=?",
		binds:    []string{"INT:5"},
	},
	{
		rule:     "user and system variables stay",
		in:       "SELECT @a, @@session.sql_mode FROM t WHERE b = @c",
		template: "SELECT @`a`,@@SESSION.`sql_mode` FROM `t` WHERE `b`=@`c`",
	},

	// Restore order differs from walk order.
	{
		rule:     "LIMIT n OFFSET m: binds follow the template (m first)",
		in:       "SELECT * FROM t WHERE a = 'x' LIMIT 10 OFFSET 5",
		template: "SELECT * FROM `t` WHERE `a`=? LIMIT ?,?",
		binds:    []string{`STRING:"x"`, "INT:5", "INT:10"},
	},
	{
		rule:     "TRIM writes its arguments out of walk order",
		in:       "SELECT TRIM(LEADING 'x' FROM 'xxabc'), POSITION('b' IN 'abc') FROM t",
		template: "SELECT TRIM(LEADING ? FROM ?),POSITION(? IN ?) FROM `t`",
		binds:    []string{`STRING:"x"`, `STRING:"xxabc"`, `STRING:"b"`, `STRING:"abc"`},
	},

	// Other expression positions.
	{
		rule:     "function arguments, CASE, BETWEEN, LIKE, MATCH, JSON paths",
		in:       "SELECT IF(a, 1, 'n'), CASE b WHEN 2 THEN 'y' ELSE 'z' END, c->'$.k', d->>'$.m' FROM t WHERE e BETWEEN 3 AND 4 AND f LIKE 'p%' ESCAPE '!' AND MATCH(g) AGAINST ('word' IN BOOLEAN MODE)",
		template: "SELECT IF(`a`, ?, ?),CASE `b` WHEN ? THEN ? ELSE ? END,JSON_EXTRACT(`c`, ?),JSON_UNQUOTE(JSON_EXTRACT(`d`, ?)) FROM `t` WHERE `e` BETWEEN ? AND ? AND `f` LIKE ? ESCAPE '!' AND MATCH (`g`) AGAINST (? IN BOOLEAN MODE)",
		binds:    []string{"INT:1", `STRING:"n"`, "INT:2", `STRING:"y"`, `STRING:"z"`, `STRING:"$.k"`, `STRING:"$.m"`, "INT:3", "INT:4", `STRING:"p%"`, `STRING:"word"`},
	},
	{
		rule:     "select-list literals are extracted (the column name is not preserved)",
		in:       "SELECT 1, 'a' AS x FROM t",
		template: "SELECT ?,? AS `x` FROM `t`",
		binds:    []string{"INT:1", `STRING:"a"`},
	},
	{
		rule:     "derived tables, LATERAL and CTEs are walked",
		in:       "WITH c AS (SELECT 1 AS n) SELECT * FROM (SELECT 2 AS m) AS d, LATERAL (SELECT 3 AS k) AS e, c WHERE c.n < 4",
		template: "WITH `c` AS (SELECT ? AS `n`) SELECT * FROM ((SELECT ? AS `m`) AS `d`, LATERAL (SELECT ? AS `k`) AS `e`) JOIN `c` WHERE `c`.`n`<?",
		binds:    []string{"INT:1", "INT:2", "INT:3", "INT:4"},
	},
	{
		rule:     "TABLE statement",
		in:       "TABLE t ORDER BY 1 LIMIT 2",
		template: "TABLE `t` ORDER BY 1 LIMIT ?",
		binds:    []string{"INT:2"},
	},
	{
		rule:     "VALUES statement",
		in:       "VALUES ROW(1, 'a'), ROW(2, 'b')",
		template: "VALUES ROW(?,?), ROW(?,?)",
		binds:    []string{"INT:1", `STRING:"a"`, "INT:2", `STRING:"b"`},
	},
	{
		rule:     "SELECT ... FOR UPDATE",
		in:       "SELECT a FROM t WHERE b = 1 FOR UPDATE SKIP LOCKED",
		template: "SELECT `a` FROM `t` WHERE `b`=? FOR UPDATE SKIP LOCKED",
		binds:    []string{"INT:1"},
	},

	{
		rule:     "TRIM's omitted remstr is a space the parser writes out, so it is extracted; an explicit NULL stays",
		in:       "SELECT TRIM(LEADING FROM a), TRIM(TRAILING NULL FROM 'x'), TRIM(NULL FROM b) FROM t",
		template: "SELECT TRIM(LEADING ? FROM `a`),TRIM(TRAILING NULL FROM ?),TRIM(NULL FROM `b`) FROM `t`",
		binds:    []string{`STRING:" "`, `STRING:"x"`},
	},
	{
		rule:      "-0 folds to 0",
		in:        "SELECT * FROM t WHERE a = -0",
		template:  "SELECT * FROM `t` WHERE `a`=?",
		binds:     []string{"INT:0"},
		valueOnly: true,
	},
	{
		rule:     "SELECT ... INTO variables is parameterized (INTO OUTFILE is refused)",
		in:       "SELECT a FROM t WHERE b = 1 INTO @v",
		template: "SELECT `a` FROM `t` WHERE `b`=? INTO @`v`",
		binds:    []string{"INT:1"},
	},
	{
		rule:     "JSON_VALUE's path stays, because MySQL takes only a literal there (with DEFAULT it is refused)",
		in:       "SELECT JSON_VALUE(a, '$.k' RETURNING CHAR(10) NULL ON EMPTY ERROR ON ERROR) FROM t WHERE b = 'x'",
		template: "SELECT JSON_VALUE(`a`, '$.k' RETURNING CHAR(10) NULL ON EMPTY ERROR ON ERROR) FROM `t` WHERE `b`=?",
		binds:    []string{`STRING:"x"`},
	},
	{
		rule:     "a ? in a frame bound is an input marker; the bound's literals stay",
		in:       "SELECT SUM(a) OVER (ROWS ? PRECEDING), SUM(b) OVER (ORDER BY d RANGE BETWEEN INTERVAL ? DAY PRECEDING AND INTERVAL 2 DAY FOLLOWING) FROM t WHERE c = ? AND e = 5",
		template: "SELECT SUM(`a`) OVER (ROWS BETWEEN ? PRECEDING AND CURRENT ROW),SUM(`b`) OVER (ORDER BY `d` RANGE BETWEEN INTERVAL ? DAY PRECEDING AND INTERVAL 2 DAY FOLLOWING) FROM `t` WHERE `c`=? AND `e`=?",
		binds:    []string{"PARAM:0", "PARAM:1", "PARAM:2", "INT:5"},
	},
	{
		rule:     "a quoted or qualified user function named like the internal DATE-literal function stays a call",
		in:       "SELECT `'spirit``.(dateliteral`('x'), db1.`'spirit``.(dateliteral`('y') FROM t",
		template: "SELECT `'spirit``.(dateliteral`(?),`db1`.`'spirit``.(dateliteral`(?) FROM `t`",
		binds:    []string{`STRING:"x"`, `STRING:"y"`},
	},
	{
		rule:     "a CALL procedure named like the internal DATE-literal function stays the procedure",
		in:       "CALL `'spirit``.(dateliteral`('x')",
		template: "CALL `'spirit``.(dateliteral`(?)",
		binds:    []string{`STRING:"x"`},
	},

	// DML.
	{
		rule:     "INSERT rows are extracted value by value (rows are not collapsed); DEFAULT stays",
		in:       "INSERT INTO t (a, b, c) VALUES (1, 'x', DEFAULT), (2, 'y', NULL) ON DUPLICATE KEY UPDATE b = VALUES(b), c = 3",
		template: "INSERT INTO `t` (`a`,`b`,`c`) VALUES (?,?,DEFAULT),(?,?,NULL) ON DUPLICATE KEY UPDATE `b`=VALUES(`b`),`c`=?",
		binds:    []string{"INT:1", `STRING:"x"`, "INT:2", `STRING:"y"`, "INT:3"},
	},
	{
		rule:     "INSERT ... SET and REPLACE",
		in:       "REPLACE INTO t SET a = 1, b = 'x'",
		template: "REPLACE INTO `t` SET `a`=?,`b`=?",
		binds:    []string{"INT:1", `STRING:"x"`},
	},
	{
		rule:     "INSERT ... SELECT",
		in:       "INSERT INTO t (a) SELECT b + 1 FROM u WHERE c = 'x'",
		template: "INSERT INTO `t` (`a`) SELECT `b`+? FROM `u` WHERE `c`=?",
		binds:    []string{"INT:1", `STRING:"x"`},
	},
	{
		rule:     "UPDATE with ORDER BY and LIMIT",
		in:       "UPDATE t SET a = 1, b = b + 2 WHERE c = 'x' ORDER BY d LIMIT 3",
		template: "UPDATE `t` SET `a`=?, `b`=`b`+? WHERE `c`=? ORDER BY `d` LIMIT ?",
		binds:    []string{"INT:1", "INT:2", `STRING:"x"`, "INT:3"},
	},
	{
		rule:     "multi-table DELETE",
		in:       "DELETE t1 FROM t1 JOIN t2 ON t1.id = t2.id WHERE t2.a = 5",
		template: "DELETE `t1` FROM `t1` JOIN `t2` ON `t1`.`id`=`t2`.`id` WHERE `t2`.`a`=?",
		binds:    []string{"INT:5"},
	},
	{
		rule:     "CALL arguments are extracted, even when the procedure shares a built-in's name",
		in:       "CALL db1.convert(1, 'x')",
		template: "CALL `db1`.`convert`(?, ?)",
		binds:    []string{"INT:1", `STRING:"x"`},
	},
}

func TestParameterize(t *testing.T) {
	p := parser.New()
	for _, tc := range cases {
		t.Run(tc.rule, func(t *testing.T) {
			n, err := parameterize.SQL(p, tc.in)
			require.NoError(t, err)
			assert.Equal(t, tc.template, n.Template)
			got := make([]string, len(n.Binds))
			for i, b := range n.Binds {
				got[i] = fmtBind(b)
			}
			if len(tc.binds) == 0 {
				assert.Empty(t, got)
			} else {
				assert.Equal(t, tc.binds, got)
			}
			checkAST(t, n)
		})
	}
}

// TestParameterizeRoundTrip checks that every template parses, restores to
// itself, and parameterizes to itself with every bind an input marker.
func TestParameterizeRoundTrip(t *testing.T) {
	p := parser.New()
	for _, tc := range cases {
		t.Run(tc.rule, func(t *testing.T) {
			n, err := parameterize.SQL(p, tc.in)
			require.NoError(t, err)

			stmt, err := p.ParseOneStmt(n.Template, "", "")
			require.NoError(t, err, "template does not parse: %s", n.Template)
			assert.Equal(t, n.Template, restore(t, stmt))

			again, err := parameterize.SQL(p, n.Template)
			require.NoError(t, err)
			assert.Equal(t, n.Template, again.Template)
			require.Len(t, again.Binds, len(n.Binds))
			for i, b := range again.Binds {
				assert.Equal(t, parameterize.Bind{Kind: parameterize.BindParam, Param: i}, b)
			}
		})
	}
}

// TestParameterizeValuesRestoreOriginal puts every bind's value back in place of
// its marker and checks that the result means the original statement: it
// restores identically. This pins the order of Binds to the template.
func TestParameterizeValuesRestoreOriginal(t *testing.T) {
	p := parser.New()
	for _, tc := range cases {
		if strings.Contains(tc.in, "?") || tc.valueOnly {
			continue // input markers have no value to put back
		}
		t.Run(tc.rule, func(t *testing.T) {
			orig, err := p.ParseOneStmt(tc.in, "", "")
			require.NoError(t, err)
			want := restore(t, orig)

			n, err := parameterize.SQL(p, tc.in)
			require.NoError(t, err)
			parts := strings.Split(n.Template, "?")
			require.Len(t, parts, len(n.Binds)+1, "template has a ? that is not a marker")
			var sb strings.Builder
			for i, b := range n.Binds {
				sb.WriteString(parts[i])
				sb.WriteString(sqlLiteral(b))
			}
			sb.WriteString(parts[len(parts)-1])

			back, err := p.ParseOneStmt(sb.String(), "", "")
			require.NoError(t, err, sb.String())
			assert.Equal(t, want, restore(t, back))
		})
	}
}

func TestParameterizeNotParameterizable(t *testing.T) {
	p := parser.New()
	for _, sql := range []string{
		"CREATE TABLE t (a INT DEFAULT 5, b VARCHAR(10) COMMENT 'x')",
		"ALTER TABLE t ADD COLUMN c INT DEFAULT 1",
		"DROP TABLE t",
		"SET @a = 1, sql_mode = 'x'",
		"SET NAMES utf8mb4",
		"SET PASSWORD = 'secret'",
		"CREATE USER u IDENTIFIED BY 'secret'",
		"ALTER USER u IDENTIFIED BY 'secret'",
		"EXPLAIN SELECT * FROM t WHERE a = 1",
		"PREPARE s FROM 'SELECT 1'",
		"EXECUTE s USING @a",
		"DO 1",
		"SHOW TABLES LIKE 'x%'",
		"BEGIN",
		"USE db1",
		"LOAD DATA INFILE '/tmp/f' INTO TABLE t",
		// Constructs that take only literals, refused wherever they appear.
		"SELECT a FROM t WHERE b = 1 INTO OUTFILE '/tmp/secret' FIELDS TERMINATED BY ','",
		"SELECT a FROM t INTO DUMPFILE '/tmp/secret'",
		"SELECT a FROM t UNION SELECT b FROM u INTO OUTFILE '/tmp/secret'",
		"INSERT INTO t SELECT * FROM (SELECT a FROM u INTO OUTFILE '/tmp/secret') AS d",
		"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (c INT PATH '$')) AS jt",
		"SELECT * FROM t WHERE a IN (SELECT c FROM JSON_TABLE(t.j, '$[*]' COLUMNS (c INT PATH '$.secret')) AS jt)",
		"SELECT JSON_VALUE(a, '$.k' DEFAULT 'secret' ON EMPTY) FROM t",
		"UPDATE t SET b = JSON_VALUE(a, '$.k' DEFAULT 'secret' ON ERROR) WHERE c = 1",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := p.ParseOneStmt(sql, "", "")
			require.NoError(t, err)
			before := restore(t, stmt)

			n, err := parameterize.Stmt(stmt)
			require.ErrorIs(t, err, parameterize.ErrNotParameterizable)
			assert.Nil(t, n)
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "/tmp")
			assert.Equal(t, before, restore(t, stmt), "statement was modified")
		})
	}
}

func TestParameterizeErrorsCarryNoInput(t *testing.T) {
	p := parser.New()

	_, err := parameterize.SQL(p, "SELECT * FROM t WHERE ssn = '123-45-6789' AND AND")
	require.ErrorIs(t, err, parameterize.ErrSyntax)
	assert.Equal(t, "parameterize: syntax error at line 1 column 49", err.Error())

	_, err = parameterize.SQL(p, "SELECT 'secret'; SELECT 2")
	require.ErrorIs(t, err, parameterize.ErrStatementCount)
	assert.NotContains(t, err.Error(), "secret")

	_, err = parameterize.SQL(p, "")
	require.ErrorIs(t, err, parameterize.ErrStatementCount)

	// The parser keeps an unknown charset name, and Restore's error for it
	// quotes the name.
	_, err = parameterize.SQL(p, "SELECT CHAR(65 USING 'secret') FROM t")
	require.ErrorIs(t, err, parameterize.ErrRestore)
	assert.Equal(t, "parameterize: restore failed", err.Error())
}

// TestParameterizeMarkerOrder checks that a caller can find each marker's Bind
// through ParamMarkerExpr.Order.
func TestParameterizeMarkerOrder(t *testing.T) {
	p := parser.New()
	const sql = "SELECT * FROM t WHERE a = ? AND b IN (1, 2) LIMIT 10 OFFSET 5"
	n, err := parameterize.SQL(p, sql)
	require.NoError(t, err)
	sel := n.Stmt.(*ast.SelectStmt)

	count := sel.Limit.Count.(*ast.ParamMarkerExpr)
	assert.Equal(t, parameterize.Bind{Kind: parameterize.BindInt, Value: int64(10)}, n.Binds[count.Order])
	offset := sel.Limit.Offset.(*ast.ParamMarkerExpr)
	assert.Equal(t, parameterize.Bind{Kind: parameterize.BindInt, Value: int64(5)}, n.Binds[offset.Order])

	and := sel.Where.(*ast.BinaryOperationExpr)
	input := and.L.(*ast.BinaryOperationExpr).R.(*ast.ParamMarkerExpr)
	assert.Equal(t, parameterize.Bind{Kind: parameterize.BindParam, Param: 0}, n.Binds[input.Order])
	assert.Equal(t, strings.Index(sql, "?"), input.Offset, "an input marker keeps its offset")
	list := and.R.(*ast.PatternInExpr).List[0].(*ast.ParamMarkerExpr)
	assert.Equal(t, parameterize.BindList, n.Binds[list.Order].Kind)
}

func TestKindString(t *testing.T) {
	assert.Equal(t, "TIMESTAMP", parameterize.BindTimestamp.String())
	assert.Equal(t, "Kind(0)", parameterize.Kind(0).String())
	assert.Equal(t, "Kind(200)", parameterize.Kind(200).String())
}

// checkAST checks that every marker in the rewritten statement is a plain
// *ast.ParamMarkerExpr whose Order indexes Binds, each index once, and that
// the statement restores to the template. A restore-tracking wrapper left in
// the AST is invisible to a visitor (its Accept hands over the embedded
// marker) but fails the restore.
func checkAST(t *testing.T, n *parameterize.Statement) {
	t.Helper()
	c := &markerCollector{}
	n.Stmt.Accept(c)
	seen := make([]bool, len(n.Binds))
	for _, m := range c.markers {
		require.Less(t, m.Order, len(n.Binds))
		require.False(t, seen[m.Order], "Order %d used twice", m.Order)
		seen[m.Order] = true
	}
	assert.Len(t, c.markers, len(n.Binds))
	assert.Equal(t, n.Template, restore(t, n.Stmt))

	lf := &literalFinder{seen: map[uintptr]bool{}}
	lf.walk(reflect.ValueOf(n.Stmt), nil, -1, 0)
	assert.Empty(t, lf.extractable, "literal left outside a kept position")
}

// literalFinder finds every *ast.ValueExpr reachable from a statement by
// reflection, not by ast.Visitor, so it also finds a literal that a node's
// Accept fails to visit. It records the ones that are not in a position the
// rules keep.
type literalFinder struct {
	seen        map[uintptr]bool
	extractable []string
}

var fspFuncNames = map[string]bool{
	ast.CurrentTime: true, ast.CurrentTimestamp: true, ast.Curtime: true,
	ast.LocalTime: true, ast.LocalTimestamp: true, ast.Now: true,
	ast.Sysdate: true, ast.UTCTime: true, ast.UTCTimestamp: true,
}

var frameBoundType = reflect.TypeFor[ast.FrameBound]()

// walk visits v. parent is the nearest enclosing node, and idx/n the index and
// length when v is an element of one of its slices (idx is -1 otherwise).
func (lf *literalFinder) walk(v reflect.Value, parent any, idx, n int) {
	switch v.Kind() { //nolint:exhaustive // scalars hold no nodes
	case reflect.Interface:
		if !v.IsNil() {
			lf.walk(v.Elem(), parent, idx, n)
		}
	case reflect.Pointer:
		if v.IsNil() || lf.seen[v.Pointer()] {
			return
		}
		lf.seen[v.Pointer()] = true
		if ve, ok := reflect.TypeAssert[*ast.ValueExpr](v); ok {
			lf.check(ve, parent, idx, n)
			return
		}
		next := v.Interface()
		if _, ok := parent.(*ast.ByItem); ok && transparentInByItem(next) {
			next = parent
		}
		lf.walk(v.Elem(), next, -1, 0)
	case reflect.Struct:
		if v.Type() == frameBoundType {
			return // frame bounds are kept
		}
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() || f.Anonymous {
				lf.walk(v.Field(i), parent, idx, n)
			}
		}
	case reflect.Slice, reflect.Array:
		for j := range v.Len() {
			lf.walk(v.Index(j), parent, j, v.Len())
		}
	}
}

// transparentInByItem reports whether n, directly under an ORDER BY or GROUP
// BY item, leaves an integer literal below it an ordinal: MySQL reads (2)
// and +2 there as the position 2.
func transparentInByItem(n any) bool {
	switch n := n.(type) {
	case *ast.ParenthesesExpr:
		return true
	case *ast.UnaryOperationExpr:
		return n.Op == opcode.Plus
	}
	return false
}

func (lf *literalFinder) check(v *ast.ValueExpr, parent any, idx, n int) {
	if v.Kind() == ast.KindNull || (v.Kind() == ast.KindInt64 && v.Type.GetFlag()&mysql.IsBooleanFlag != 0) {
		return
	}
	switch p := parent.(type) {
	case *ast.FuncCallExpr:
		switch name := p.FnName.L; {
		case (name == ast.Convert || name == ast.WeightString) && idx >= 1,
			name == ast.CharFunc && idx == n-1,
			fspFuncNames[name]:
			return
		}
	case *ast.AggregateFuncExpr:
		if strings.EqualFold(p.F, ast.AggFuncGroupConcat) && idx == n-1 {
			return
		}
	case *ast.JSONValueExpr:
		if p.Path == ast.ExprNode(v) {
			return
		}
	case *ast.ByItem:
		if v.Kind() == ast.KindInt64 || v.Kind() == ast.KindUint64 {
			return // an ordinal (see transparentInByItem)
		}
	}
	lf.extractable = append(lf.extractable, fmt.Sprintf("%T[%d]: %v", parent, idx, v.GetValue()))
}

type markerCollector struct {
	markers []*ast.ParamMarkerExpr
}

func (c *markerCollector) Enter(n ast.Node) (ast.Node, bool) {
	if m, ok := n.(*ast.ParamMarkerExpr); ok {
		c.markers = append(c.markers, m)
	}
	return n, false
}

func (c *markerCollector) Leave(n ast.Node) (ast.Node, bool) { return n, true }

func restore(t *testing.T, n ast.Node) string {
	t.Helper()
	var sb strings.Builder
	require.NoError(t, n.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreStringWithoutDefaultCharset, &sb)))
	return sb.String()
}

func fmtBind(b parameterize.Bind) string {
	var s string
	switch b.Kind {
	case parameterize.BindParam:
		return "PARAM:" + strconv.Itoa(b.Param)
	case parameterize.BindList:
		parts := make([]string, len(b.List))
		for i, e := range b.List {
			parts[i] = fmtBind(e)
		}
		return "LIST[" + strings.Join(parts, ", ") + "]"
	case parameterize.BindString, parameterize.BindDate, parameterize.BindTime, parameterize.BindTimestamp:
		s = fmt.Sprintf("%s:%q", b.Kind, b.Value.(string))
	case parameterize.BindHex, parameterize.BindBit:
		s = fmt.Sprintf("%s:%x", b.Kind, b.Value.([]byte))
	case parameterize.BindFloat:
		s = b.Kind.String() + ":" + strconv.FormatFloat(b.Value.(float64), 'g', -1, 64)
	case parameterize.BindInt, parameterize.BindUint, parameterize.BindDecimal:
		s = fmt.Sprintf("%s:%v", b.Kind, b.Value)
	}
	if b.Charset != "" {
		s += " charset=" + b.Charset
	}
	if b.Collation != "" {
		s += " collation=" + b.Collation
	}
	return s
}

// sqlLiteral renders a bind as the SQL literal it came from.
func sqlLiteral(b parameterize.Bind) string {
	var s string
	switch b.Kind {
	case parameterize.BindInt:
		s = strconv.FormatInt(b.Value.(int64), 10)
	case parameterize.BindUint:
		s = strconv.FormatUint(b.Value.(uint64), 10)
	case parameterize.BindDecimal:
		s = b.Value.(string)
	case parameterize.BindFloat:
		f := b.Value.(float64)
		if math.IsInf(f, 0) || math.IsNaN(f) {
			panic("not a literal")
		}
		s = strconv.FormatFloat(f, 'e', -1, 64)
	case parameterize.BindString:
		s = quote(b.Value.(string))
	case parameterize.BindHex:
		s = fmt.Sprintf("x'%x'", b.Value.([]byte))
	case parameterize.BindBit:
		s = ast.BinaryLiteral(b.Value.([]byte)).ToBitLiteralString(true)
	case parameterize.BindDate:
		s = "DATE " + quote(b.Value.(string))
	case parameterize.BindTime:
		s = "TIME " + quote(b.Value.(string))
	case parameterize.BindTimestamp:
		s = "TIMESTAMP " + quote(b.Value.(string))
	case parameterize.BindList:
		parts := make([]string, len(b.List))
		for i, e := range b.List {
			parts[i] = sqlLiteral(e)
		}
		return strings.Join(parts, ",")
	case parameterize.BindParam:
		panic(errors.New("no literal for " + b.Kind.String()))
	}
	if b.Charset != "" {
		s = "_" + b.Charset + " " + s
	}
	return s
}

func quote(s string) string {
	var sb strings.Builder
	format.NewRestoreCtx(format.RestoreStringSingleQuotes, &sb).WriteString(s)
	return sb.String()
}
