# Parser

A MySQL-compatible SQL parser, used by Spirit to parse DDL and understand
schemas.

This package is a hard fork of the
[TiDB parser](https://github.com/pingcap/tidb/tree/master/pkg/parser)
(`github.com/pingcap/tidb/pkg/parser`), taken from upstream master as of
May 2026 (via `block/tidb@e528fd979fc8`, which added spatial type/index
support). We are grateful to PingCAP and the TiDB contributors for
building and maintaining an excellent MySQL-compatible parser for over a
decade — and for accepting many of our compatibility fixes upstream over
the years. The fork retains their Apache-2.0 license and copyright
headers.

## Why fork?

Spirit only needs to parse the MySQL dialect, and only cares about the
syntax a schema-change tool encounters. TiDB's parser necessarily carries
TiDB-specific extensions (TiDB system functions, hints, `ADMIN`/`BRIE`
statements, syntax bound to TiKV/TiFlash concepts) and some MariaDB
syntax. Forking lets us:

- strip everything that is not MySQL, so what remains is auditable
  against the MySQL manual;
- add the functionality we need quickly, without waiting on an upstream
  release cadence;
- keep Spirit's dependency graph small (the parser no longer drags in
  `pingcap/*` modules, `zap`, or their transitive dependencies).

## What changed relative to upstream

- **MySQL-only surface.** TiDB-specific statements, keywords, system
  functions, optimizer hints, and MariaDB syntax (e.g. `SYSTEM_TIME`
  partitioning, `ILIKE`, `FLUSH CLIENT_ERRORS_SUMMARY`) are removed.
  The reserved-word set now matches MySQL 8.0 (see
  [Testing](#testing-against-real-mysql)).
- **Smaller charset catalog.** Only the encodings the lexer actually
  transforms remain (utf8/utf8mb4, ascii, latin1, binary); other charset
  names are still recognized in DDL but are not transcoded. Custom
  charset registration was removed.
- **Modern Go, stdlib errors.** The `terror`/`pingcap/errors` machinery
  was replaced with plain wrapped errors (`errors.Is`/`As` work as
  expected); `zap` logging was removed; the code passes this repo's
  `golangci-lint` configuration.
- **Dead weight removed.** The legacy `Format(io.Writer)` pretty-printer,
  the `driver` indirection, keyword-listing generators, and APIs unused
  by Spirit are deleted. `deadcode -test ./...` reports only
  interface-conformance markers.
- **Upstream fixes ported.** MySQL-compatibility fixes that landed in
  TiDB after the fork base are ported when relevant (e.g. the parser
  depth DoS guard, `INSERT ... AS row_alias`, dual-password syntax,
  `SET_VAR` decimal hints, and `GROUP_CONCAT` separator charset
  handling), as is the opt-in
  `format.RestoreSkipRedundantParentheses` restore flag, which lets
  expression `Restore` drop parentheses that MySQL's precedence and
  associativity rules make unnecessary (`a + (b * c)` restores as
  `a + b * c`; `a - (b - c)` keeps its parentheses). Spirit uses it to
  canonicalize CHECK-constraint and generated-column expressions.
- **Fixes beyond upstream.** Parenthesized default values keep their
  parentheses through a parse/restore round trip (`DEFAULT ('{}')` is an
  ast.ParenthesesExpr): MySQL 8.0.13+ treats `DEFAULT ('{}')` and
  `DEFAULT '{}'` as different DDL, and BLOB/TEXT/JSON/GEOMETRY columns
  only accept the parenthesized form. The upstream parser still restores
  both to the bare form (pingcap/tidb#57768). Keyword-named functions
  also parse in DEFAULT expressions (`DEFAULT (point(0,0))` — the MySQL
  manual's own expression-default example; upstream special-cases only
  REPLACE), and the spatial constructors (`linestring()`, `polygon()`,
  `multipoint()`, ...) parse as function calls in every expression
  context — as keyword tokens they previously only worked as column
  types (block/spirit#1128). Quoted string literals restore as valid,
  single-line MySQL literals with the same value: `RestoreCtx.WriteString`
  backslash-escapes `\`, NUL, LF, CR, and SUB whenever a quoting flag is
  set (upstream only doubles the quote character, so `'a\\b'` restored
  as `'a\b'` and a COMMENT containing a newline restored across two
  lines). `RestoreStringEscapeBackslash` now only affects unquoted
  output. `TRIM(NULL FROM x)` restores its explicit `NULL` remstr
  (upstream drops it, which changes the result and, without a direction,
  restores `TRIM(FROM x)`, which does not parse). A `!` written after
  `<`, `=` or `>` restores with a space before it (`a= !b`): MySQL's
  lexer reads `=!`, `<!`, `<>!` and similar pairs as one operator and
  rejects it, and upstream writes no space. ENUM and SET columns restore an explicit charset, binary
  included (`ENUM('a','b') CHARACTER SET BINARY`); upstream writes a
  column charset only for CHAR/VARCHAR/TEXT, so the restored DDL created
  the column in the table's default charset. Every MySQL 8.0/8.4
  optimizer hint is kept in the AST and restored (upstream drops the
  ones TiDB does not implement, such as `BKA`, `INDEX` or `SEMIJOIN`,
  with a warning). Hint strings are scanned the way MySQL's hint lexer
  scans them, with no backslash escapes, and a `SET_VAR` value restores
  quoted or unquoted as it was written, so MySQL reads the restored hint
  the same way. A hint whose text would contain `*/` fails `Restore`
  instead of ending the comment early. As in MySQL, a syntax error in a
  hint comment keeps the hints before it (with a warning) and drops the
  rest of the comment.

The AST (`ast` package), `format` restore machinery, `charset`, `mysql`
constants, `opcode`, and `types` packages keep their upstream shapes, so
code written against the TiDB parser API generally ports with an import
change.

## Usage

```go
import (
    "github.com/block/spirit/pkg/parser"
    "github.com/block/spirit/pkg/parser/ast"
)

p := parser.New()
stmts, warns, err := p.ParseSQL("ALTER TABLE t1 ADD COLUMN b INT")
_ = warns
if err != nil {
    // handle parse error
}
alter := stmts[0].(*ast.AlterTableStmt)
```

## Parameterizing statements

The [`parameterize`](parameterize/) package replaces the literals of a DML
statement with `?` markers in one AST walk, and returns both a template
that is safe to log (literals removed, comments dropped) and the extracted
values, typed and in template order, for a planner that caches plans by
template. It returns an error rather than a template it cannot vouch for:
a parse error carries no input text, and statements other than SELECT,
set operations, INSERT/REPLACE, UPDATE, DELETE and CALL are refused, as
are constructs that take only literals (`INTO OUTFILE`, `JSON_TABLE`,
`JSON_VALUE ... DEFAULT`). The positions that stay literal (ORDER BY
ordinals, CAST lengths, frame bounds, the JSON_VALUE path, ...) follow
Vitess's normalizer and MySQL's grammar, and are listed on
`parameterize.Stmt`. Vitess and TiDB call this operation normalizing; it
is unrelated to the CREATE TABLE normalization rules in `pkg/statement`.

```go
n, err := parameterize.SQL(parser.New(), "SELECT pad FROM sbtest1 WHERE id IN (1, 2)")
// n.Template: SELECT `pad` FROM `sbtest1` WHERE `id` IN (?)
// n.Binds:    [{Kind: BindList, List: [{BindInt 1} {BindInt 2}]}]
```

## Diffing privileges

The [`privs`](privs/) package compares two sets of `GRANT` statements for
one account (what it should have, and what `SHOW GRANTS` reports) and
returns the `GRANT` and `REVOKE` statements that turn the second into the
first. It allows for the ways MySQL rewrites grants when it reads them
back: the `USAGE` pseudo-privilege, the order of privileges and columns,
the case of column, routine and dynamic privilege names, and the column
privileges that a table-level `REVOKE` also removes.

`ALL PRIVILEGES` on a database, table, procedure, function or library is
expanded into the privileges it stands for at that level, on both sides.
Comparing `ALL` with a shorter list therefore returns only the privileges
that differ. `ALL` does not include `GRANT OPTION`.

When an account has every privilege on a table, `SHOW GRANTS` reports only
`ALL PRIVILEGES` and leaves out the account's column privileges there. If
every table privilege is expected too, `Diff` does not report an expected
column privilege as missing. If the changes take away some of the table
privileges, column privileges that were hidden can appear in `SHOW GRANTS`,
so run `Diff` again after applying them.

`WITH GRANT OPTION` is diffed the way MySQL stores it: once per level for
static privileges, and once per dynamic privilege. A missing level flag is
added with `GRANT USAGE ... WITH GRANT OPTION`, and an extra one is removed
with `REVOKE GRANT OPTION`. On `*.*`, that also removes the option from
every dynamic privilege, although `SHOW GRANTS` does not report it until
`FLUSH PRIVILEGES` or a restart, so the expected ones are granted again
after it. MySQL cannot remove `GRANT OPTION` from one dynamic privilege, so that privilege
is revoked and granted again without it. Apply the returned statements
together and in order: between the `REVOKE` and the `GRANT`, the account
does not have that privilege.

Roles are diffed with their `WITH ADMIN OPTION`, and `GRANT PROXY` with
its `WITH GRANT OPTION`. In MySQL, `GRANT PROXY ... WITH GRANT OPTION` also
gives the account `GRANT OPTION` on `*.*`. If that is not expected, the
next statement `Diff` returns revokes it; between the two, the account has
it.

`Diff` returns an error when an expected role has an `ADMIN OPTION` that is
not expected. Granting the role again without the option does not last:
the option returns after `FLUSH PRIVILEGES` or a restart. Revoking the role
and granting it again removes it from the account's default roles, which
`SHOW GRANTS` does not report. Do that by hand and restore the default
roles.

It also returns an error for grants it cannot diff as a list of privileges:
`ALL PRIVILEGES` at the global level, `*.*` (there it includes dynamic
privileges and depends on the MySQL version, so list the privileges
instead), `GRANT OPTION` in the privilege list (use `WITH GRANT OPTION`),
`GRANT ... AS`, the `REVOKE` statements that `SHOW GRANTS` reports for
partial revokes, grants to or `PROXY` on `CURRENT_USER`, and grants that do
not name the database, such as `ON *` or `ON t`.

`Diff` reads statements in the default SQL mode. Under `ANSI_QUOTES`,
`SHOW GRANTS` quotes names with double quotes, and `Diff` returns a parse
error.

```go
changes, err := privs.Diff(
	[]string{"GRANT SELECT, INSERT ON `shop`.* TO `app`"},
	[]string{"GRANT USAGE ON *.* TO `app`@`%`", "GRANT SELECT ON `shop`.* TO `app`@`%`"},
)
// changes[0].Stmt: GRANT Insert ON `shop`.* TO `app`@`%`
```

## Regenerating the parser

`parser.go` and `hintparser.go` are generated from `parser.y` and
`hintparser.y` by the vendored `goyacc` generator in [`goyacc/`](goyacc/).
It is a separate Go module, built by the Makefile, so its `modernc.org`
dependencies do not enter Spirit's runtime dependency graph. After editing
a `.y` file:

```bash
cd pkg/parser
make parser
```

The build fails if the grammar introduces shift/reduce or reduce/reduce
conflicts. Generated files are checked in; the `parser-regen` CI job
deletes them, regenerates from the grammar, and fails on any diff, so a
`.y` edit cannot ship without its regenerated output.

## Testing against real MySQL

Most tests run offline. One additional suite compares the grammar's
reserved-word set against a live MySQL server:

```bash
MYSQL_DSN="user:pass@tcp(127.0.0.1:3306)/" \
  go test -tags reserved_words_test -run TestCompareReservedWordsWithMySQL ./pkg/parser
```

## License

Apache License 2.0, same as the upstream TiDB parser. See the LICENSE
file at the repository root and the per-file copyright headers.
