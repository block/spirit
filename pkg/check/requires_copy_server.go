package check

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/utils"
)

// rowVersionsVersion is the first MySQL version that counts a table's instant
// row versions in INFORMATION_SCHEMA.INNODB_TABLES.TOTAL_ROW_VERSIONS.
const rowVersionsVersion = "8.0.29"

// RequiresCopyOnServer is RequiresCopy judged on db, the server that holds the
// table stmt alters. It reads the table's definition and the server's version
// and, for a statement that adds or drops a column on a server that counts
// them, the table's instant row versions, then answers as
// statement.AbstractStatement.RequiresCopyOnServer does: a true answer is a
// guarantee that Spirit's native attempt fails on this server, and reason
// describes the clause.
//
// database is the schema of a statement that names none. Reading the row
// versions needs the PROCESS privilege. A statement that is not an ALTER TABLE
// answers false without reading anything. err reports a statement that cannot
// be judged or a read that failed, and is never itself an answer.
func RequiresCopyOnServer(ctx context.Context, db *sql.DB, database, stmt string) (requires bool, reason string, err error) {
	stmts, err := statement.New(stmt)
	if err != nil {
		return false, "", fmt.Errorf("parse statement to judge whether it requires a copy: %w", err)
	}
	if len(stmts) != 1 {
		return false, "", fmt.Errorf("copy judgement requires exactly one statement, got %d", len(stmts))
	}
	abs := stmts[0]
	if !abs.IsAlterTable() {
		return false, "", nil
	}
	schema := abs.Schema
	if schema == "" {
		schema = database
	}
	if schema == "" {
		return false, "", fmt.Errorf("copy judgement for table %q requires a schema: the statement names none and no database was given", abs.Table)
	}
	current, err := tableDefinition(ctx, db, schema, abs.Table)
	if err != nil {
		return false, "", err
	}
	var server statement.Server
	var lowerCaseTableNames int
	if err := db.QueryRowContext(ctx, "SELECT VERSION(), @@lower_case_table_names").Scan(&server.Version, &lowerCaseTableNames); err != nil {
		return false, "", fmt.Errorf("read the server version: %w", err)
	}
	if abs.AddsOrDropsColumns() && utils.CompareMySQLVersions(server.Version, rowVersionsVersion) >= 0 {
		server.RowVersions, err = rowVersions(ctx, db, schema, current.TableName, lowerCaseTableNames == 1)
		if err != nil {
			return false, "", err
		}
	}
	requires, reason = abs.RequiresCopyOnServer(current, server)
	return requires, reason, nil
}

// rowVersions reads the instant row versions table has used, the largest
// across its partitions for a partitioned table.
func rowVersions(ctx context.Context, db *sql.DB, schema, table string, lowerCase bool) (int, error) {
	name, err := innodbTableName(schema, table)
	if err != nil {
		return 0, err
	}
	if lowerCase {
		name = strings.ToLower(name)
	}
	var versions sql.NullInt64
	if err := db.QueryRowContext(ctx,
		`SELECT MAX(TOTAL_ROW_VERSIONS) FROM INFORMATION_SCHEMA.INNODB_TABLES WHERE NAME = ? OR NAME LIKE ? ESCAPE '!'`,
		name, escapeLike(name)+"#p#%").Scan(&versions); err != nil {
		return 0, fmt.Errorf("read the instant row versions of table %s.%s: %w", schema, table, err)
	}
	if !versions.Valid {
		return 0, fmt.Errorf("read the instant row versions of table %s.%s: INFORMATION_SCHEMA.INNODB_TABLES has no row named %q", schema, table, name)
	}
	return int(versions.Int64), nil
}

// innodbTableName is the name INFORMATION_SCHEMA.INNODB_TABLES gives table:
// schema and table joined by a slash, each in the encoding MySQL uses for
// file names, which keeps ASCII letters, digits and underscores and writes any
// other ASCII byte as @ and four hex digits. A name with a non-ASCII byte is
// refused rather than guessed, since MySQL encodes those from a table.
func innodbTableName(schema, table string) (string, error) {
	encode := func(identifier string) (string, error) {
		var b strings.Builder
		for i := range len(identifier) {
			c := identifier[i]
			switch {
			case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_':
				b.WriteByte(c)
			case c < 0x80:
				fmt.Fprintf(&b, "@%04x", c)
			default:
				return "", fmt.Errorf("cannot locate %q in INFORMATION_SCHEMA.INNODB_TABLES: the name has a non-ASCII character", identifier)
			}
		}
		return b.String(), nil
	}
	s, err := encode(schema)
	if err != nil {
		return "", err
	}
	t, err := encode(table)
	if err != nil {
		return "", err
	}
	return s + "/" + t, nil
}

// escapeLike escapes the LIKE wildcards in s for a pattern whose escape
// character is !, which no sql_mode changes.
func escapeLike(s string) string {
	return strings.NewReplacer(`!`, `!!`, `%`, `!%`, `_`, `!_`).Replace(s)
}
