package utils

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// dbGrantRegexp captures the privilege list and database-name pattern from a
// database-level grant line, e.g.
//
//	GRANT ALL PRIVILEGES ON `strata_%`.* TO `user`@`%`
//
// capturing "ALL PRIVILEGES" and "strata_%". It only matches database-level
// grants (`db`.*); global (*.*), table-level, and routine grants do not match.
// SHOW GRANTS doubles a backquote inside the name; see unquoteDBName.
var dbGrantRegexp = regexp.MustCompile("^GRANT (.+) ON `((?:[^`]|``)+)`\\.\\* TO ")

// globalGrantRegexp captures the privilege list from a global grant line, e.g.
//
//	GRANT SELECT, EVENT ON *.* TO `user`@`%`
//	GRANT CONNECTION_ADMIN,SHOW_ROUTINE ON *.* TO `user`@`%`
//
// capturing "SELECT, EVENT" or "CONNECTION_ADMIN,SHOW_ROUTINE".
var globalGrantRegexp = regexp.MustCompile(`^GRANT (.+) ON \*\.\* TO `)

// migrationDBPrivileges is the database-level privilege set spirit requires to
// run a migration or move (mirroring gh-ost's historical requirement). A grant
// of ALL PRIVILEGES, or of every privilege in this set, satisfies the check.
var migrationDBPrivileges = []string{
	"ALTER", "CREATE", "DELETE", "DROP", "INDEX", "INSERT",
	"LOCK TABLES", "SELECT", "TRIGGER", "UPDATE",
}

// DBLevelGrantCoversSchema reports whether a single SHOW GRANTS line is a
// database-level grant that confers the privileges spirit needs on schemaName.
// Unlike a literal substring match, it expands MySQL wildcard patterns in the
// granted database name (see MySQLLikeMatch), so a grant on `strata_%`.* is
// recognized as covering strata_boardgames_sharded_n80. The previous literal
// match handled only exact and escaped-underscore database names.
func DBLevelGrantCoversSchema(grant, schemaName string) bool {
	m := dbGrantRegexp.FindStringSubmatch(grant)
	if m == nil || !MySQLLikeMatch(unquoteDBName(m[2]), schemaName) {
		return false
	}
	granted := splitPrivileges(m[1])
	if granted["ALL PRIVILEGES"] {
		return true
	}
	for _, p := range migrationDBPrivileges {
		if !granted[p] {
			return false
		}
	}
	return true
}

// GlobalGrantHasAny reports whether a single SHOW GRANTS line is a global
// (*.*) grant of ALL PRIVILEGES or of any privilege in privs. ALL PRIVILEGES
// counts because it includes every static privilege, so privs should contain
// at least one static privilege for it to be meaningful.
func GlobalGrantHasAny(grant string, privs ...string) bool {
	m := globalGrantRegexp.FindStringSubmatch(grant)
	if m == nil {
		return false
	}
	return hasAnyPrivilege(splitPrivileges(m[1]), privs)
}

// GlobalGrantNamesAny reports whether a single SHOW GRANTS line is a global
// (*.*) grant that names any privilege in privs explicitly. Unlike
// GlobalGrantHasAny, ALL PRIVILEGES does not count. Use it for dynamic
// privileges such as SHOW_ROUTINE: GRANT ALL includes a dynamic privilege only
// if it was registered when the grant was issued, so a global ALL grant made
// before an upgrade can lack it, and SHOW GRANTS still prints ALL PRIVILEGES.
func GlobalGrantNamesAny(grant string, privs ...string) bool {
	m := globalGrantRegexp.FindStringSubmatch(grant)
	if m == nil {
		return false
	}
	granted := splitPrivileges(m[1])
	for _, p := range privs {
		if granted[p] {
			return true
		}
	}
	return false
}

// DBLevelGrantName returns the database name of a single SHOW GRANTS line if
// it is a database-level grant whose name pattern matches schemaName (see
// MySQLLikeMatch), with the doubled backquotes SHOW GRANTS writes undone. The
// name is returned as granted, so a pattern keeps its wildcards and escapes.
//
// SHOW GRANTS prints one line per mysql.db row, and MySQL applies only one
// row to a schema, not the union of every row whose name matches it: an
// exact-name row can shadow a pattern row, depending on the order the grants
// were created. Callers that need a privilege on the schema can group the
// matching lines by this name and require the privilege on every name.
func DBLevelGrantName(grant, schemaName string) (string, bool) {
	m := dbGrantRegexp.FindStringSubmatch(grant)
	if m == nil {
		return "", false
	}
	name := unquoteDBName(m[2])
	if !MySQLLikeMatch(name, schemaName) {
		return "", false
	}
	return name, true
}

// DBLevelGrantHasAny reports whether a single SHOW GRANTS line is a
// database-level grant whose database name pattern matches schemaName (see
// MySQLLikeMatch) and that confers ALL PRIVILEGES or any privilege in privs.
func DBLevelGrantHasAny(grant, schemaName string, privs ...string) bool {
	m := dbGrantRegexp.FindStringSubmatch(grant)
	if m == nil || !MySQLLikeMatch(unquoteDBName(m[2]), schemaName) {
		return false
	}
	return hasAnyPrivilege(splitPrivileges(m[1]), privs)
}

// procedureGrantRegexp captures the privilege list, database name and
// procedure name from a procedure-level grant line, e.g.
//
//	GRANT EXECUTE ON PROCEDURE `mysql`.`rds_kill` TO `user`@`%`
//
// capturing "EXECUTE", "mysql" and "rds_kill".
var procedureGrantRegexp = regexp.MustCompile("^GRANT (.+) ON PROCEDURE `((?:[^`]|``)+)`\\.`((?:[^`]|``)+)` TO ")

// ProcedureGrantHasAny reports whether a single SHOW GRANTS line is a
// procedure-level grant on schemaName.procName that confers any privilege in
// privs. Stored routine names are not case sensitive, so neither name is
// compared case sensitively.
func ProcedureGrantHasAny(grant, schemaName, procName string, privs ...string) bool {
	m := procedureGrantRegexp.FindStringSubmatch(grant)
	if m == nil || !strings.EqualFold(unquoteDBName(m[2]), schemaName) || !strings.EqualFold(unquoteDBName(m[3]), procName) {
		return false
	}
	return hasAnyPrivilege(splitPrivileges(m[1]), privs)
}

// tableGrantRegexp captures the privilege list, database name and table name
// from a table-level grant line, e.g.
//
//	GRANT SELECT, REFERENCES (`id`) ON `orders`.`customers` TO `user`@`%`
//
// capturing "SELECT, REFERENCES (`id`)", "orders" and "customers".
var tableGrantRegexp = regexp.MustCompile("^GRANT (.+) ON `((?:[^`]|``)+)`\\.`((?:[^`]|``)+)` TO ")

// TableGrantHasAny reports whether a single SHOW GRANTS line is a table-level
// grant on schemaName.tableName that confers ALL PRIVILEGES or any privilege
// in privs on the whole table. A column-level privilege, such as
// REFERENCES (`id`), does not count: it does not confer the privilege on the
// table, and MySQL refuses a foreign key on the column it names without
// REFERENCES on the table. A table-level grant names one table and has no
// wildcards. foldCase compares the names ignoring case, as the server does
// when lower_case_table_names is not 0 (see TableNamesEqual).
func TableGrantHasAny(grant, schemaName, tableName string, foldCase bool, privs ...string) bool {
	m := tableGrantRegexp.FindStringSubmatch(grant)
	if m == nil || !TableNamesEqual(unquoteDBName(m[2]), schemaName, foldCase) || !TableNamesEqual(unquoteDBName(m[3]), tableName, foldCase) {
		return false
	}
	return hasAnyPrivilege(splitPrivileges(withoutColumnPrivileges(m[1])), privs)
}

// TableNamesEqual compares two database or table names the way the server
// does: exactly when lower_case_table_names is 0, and ignoring case when it is
// 1 or 2 (foldCase).
func TableNamesEqual(a, b string, foldCase bool) bool {
	if foldCase {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// withoutColumnPrivileges removes the column-level privileges from a
// table-level grant's privilege list, such as "SELECT (`id`, `name`)" in
// "SELECT (`id`, `name`), REFERENCES", leaving "REFERENCES". SHOW GRANTS
// backquotes every column name and doubles a backquote inside one, so a
// parenthesis or comma inside a backquoted name is part of the name and never
// ends the column list.
func withoutColumnPrivileges(privs string) string {
	var kept []string
	var current strings.Builder
	columnLevel := false
	depth := 0
	quoted := false
	endPrivilege := func() {
		if !columnLevel {
			kept = append(kept, current.String())
		}
		current.Reset()
		columnLevel = false
	}
	for i := 0; i < len(privs); i++ {
		c := privs[i]
		switch {
		case quoted:
			if c == '`' && i+1 < len(privs) && privs[i+1] == '`' {
				i++
			} else if c == '`' {
				quoted = false
			}
		case c == '`':
			quoted = true
		case c == '(':
			depth++
			columnLevel = true
		case c == ')':
			depth--
		case depth > 0:
		case c == ',':
			endPrivilege()
		default:
			current.WriteByte(c)
		}
	}
	endPrivilege()
	return strings.Join(kept, ",")
}

// unquoteDBName undoes the only escaping SHOW GRANTS applies inside a
// backquoted database name: a doubled backquote.
func unquoteDBName(name string) string {
	return strings.ReplaceAll(name, "``", "`")
}

func hasAnyPrivilege(granted map[string]bool, privs []string) bool {
	if granted["ALL PRIVILEGES"] {
		return true
	}
	for _, p := range privs {
		if granted[p] {
			return true
		}
	}
	return false
}

// splitPrivileges parses the privilege list from a GRANT statement into a set
// of individual privilege names. Database-level grants never carry column-level
// privilege lists, so a plain comma split is sufficient. Matching exact names
// (rather than substrings) avoids false positives where one privilege name
// contains another, e.g. CREATE inside CREATE VIEW or ALTER inside ALTER ROUTINE.
func splitPrivileges(privs string) map[string]bool {
	set := make(map[string]bool)
	for p := range strings.SplitSeq(privs, ",") {
		set[strings.TrimSpace(p)] = true
	}
	return set
}

// MySQLLikeMatch reports whether name matches the given MySQL LIKE-style
// pattern. As in MySQL pattern matching, '%' matches any sequence of
// characters (including the empty string), '_' matches any single character,
// and a backslash escapes the following character so that it is treated as a
// literal (so `\%` and `\_` match a literal '%' and '_').
//
// This mirrors how MySQL evaluates the database-name portion of a
// database-level GRANT. A grant on `strata_%`.* applies to a database named
// strata_boardgames, even though SHOW GRANTS reports the pattern verbatim.
// Privilege checks therefore cannot compare the granted database name to the
// target schema with a plain string match; they must expand the pattern.
func MySQLLikeMatch(pattern, name string) bool {
	p, s := []byte(pattern), []byte(name)
	var pi, si int
	// Position of the most recent '%' in the pattern and the input position
	// where it began matching, so we can backtrack and let it consume one
	// more character when a later literal fails.
	starPi, starSi := -1, 0
	for si < len(s) {
		if pi < len(p) {
			switch c := p[pi]; {
			case c == '\\' && pi+1 < len(p):
				if p[pi+1] == s[si] {
					pi += 2
					si++
					continue
				}
			case c == '%':
				starPi, starSi = pi, si
				pi++
				continue
			case c == '_' || c == s[si]:
				pi++
				si++
				continue
			}
		}
		if starPi != -1 {
			// Backtrack: let the '%' absorb one more character.
			pi = starPi + 1
			starSi++
			si = starSi
			continue
		}
		return false
	}
	// Any pattern remaining must be all '%' to match the empty suffix.
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

// StringContainsAll returns true if `s` contains all non empty given `substrings`
// The function returns `false` if no non-empty arguments are given.
func StringContainsAll(s string, substrings ...string) bool {
	nonEmptyStringsFound := false
	for _, substring := range substrings {
		if substring == "" {
			continue
		}
		if strings.Contains(s, substring) {
			nonEmptyStringsFound = true
		} else {
			// Immediate failure
			return false
		}
	}
	return nonEmptyStringsFound
}

// dbLevelGrantsByName groups the database-level grants in grants whose name
// matches schemaName by granted name (see DBLevelGrantName). A name maps to
// true if ok is true for any of its lines: one name can appear on more than
// one line, for example the user's own grant and one from an active role.
func dbLevelGrantsByName(grants []string, schemaName string, ok func(grant string) bool) map[string]bool {
	byName := map[string]bool{}
	for _, grant := range grants {
		if name, matches := DBLevelGrantName(grant, schemaName); matches {
			byName[name] = byName[name] || ok(grant)
		}
	}
	return byName
}

// DBLevelGrantsAll reports whether ok holds on every database-level grant name
// that matches schemaName, where a name holds if ok is true for any of its
// SHOW GRANTS lines. It returns false if no database-level grant matches.
//
// MySQL applies one database-level grant (mysql.db row) to a schema, not the
// union of every row whose name matches it, and SHOW GRANTS does not show
// which one. An exact-name row can shadow a pattern row, so the matching lines
// are grouped by granted name (see DBLevelGrantName) and every name must
// satisfy ok.
func DBLevelGrantsAll(grants []string, schemaName string, ok func(grant string) bool) bool {
	byName := dbLevelGrantsByName(grants, schemaName, ok)
	for _, held := range byName {
		if !held {
			return false
		}
	}
	return len(byName) > 0
}

// DBLevelGrantsCoverSchema reports whether the database-level grants in
// grants (SHOW GRANTS lines) confer the privileges spirit needs on schemaName
// (see DBLevelGrantCoversSchema) on every matching granted name
// (see DBLevelGrantsAll). It returns false if no database-level grant matches.
func DBLevelGrantsCoverSchema(grants []string, schemaName string) bool {
	return DBLevelGrantsAll(grants, schemaName, func(grant string) bool {
		return DBLevelGrantCoversSchema(grant, schemaName)
	})
}

// DBLevelGrantNamesLackingSet returns, sorted, the database-level granted names
// that match schemaName but do not carry the full set spirit needs (see
// DBLevelGrantCoversSchema) on any of their lines.
func DBLevelGrantNamesLackingSet(grants []string, schemaName string) []string {
	var lacking []string
	for name, held := range dbLevelGrantsByName(grants, schemaName, func(grant string) bool {
		return DBLevelGrantCoversSchema(grant, schemaName)
	}) {
		if !held {
			lacking = append(lacking, name)
		}
	}
	sort.Strings(lacking)
	return lacking
}

// ShadowingGrantsNote explains a refusal for missing base privileges on
// schemaName when a matching database-level grant lacks the full set: MySQL
// may apply that grant to the schema instead of one that has it. It returns ""
// if no matching database-level grant lacks the set.
func ShadowingGrantsNote(grants []string, schemaName string) string {
	lacking := DBLevelGrantNamesLackingSet(grants, schemaName)
	if len(lacking) == 0 {
		return ""
	}
	quoted := make([]string, len(lacking))
	for i, name := range lacking {
		quoted[i] = "`" + name + "`.*"
	}
	return fmt.Sprintf("grants on %s also match %s and lack the full set; MySQL may apply that grant to %s instead of one that has it",
		strings.Join(quoted, ", "), schemaName, schemaName)
}
