// Copyright 2026 Block, Inc.

// Package privs diffs two sets of MySQL GRANT statements and returns the GRANT and
// REVOKE statements that turn one into the other. It understands how MySQL normalizes
// grants when it reads them back, such as the USAGE pseudo-privilege and ALL PRIVILEGES.
package privs

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/auth"
	"github.com/block/spirit/pkg/parser/mysql"
)

// globalKey is the level of global privileges, as GrantOption keys it.
const globalKey = "*.*"

// privilegeSet is the privileges of one account, with names normalized so that two
// sets can be compared.
type privilegeSet struct {
	User            string
	GlobalPrivs     []string // sorted string
	Roles           []string
	IndividualPrivs map[string][]string // use DB.TABLE to map, sorted string.
	// GrantOption holds the levels where the account can grant its static privileges,
	// keyed like IndividualPrivs, with globalKey for *.*. MySQL keeps GRANT OPTION for
	// static privileges once per level, not per privilege.
	GrantOption map[string]bool
	// GrantableDynamic holds the dynamic privileges that the account has WITH GRANT
	// OPTION. MySQL keeps GRANT OPTION for each dynamic privilege separately.
	GrantableDynamic []string
}

func (ps *privilegeSet) sort() {
	sort.Strings(ps.GlobalPrivs)
	sort.Strings(ps.Roles)
	sort.Strings(ps.GrantableDynamic)
}

// Change is one GRANT or REVOKE statement that moves the actual privileges toward the
// expected ones. Apply all the changes Diff returns, in order: to clear GRANT OPTION
// from a dynamic privilege, Diff revokes the privilege and then grants it again, and
// the account lacks the privilege until the second statement runs.
type Change struct {
	Description string
	Stmt        string // SQL statement to apply this change
}

// Diff compares two sets of MySQL privileges and returns the differences.
// This is more complicated than it sounds! When you create a privilege and read it back,
// MySQL will normalize it. It might add other pseudo privileges like "USAGE".
// We expect diff to understand these features.
//
// One pass may not be enough for a table whose actual privileges are ALL PRIVILEGES.
// SHOW GRANTS does not list column privileges on such a table. If the account has some,
// and the expected privileges keep the table-wide privilege of the same type, they only
// become visible, and are only revoked by another Diff, once the account no longer has
// ALL PRIVILEGES there.
func Diff(expectedStr, actualStr []string) ([]Change, error) {
	expected, err := extractPrivs(expectedStr)
	if err != nil {
		return nil, err
	}
	actual, err := extractPrivs(actualStr)
	if err != nil {
		return nil, err
	}
	if expected.User != actual.User {
		return nil, errors.New("different users, can't diff")
	}
	changes := diffGlobal(expected, actual)
	for _, key := range sortedKeys(expected.IndividualPrivs, actual.IndividualPrivs) {
		changes = append(changes, diffLevel(key, expected, actual)...)
	}
	return append(changes, diffRoles(expected, actual)...), nil
}

// diffGlobal returns the changes to the global privileges and their GRANT OPTION.
func diffGlobal(expected, actual *privilegeSet) []Change {
	var changes []Change
	diffs := getDiffs(expected.GlobalPrivs, actual.GlobalPrivs)
	slices.Sort(diffs)
	for _, diff := range diffs {
		if slices.Contains(actual.GlobalPrivs, diff) {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Has extra privilege: %s on *.*", diff),
				Stmt:        "REVOKE " + diff + " ON *.* FROM " + expected.User,
			})
			continue
		}
		stmt := "GRANT " + diff + " ON *.* TO " + expected.User
		if slices.Contains(expected.GrantableDynamic, diff) {
			stmt += " WITH GRANT OPTION"
		}
		changes = append(changes, Change{
			Description: fmt.Sprintf("Missing privilege: %s on *.*", diff),
			Stmt:        stmt,
		})
	}
	changes = append(changes, diffDynamicGrantOption(expected, actual)...)
	return append(changes, diffGrantOption(globalKey, expected, actual)...)
}

// diffLevel returns the changes to the privileges on one database, table or routine,
// and to its GRANT OPTION.
func diffLevel(key string, expected, actual *privilegeSet) []Change {
	var changes []Change
	has := actual.IndividualPrivs[key]
	want := withoutHiddenColumns(expected.IndividualPrivs[key], has)
	diffs := getDiffs(want, has)
	slices.Sort(diffs)
	var revoked []string
	for _, diff := range diffs {
		if slices.Contains(has, diff) {
			// A table-level REVOKE already clears column privileges of the same type.
			// Diffs are sorted, so "Select" is handled before "Select (`a`)".
			if base, _, isColumn := strings.Cut(diff, " ("); isColumn && slices.Contains(revoked, base) {
				continue
			}
			revoked = append(revoked, diff)
			changes = append(changes, Change{
				Description: fmt.Sprintf("Has extra privilege: %s on %s", diff, key),
				Stmt:        fmt.Sprintf("REVOKE %s ON %s FROM %s", diff, key, expected.User),
			})
		} else {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Missing privilege: %s on %s", diff, key),
				Stmt:        fmt.Sprintf("GRANT %s ON %s TO %s", diff, key, expected.User),
			})
		}
	}
	changes = append(changes, regrantColumns(key, revoked, want, has, expected.User)...)
	return append(changes, diffGrantOption(key, expected, actual)...)
}

// withoutHiddenColumns returns the expected privileges on a table without the column
// privileges that SHOW GRANTS cannot report. An account that holds every table privilege
// reads back as ALL PRIVILEGES, with its column privileges left out. When every table
// privilege is expected too, a missing column privilege is redundant, and granting it
// would not change what SHOW GRANTS returns, so Diff would report it every time.
func withoutHiddenColumns(expected, actual []string) []string {
	if !holdsAllTablePrivs(expected) || !holdsAllTablePrivs(actual) {
		return expected
	}
	return slices.DeleteFunc(slices.Clone(expected), func(priv string) bool {
		return strings.Contains(priv, " (") && !slices.Contains(actual, priv)
	})
}

// holdsAllTablePrivs reports whether privs has every privilege that ALL PRIVILEGES gives
// on a table.
func holdsAllTablePrivs(privs []string) bool {
	return !slices.ContainsFunc(mysql.AllTablePrivs, func(p mysql.PrivilegeType) bool {
		return !slices.Contains(privs, privName(&ast.PrivElem{Priv: p}))
	})
}

// diffGrantOption returns the change to GRANT OPTION for the static privileges at one
// level. GRANT USAGE ... WITH GRANT OPTION and REVOKE GRANT OPTION change only that
// flag: they leave the privileges and the dynamic privileges' GRANT OPTION as they are.
func diffGrantOption(key string, expected, actual *privilegeSet) []Change {
	want, has := expected.GrantOption[key], actual.GrantOption[key]
	switch {
	case want && !has:
		return []Change{{
			Description: "Missing grant option on " + key,
			Stmt:        fmt.Sprintf("GRANT USAGE ON %s TO %s WITH GRANT OPTION", key, expected.User),
		}}
	case has && !want:
		return []Change{{
			Description: "Has extra grant option on " + key,
			Stmt:        fmt.Sprintf("REVOKE GRANT OPTION ON %s FROM %s", key, expected.User),
		}}
	default:
		return nil
	}
}

// diffDynamicGrantOption returns the changes to GRANT OPTION for dynamic privileges that
// both sets hold. Privileges that only one set holds are granted or revoked whole by
// diffGlobal. MySQL cannot revoke GRANT OPTION from one dynamic privilege, and REVOKE
// GRANT OPTION ON *.* leaves it on all of them, so the privilege is revoked and granted
// again without it.
func diffDynamicGrantOption(expected, actual *privilegeSet) []Change {
	var changes []Change
	diffs := getDiffs(expected.GrantableDynamic, actual.GrantableDynamic)
	slices.Sort(diffs)
	for _, diff := range diffs {
		if !slices.Contains(expected.GlobalPrivs, diff) || !slices.Contains(actual.GlobalPrivs, diff) {
			continue
		}
		if slices.Contains(expected.GrantableDynamic, diff) {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Missing grant option: %s on *.*", diff),
				Stmt:        "GRANT " + diff + " ON *.* TO " + expected.User + " WITH GRANT OPTION",
			})
			continue
		}
		changes = append(changes, Change{
			Description: fmt.Sprintf("Has extra grant option: %s on *.*", diff),
			Stmt:        "REVOKE " + diff + " ON *.* FROM " + expected.User,
		}, Change{
			Description: fmt.Sprintf("Privilege removed to clear its grant option: %s on *.*", diff),
			Stmt:        "GRANT " + diff + " ON *.* TO " + expected.User,
		})
	}
	return changes
}

// diffRoles returns the role grants and revokes.
func diffRoles(expected, actual *privilegeSet) []Change {
	var changes []Change
	diffs := getDiffs(expected.Roles, actual.Roles)
	slices.Sort(diffs)
	for _, diff := range diffs {
		if slices.Contains(actual.Roles, diff) {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Has extra role: %s", diff),
				Stmt:        fmt.Sprintf("REVOKE %s FROM %s", diff, expected.User),
			})
		} else {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Missing role: %s", diff),
				Stmt:        fmt.Sprintf("GRANT %s TO %s", diff, expected.User),
			})
		}
	}
	return changes
}

func extractPrivs(privs []string) (*privilegeSet, error) {
	p := parser.New()
	ps := &privilegeSet{
		IndividualPrivs: make(map[string][]string),
		GrantOption:     make(map[string]bool),
	}
	stmtNodes, _, err := p.Parse(strings.Join(privs, ";"), "", "")
	if err != nil {
		return nil, fmt.Errorf("failed to parse privileges: %w", err)
	}
	for _, stmt := range stmtNodes {
		switch grantStmt := (stmt).(type) {
		case *ast.GrantStmt:
			// Check for multiple users
			if (ps.User != "" && ps.User != escapeUser(grantStmt.Users[0].User)) || len(grantStmt.Users) > 1 {
				return nil, fmt.Errorf("multiple users in privileges, ps.User=%s, grantStmt.Users[0].User.String()=%v len(grantStmt.Users)=%v",
					ps.User, escapeUser(grantStmt.Users[0].User), len(grantStmt.Users),
				)

			}
			// Record the account before skipping USAGE: an account with no privileges
			// reads back as only GRANT USAGE, and it still has to match the expected user.
			ps.User = escapeUser(grantStmt.Users[0].User)
			if err := validateGrant(grantStmt); err != nil {
				return nil, fmt.Errorf("%w: %s", err, ps.User)
			}
			key, err := levelKey(grantStmt)
			if err != nil {
				return nil, err
			}
			expandAll(grantStmt)
			ps.recordGrantOption(key, grantStmt)
			if !slices.ContainsFunc(grantStmt.Privs, isNotUsage) {
				continue // ignore USAGE
			}
			if key == globalKey {
				ps.GlobalPrivs = append(ps.GlobalPrivs, extractPrivsFromElem(grantStmt.Privs)...)
			} else {
				ps.IndividualPrivs[key] = append(ps.IndividualPrivs[key], extractPrivsFromElem(grantStmt.Privs)...)
			}
		case *ast.GrantRoleStmt:
			// Check for multiple users
			if (ps.User != "" && ps.User != escapeUser(grantStmt.Users[0])) || len(grantStmt.Users) > 1 {
				return nil, fmt.Errorf("multiple users in privileges, ps.User=%s, grantStmt.Users[0].String()=%v len(grantStmt.Users)=%v",
					ps.User, escapeUser(grantStmt.Users[0]), len(grantStmt.Users),
				)
			}
			ps.User = escapeUser(grantStmt.Users[0])
			if grantStmt.WithAdminOption {
				return nil, fmt.Errorf("WITH ADMIN OPTION is not supported: %s", ps.User)
			}

			// Add the privileges to the ps struct
			for _, role := range grantStmt.Roles {
				ps.Roles = append(ps.Roles, quoteIdent(role.Username)+"@"+quoteIdent(role.Hostname))
			}
		default:
			return nil, fmt.Errorf("not a valid grant statement: %#v", stmt)
		}

	}
	ps.sort() // force sort
	return ps, nil
}

// levelKey returns the key that a grant's privileges and GRANT OPTION are recorded
// under: globalKey, `db`.*, `db`.`t`, or the routine type and name.
func levelKey(grantStmt *ast.GrantStmt) (string, error) {
	// ON TABLE db.t is the same grant as ON db.t, so only functions and procedures
	// get their own key.
	if grantStmt.ObjectType != ast.ObjectTypeNone && grantStmt.ObjectType != ast.ObjectTypeTable {
		// These are of the form GRANT EXECUTE ON PROCEDURE `db`.`proc` TO `user`@`host`
		// See "The object_type clause", https://dev.mysql.com/doc/refman/8.0/en/grant.html#grant-routine-privileges
		// The parser uses Level.TableName for these even though they're not necessarily tables
		// Routine names are case-insensitive in MySQL; database names are not always.
		routine := strings.ToLower(grantStmt.Level.TableName)
		return fmt.Sprintf("%s %s.%s", objectTypeToString(grantStmt.ObjectType), quoteIdent(grantStmt.Level.DBName), quoteIdent(routine)), nil
	}
	switch grantStmt.Level.Level {
	case ast.GrantLevelGlobal:
		return globalKey, nil
	case ast.GrantLevelDB:
		return quoteIdent(grantStmt.Level.DBName) + ".*", nil
	case ast.GrantLevelTable:
		return quoteIdent(grantStmt.Level.DBName) + "." + quoteIdent(grantStmt.Level.TableName), nil
	case ast.GrantLevelNone:
		fallthrough
	default:
		return "", fmt.Errorf("unknown grant level: %v", grantStmt.Level.Level)
	}
}

// recordGrantOption records what WITH GRANT OPTION gives the account. MySQL applies it
// to all static privileges at the level when the grant lists any static privilege, USAGE
// included, and to each dynamic privilege that the grant lists. Dynamic privileges that
// the account already holds keep their own setting.
func (ps *privilegeSet) recordGrantOption(key string, grantStmt *ast.GrantStmt) {
	if !grantStmt.WithGrant {
		return
	}
	if slices.ContainsFunc(grantStmt.Privs, isStatic) {
		ps.GrantOption[key] = true
		if _, ok := ps.IndividualPrivs[key]; !ok && key != globalKey {
			ps.IndividualPrivs[key] = nil // so that Diff visits a level that has only GRANT OPTION
		}
	}
	// Dynamic privileges exist only at the global level.
	if key == globalKey {
		ps.GrantableDynamic = append(ps.GrantableDynamic, dynamicPrivNames(grantStmt.Privs)...)
	}
}

// dynamicPrivNames returns the names of the dynamic privileges in a grant.
func dynamicPrivNames(privs []*ast.PrivElem) []string {
	var names []string
	for _, p := range privs {
		if !isStatic(p) {
			names = append(names, privName(p))
		}
	}
	return names
}

// validateGrant rejects grants that Diff cannot represent as a set of privilege names.
func validateGrant(grantStmt *ast.GrantStmt) error {
	// GRANT GRANT OPTION ON *.* also gives GRANT OPTION on every dynamic privilege the
	// account holds when it runs, so its result depends on the order of the grants.
	// WITH GRANT OPTION says which privileges it applies to.
	if slices.ContainsFunc(grantStmt.Privs, func(p *ast.PrivElem) bool { return p.Priv == mysql.GrantPriv }) {
		return errors.New("GRANT OPTION in the privilege list is not supported, use WITH GRANT OPTION")
	}
	if err := validateAll(grantStmt); err != nil {
		return err
	}
	// ON * and ON t refer to the session's current database, which the diff cannot know.
	if grantStmt.Level.Level != ast.GrantLevelGlobal && grantStmt.Level.DBName == "" {
		return errors.New("grants must name the database, such as ON db.* or ON db.t")
	}
	return nil
}

// validateAll rejects the forms of ALL PRIVILEGES that expandAll cannot expand.
func validateAll(grantStmt *ast.GrantStmt) error {
	if !slices.ContainsFunc(grantStmt.Privs, isAll) {
		return nil
	}
	// At the global level ALL includes dynamic privileges, and which privileges exist
	// depends on the MySQL version and the installed components.
	if grantStmt.Level.Level == ast.GrantLevelGlobal {
		return errors.New("ALL PRIVILEGES is not supported at the global level (*.*), list the privileges explicitly")
	}
	// The parser accepts ALL (a) and ALL, SELECT, but both are syntax errors in MySQL.
	if len(grantStmt.Privs) > 1 || len(grantStmt.Privs[0].Cols) > 0 {
		return errors.New("ALL PRIVILEGES cannot be combined with other privileges or a column list")
	}
	return nil
}

// expandAll replaces ALL PRIVILEGES with the privileges it stands for at the grant's
// level, so that it can be diffed against an explicit list. ALL does not include GRANT
// OPTION; WITH GRANT OPTION stays on the grant.
func expandAll(grantStmt *ast.GrantStmt) {
	if !slices.ContainsFunc(grantStmt.Privs, isAll) {
		return
	}
	var elems []*ast.PrivElem
	for _, priv := range allPrivsAt(grantStmt) {
		elems = append(elems, &ast.PrivElem{Priv: priv})
	}
	grantStmt.Privs = elems
}

// allPrivsAt returns what ALL PRIVILEGES stands for at the grant's level, which must be
// below the global level.
func allPrivsAt(grantStmt *ast.GrantStmt) mysql.Privileges {
	switch grantStmt.ObjectType {
	case ast.ObjectTypeProcedure, ast.ObjectTypeFunction, ast.ObjectTypeLibrary:
		return mysql.AllRoutinePrivs
	case ast.ObjectTypeNone, ast.ObjectTypeTable:
	}
	if grantStmt.Level.Level == ast.GrantLevelDB {
		return mysql.AllDBPrivs
	}
	return mysql.AllTablePrivs
}

func isAll(p *ast.PrivElem) bool {
	return p.Priv == mysql.AllPriv
}

func isNotUsage(p *ast.PrivElem) bool {
	return p.Priv != mysql.UsagePriv
}

// isStatic reports whether a privilege is one of MySQL's static privileges. The parser
// keeps the dynamic privileges, such as CONNECTION_ADMIN, as ExtendedPriv.
func isStatic(p *ast.PrivElem) bool {
	return p.Priv != mysql.ExtendedPriv
}

// privName returns a privilege's name as Diff compares it. Dynamic privileges have no
// enum value, so the parser keeps their name as written. MySQL reports them
// upper-cased, so they are compared that way.
func privName(p *ast.PrivElem) string {
	if !isStatic(p) {
		return strings.ToUpper(p.Name)
	}
	return p.Priv.String()
}

// regrantColumns returns the grants that restore column privileges which a
// table-level REVOKE also removes. MySQL clears column privileges of the same type
// when it revokes a table privilege, so an expected column grant that the diff saw as
// unchanged must be granted again after the table-level REVOKE.
func regrantColumns(key string, revoked, expected, actual []string, user string) []Change {
	var changes []Change
	for _, priv := range revoked {
		if strings.Contains(priv, " (") {
			continue // a column revoke does not touch other columns
		}
		for _, columnPriv := range expected {
			if !strings.HasPrefix(columnPriv, priv+" (") || !slices.Contains(actual, columnPriv) {
				continue
			}
			changes = append(changes, Change{
				Description: fmt.Sprintf("Privilege removed by the table-level revoke: %s on %s", columnPriv, key),
				Stmt:        fmt.Sprintf("GRANT %s ON %s TO %s", columnPriv, key, user),
			})
		}
	}
	return changes
}

// getDiffs returns the elements that are in only one of s1 and s2, each once.
// Duplicates within one side are ignored: granting the same privilege twice
// still means the account has it once.
func getDiffs[K comparable](s1, s2 []K) []K {
	in1, in2 := toSet(s1), toSet(s2)
	var r []K
	for k := range in1 {
		if _, ok := in2[k]; !ok {
			r = append(r, k)
		}
	}
	for k := range in2 {
		if _, ok := in1[k]; !ok {
			r = append(r, k)
		}
	}
	return r
}

func toSet[K comparable](s []K) map[K]struct{} {
	set := make(map[K]struct{}, len(s))
	for _, k := range s {
		set[k] = struct{}{}
	}
	return set
}

func extractPrivsFromElem(privs []*ast.PrivElem) []string {
	var privStrs []string
	for _, priv := range privs {
		if !isNotUsage(priv) {
			continue // USAGE means "no privileges", so it is never granted or revoked
		}
		name := privName(priv)
		if len(priv.Cols) == 0 {
			privStrs = append(privStrs, name)
			continue
		}
		// A column-level privilege becomes one entry per column, such as "Select (`a`)",
		// so that diffs, grants and revokes are per column. Comparing whole column lists
		// would turn (a, b) -> (a, c) into a grant of (a, b) and a revoke of (a, c), which
		// removes a. Names are lower-cased because MySQL column names are case-insensitive.
		for _, col := range priv.Cols {
			privStrs = append(privStrs, name+" ("+quoteIdent(col.Name.L)+")")
		}
	}
	return privStrs
}

// sortedKeys returns the keys that are in either map, sorted, so that Diff returns
// its changes in the same order on every call.
func sortedKeys(m1, m2 map[string][]string) []string {
	keys := slices.Collect(maps.Keys(m1))
	for k := range m2 {
		if _, ok := m1[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// silly that this is not correct as builtin.
func escapeUser(u *auth.UserIdentity) string {
	return quoteIdent(u.Username) + "@" + quoteIdent(u.Hostname)
}

// quoteIdent quotes a MySQL identifier with backticks, doubling any backtick inside it.
func quoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

// objectTypeToString converts the ObjectTypeType to a string representation.
// It seems like this type should have a String method, but the parser doesn't have one for some reason.
func objectTypeToString(objectType ast.ObjectTypeType) string {
	switch objectType {
	case ast.ObjectTypeTable:
		return "TABLE"
	case ast.ObjectTypeFunction:
		return "FUNCTION"
	case ast.ObjectTypeProcedure:
		return "PROCEDURE"
	case ast.ObjectTypeLibrary:
		return "LIBRARY"
	case ast.ObjectTypeNone:
		fallthrough
	default:
		return ""
	}
}
