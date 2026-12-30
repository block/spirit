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
	GlobalPrivs     []string            // sorted string
	IndividualPrivs map[string][]string // use DB.TABLE to map, sorted string.
	// Roles maps each granted role to whether it is held WITH ADMIN OPTION.
	Roles map[string]bool
	// Proxies maps each account that this one can proxy as to whether it is held WITH
	// GRANT OPTION.
	Proxies map[string]bool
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
//
// Diff returns an error if an expected role is held WITH ADMIN OPTION and should not be,
// because MySQL cannot remove the option without side effects. See diffRoles.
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
	roleChanges, err := diffRoles(expected, actual)
	if err != nil {
		return nil, err
	}
	changes := diffGlobal(expected, actual)
	for _, key := range sortedKeys(expected.IndividualPrivs, actual.IndividualPrivs) {
		changes = append(changes, diffLevel(key, expected, actual)...)
	}
	return append(changes, roleChanges...), nil
}

// diffGlobal returns the changes to the global privileges, the proxy grants and the
// global GRANT OPTION, which a proxy grant can also set.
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
	proxyChanges, setsGrantOption := diffProxies(expected, actual)
	changes = append(changes, proxyChanges...)
	// diffGrantOption revokes an unexpected GRANT OPTION that the account already has.
	expectedOrHeld := expected.GrantOption[globalKey] || actual.GrantOption[globalKey]
	if setsGrantOption && !expectedOrHeld {
		changes = append(changes, revokeGrantOption(globalKey, expected,
			"Grant option on *.* added by granting a proxy WITH GRANT OPTION")...)
	}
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
// level. GRANT USAGE ... WITH GRANT OPTION and REVOKE GRANT OPTION leave the privileges
// as they are. At the global level, the REVOKE also affects dynamic privileges, see
// regrantDynamicGrantOption.
func diffGrantOption(key string, expected, actual *privilegeSet) []Change {
	want, has := expected.GrantOption[key], actual.GrantOption[key]
	switch {
	case want && !has:
		return []Change{{
			Description: "Missing grant option on " + key,
			Stmt:        fmt.Sprintf("GRANT USAGE ON %s TO %s WITH GRANT OPTION", key, expected.User),
		}}
	case has && !want:
		return revokeGrantOption(key, expected, "Has extra grant option on "+key)
	default:
		return nil
	}
}

// revokeGrantOption returns the changes that remove GRANT OPTION from one level and keep
// the GRANT OPTION that is expected on dynamic privileges.
func revokeGrantOption(key string, expected *privilegeSet, description string) []Change {
	changes := []Change{{
		Description: description,
		Stmt:        fmt.Sprintf("REVOKE GRANT OPTION ON %s FROM %s", key, expected.User),
	}}
	if key == globalKey {
		changes = append(changes, regrantDynamicGrantOption(expected)...)
	}
	return changes
}

// regrantDynamicGrantOption returns the grants that must follow REVOKE GRANT OPTION ON *.*
// to keep the expected GRANT OPTION of dynamic privileges. The REVOKE removes it from all
// of them in mysql.global_grants but not in the server's memory. SHOW GRANTS still reports
// it, until FLUSH PRIVILEGES or a restart loads the table.
func regrantDynamicGrantOption(expected *privilegeSet) []Change {
	var changes []Change
	for _, priv := range slices.Compact(slices.Clone(expected.GrantableDynamic)) {
		changes = append(changes, Change{
			Description: fmt.Sprintf("Grant option removed by the revoke on *.*: %s on *.*", priv),
			Stmt:        "GRANT " + priv + " ON *.* TO " + expected.User + " WITH GRANT OPTION",
		})
	}
	return changes
}

// diffDynamicGrantOption returns the changes to GRANT OPTION for dynamic privileges that
// both sets hold. Privileges that only one set holds are granted or revoked whole by
// diffGlobal. MySQL cannot revoke GRANT OPTION from one dynamic privilege, and REVOKE
// GRANT OPTION ON *.* leaves it on all of them until the grant tables are reloaded, so the
// privilege is revoked and granted again without it.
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

// heldDiff is how an account's hold on a role or a proxied account differs from what is
// expected. Both are held with or without an option: ADMIN OPTION or GRANT OPTION.
type heldDiff int

const (
	heldSame heldDiff = iota
	heldExtra
	heldMissing
	heldMissingOption
	heldExtraOption
)

// compareHeld compares one key of two maps from what is held to whether it is held with
// its option.
func compareHeld(key string, expected, actual map[string]bool) heldDiff {
	want, wanted := expected[key]
	has, held := actual[key]
	switch {
	case !wanted:
		return heldExtra
	case !held:
		return heldMissing
	case want == has:
		return heldSame
	case want:
		return heldMissingOption
	default:
		return heldExtraOption
	}
}

// diffProxies returns the changes to the accounts that this one can proxy as, and whether
// they also give it GRANT OPTION on *.*, which GRANT PROXY ... WITH GRANT OPTION does.
// Revoking that leaves the proxy grant as it is.
func diffProxies(expected, actual *privilegeSet) (changes []Change, setsGrantOption bool) {
	// GRANT PROXY sets the grant option of a held proxy to what the statement says, so
	// granting it again without WITH GRANT OPTION removes the option.
	problems := map[heldDiff]string{
		heldMissing:       "Missing proxy: ",
		heldMissingOption: "Missing grant option on proxy: ",
		heldExtraOption:   "Has extra grant option on proxy: ",
	}
	for _, proxied := range sortedKeys(expected.Proxies, actual.Proxies) {
		diff := compareHeld(proxied, expected.Proxies, actual.Proxies)
		if diff == heldSame {
			continue
		}
		if diff == heldExtra {
			changes = append(changes, Change{
				Description: "Has extra proxy: " + proxied,
				Stmt:        fmt.Sprintf("REVOKE PROXY ON %s FROM %s", proxied, expected.User),
			})
			continue
		}
		stmt := fmt.Sprintf("GRANT PROXY ON %s TO %s", proxied, expected.User)
		if expected.Proxies[proxied] {
			stmt += " WITH GRANT OPTION"
			setsGrantOption = true
		}
		changes = append(changes, Change{Description: problems[diff] + proxied, Stmt: stmt})
	}
	return changes, setsGrantOption
}

// diffRoles returns the role grants and revokes. It returns an error if an expected role
// has an ADMIN OPTION that is not expected, because neither way to remove it is safe:
//   - Granting the role again without the option removes it only from the server's memory.
//     mysql.role_edges keeps it, so it returns after FLUSH PRIVILEGES or a restart.
//   - Revoking the role and granting it again also removes it from the account's default
//     roles, which SHOW GRANTS does not report, so Diff cannot restore them.
func diffRoles(expected, actual *privilegeSet) ([]Change, error) {
	var changes []Change
	for _, role := range sortedKeys(expected.Roles, actual.Roles) {
		grant := fmt.Sprintf("GRANT %s TO %s", role, expected.User)
		if expected.Roles[role] {
			grant += " WITH ADMIN OPTION"
		}
		switch compareHeld(role, expected.Roles, actual.Roles) {
		case heldSame:
		case heldExtra:
			changes = append(changes, Change{
				Description: "Has extra role: " + role,
				Stmt:        fmt.Sprintf("REVOKE %s FROM %s", role, expected.User),
			})
		case heldMissing:
			changes = append(changes, Change{Description: "Missing role: " + role, Stmt: grant})
		case heldMissingOption:
			changes = append(changes, Change{Description: "Missing admin option on role: " + role, Stmt: grant})
		case heldExtraOption:
			return nil, fmt.Errorf("removing WITH ADMIN OPTION is not supported: %s has it on role %s; "+
				"revoke the role, grant it again and restore the account's default roles", expected.User, role)
		}
	}
	return changes, nil
}

func extractPrivs(privs []string) (*privilegeSet, error) {
	p := parser.New()
	ps := &privilegeSet{
		IndividualPrivs: make(map[string][]string),
		Roles:           make(map[string]bool),
		Proxies:         make(map[string]bool),
		GrantOption:     make(map[string]bool),
	}
	stmtNodes, _, err := p.Parse(strings.Join(privs, ";"), "", "")
	if err != nil {
		return nil, fmt.Errorf("failed to parse privileges: %w", err)
	}
	for _, stmt := range stmtNodes {
		if err := ps.addStmt(stmt); err != nil {
			return nil, err
		}
	}
	ps.sort() // force sort
	return ps, nil
}

// addStmt records one statement of the kinds that SHOW GRANTS returns.
func (ps *privilegeSet) addStmt(stmt ast.StmtNode) error {
	switch stmt := stmt.(type) {
	case *ast.GrantStmt:
		return ps.addGrant(stmt)
	case *ast.GrantRoleStmt:
		return ps.addRoles(stmt)
	case *ast.GrantProxyStmt:
		return ps.addProxy(stmt)
	case *ast.RevokeStmt:
		// With partial_revokes=ON, SHOW GRANTS reports the databases that a global
		// privilege does not apply to as REVOKE statements.
		return fmt.Errorf("REVOKE statements (partial revokes) are not supported: %s", stmt.Text())
	default:
		return fmt.Errorf("not a GRANT statement: %T", stmt)
	}
}

// addGrant records a grant of privileges on one level.
func (ps *privilegeSet) addGrant(grantStmt *ast.GrantStmt) error {
	users := make([]*auth.UserIdentity, 0, len(grantStmt.Users))
	for _, u := range grantStmt.Users {
		users = append(users, u.User)
	}
	// Record the account before skipping USAGE: an account with no privileges
	// reads back as only GRANT USAGE, and it still has to match the expected user.
	if err := ps.setUser(users); err != nil {
		return err
	}
	if err := validateGrant(grantStmt); err != nil {
		return fmt.Errorf("%w: %s", err, ps.User)
	}
	key, err := levelKey(grantStmt)
	if err != nil {
		return err
	}
	expandAll(grantStmt)
	ps.recordGrantOption(key, grantStmt)
	if !slices.ContainsFunc(grantStmt.Privs, isNotUsage) {
		return nil // ignore USAGE
	}
	if key == globalKey {
		ps.GlobalPrivs = append(ps.GlobalPrivs, extractPrivsFromElem(grantStmt.Privs)...)
	} else {
		ps.IndividualPrivs[key] = append(ps.IndividualPrivs[key], extractPrivsFromElem(grantStmt.Privs)...)
	}
	return nil
}

// addRoles records a grant of roles. Granting a held role without WITH ADMIN OPTION does
// not remove the option from it, so the option is kept if any of the grants has it.
func (ps *privilegeSet) addRoles(grantStmt *ast.GrantRoleStmt) error {
	if err := ps.setUser(grantStmt.Users); err != nil {
		return err
	}
	for _, role := range grantStmt.Roles {
		key := quoteIdent(role.Username) + "@" + quoteIdent(role.Hostname)
		ps.Roles[key] = ps.Roles[key] || grantStmt.WithAdminOption
	}
	return nil
}

// addProxy records a grant of PROXY. The last grant for an account decides its grant
// option, as it does in MySQL.
func (ps *privilegeSet) addProxy(grantStmt *ast.GrantProxyStmt) error {
	if err := ps.setUser(grantStmt.ExternalUsers); err != nil {
		return err
	}
	// CURRENT_USER() would read as the anonymous account here too, see setUser. A proxy
	// grant on that one covers every account.
	if grantStmt.LocalUser.CurrentUser {
		return fmt.Errorf("GRANT PROXY ON CURRENT_USER is not supported, name the account: %s", ps.User)
	}
	ps.Proxies[escapeUser(grantStmt.LocalUser)] = grantStmt.WithGrant
	return nil
}

// setUser records the account that a grant is for. All grants in a set must be for the
// same single account, given by name. The parser leaves the name of CURRENT_USER() empty,
// which would read as the anonymous account.
func (ps *privilegeSet) setUser(users []*auth.UserIdentity) error {
	if slices.ContainsFunc(users, func(u *auth.UserIdentity) bool { return u.CurrentUser }) {
		return errors.New("grants to CURRENT_USER are not supported, name the account")
	}
	user := escapeUser(users[0])
	if len(users) > 1 {
		return fmt.Errorf("multiple users in privileges: one grant names %d users, starting with %s", len(users), user)
	}
	if ps.User != "" && ps.User != user {
		return fmt.Errorf("multiple users in privileges: %s and %s", ps.User, user)
	}
	ps.User = user
	return nil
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
	// AS user applies that user's partial revokes to the grant, so the account may get
	// less than the privilege list says.
	if grantStmt.As != nil {
		return errors.New("GRANT ... AS is not supported")
	}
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
func sortedKeys[V any](m1, m2 map[string]V) []string {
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
