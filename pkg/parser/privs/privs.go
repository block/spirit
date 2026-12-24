// Copyright 2026 Block, Inc.

// Package privs diffs two sets of MySQL GRANT statements and returns the GRANT and
// REVOKE statements that turn one into the other. It understands how MySQL normalizes
// grants when it reads them back, such as the USAGE pseudo-privilege.
package privs

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/block/spirit/pkg/parser"
	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/parser/auth"
	"github.com/block/spirit/pkg/parser/mysql"
)

// PrivilegeSet is a simplification of mysql privilege because
// it doesn't handle GRANT OPTION which is per-privilege on dynamic privs,
// and global on non-dynamic. Diff returns an error for grants that use it.
type PrivilegeSet struct {
	User            string
	GlobalPrivs     []string // sorted string
	Roles           []string
	IndividualPrivs map[string][]string // use DB.TABLE to map, sorted string.
}

func (ps *PrivilegeSet) sort() {
	sort.Strings(ps.GlobalPrivs)
	sort.Strings(ps.Roles)
}

// Change is a list of changes in string representation.
// In future we will include a statement to apply this change,
// but first we will need to be careful in cases where privileges are removed.
type Change struct {
	Description string
	Stmt        string // SQL statement to apply this change
}

// Diff compares two sets of MySQL privileges and returns the differences.
// This is more complicated than it sounds! When you create a privilege and read it back,
// MySQL will normalize it. It might add other pseudo privileges like "USAGE".
// We expect diff to understand these features.
func Diff(expectedStr, actualStr []string) ([]Change, error) {
	var changes []Change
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

	// Compare global privileges
	diffs := getDiffs(expected.GlobalPrivs, actual.GlobalPrivs)
	slices.Sort(diffs)
	for _, diff := range diffs {
		if slices.Contains(actual.GlobalPrivs, diff) {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Has extra privilege: %s on *.*", diff),
				Stmt:        "REVOKE " + diff + " ON *.* FROM " + expected.User,
			})
		} else {
			changes = append(changes, Change{
				Description: fmt.Sprintf("Missing privilege: %s on *.*", diff),
				Stmt:        "GRANT " + diff + " ON *.* TO " + expected.User,
			})
		}
	}

	// Compare individual privileges
	keys := uniqueKeysFromMap(expected.IndividualPrivs, actual.IndividualPrivs)
	for _, key := range keys {
		diffs = getDiffs(expected.IndividualPrivs[key], actual.IndividualPrivs[key])
		slices.Sort(diffs)
		var revoked []string
		for _, diff := range diffs {
			if slices.Contains(actual.IndividualPrivs[key], diff) {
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
		changes = append(changes, regrantColumns(key, revoked, expected.IndividualPrivs[key], actual.IndividualPrivs[key], expected.User)...)
	}

	// Compare roles
	diffs = getDiffs(expected.Roles, actual.Roles)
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
	return changes, nil
}

func extractPrivs(privs []string) (*PrivilegeSet, error) {
	p := parser.New()
	ps := &PrivilegeSet{}
	ps.IndividualPrivs = make(map[string][]string)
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
			if !slices.ContainsFunc(grantStmt.Privs, isNotUsage) {
				continue // ignore USAGE
			}
			// Add the privileges to the ps struct

			// ON TABLE db.t is the same grant as ON db.t, so only functions and procedures
			// get their own key.
			if grantStmt.ObjectType != ast.ObjectTypeNone && grantStmt.ObjectType != ast.ObjectTypeTable {
				// These are of the form GRANT EXECUTE ON PROCEDURE `db`.`proc` TO `user`@`host`
				// See "The object_type clause", https://dev.mysql.com/doc/refman/8.0/en/grant.html#grant-routine-privileges
				// The parser uses Level.TableName for these even though they're not necessarily tables
				// Routine names are case-insensitive in MySQL; database names are not always.
				routine := strings.ToLower(grantStmt.Level.TableName)
				key := fmt.Sprintf("%s %s.%s", objectTypeToString(grantStmt.ObjectType), quoteIdent(grantStmt.Level.DBName), quoteIdent(routine))
				ps.IndividualPrivs[key] = append(ps.IndividualPrivs[key], extractPrivsFromElem(grantStmt.Privs)...)
				// Because the grant is on a specific object, we don't have to worry about the grant "level", so we're done with this grant
				continue
			}

			switch grantStmt.Level.Level {
			case ast.GrantLevelGlobal:
				ps.GlobalPrivs = append(ps.GlobalPrivs, extractPrivsFromElem(grantStmt.Privs)...)
			case ast.GrantLevelDB:
				key := quoteIdent(grantStmt.Level.DBName) + ".*"
				ps.IndividualPrivs[key] = append(ps.IndividualPrivs[key], extractPrivsFromElem(grantStmt.Privs)...)
			case ast.GrantLevelTable:
				key := quoteIdent(grantStmt.Level.DBName) + "." + quoteIdent(grantStmt.Level.TableName)
				ps.IndividualPrivs[key] = append(ps.IndividualPrivs[key], extractPrivsFromElem(grantStmt.Privs)...)
			case ast.GrantLevelNone:
				fallthrough
			default:
				return nil, fmt.Errorf("unknown grant level: %v", grantStmt.Level.Level)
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

// validateGrant rejects grants that Diff cannot represent as a set of privilege names.
func validateGrant(grantStmt *ast.GrantStmt) error {
	// GRANT OPTION applies to every privilege the account holds at that level, so it
	// cannot be granted or revoked as one more privilege in the list.
	if grantStmt.WithGrant || slices.ContainsFunc(grantStmt.Privs, func(p *ast.PrivElem) bool { return p.Priv == mysql.GrantPriv }) {
		return errors.New("GRANT OPTION is not supported")
	}
	// ALL stands for a set of privileges that depends on the grant level and the
	// MySQL version. Diffing it as one privilege would produce GRANT ALL followed by
	// REVOKEs of privileges that ALL includes, so require an explicit list instead.
	if slices.ContainsFunc(grantStmt.Privs, func(p *ast.PrivElem) bool { return p.Priv == mysql.AllPriv }) {
		return errors.New("ALL PRIVILEGES is not supported, list the privileges explicitly")
	}
	// ON * and ON t refer to the session's current database, which the diff cannot know.
	if grantStmt.Level.Level != ast.GrantLevelGlobal && grantStmt.Level.DBName == "" {
		return errors.New("grants must name the database, such as ON db.* or ON db.t")
	}
	return nil
}

func isNotUsage(p *ast.PrivElem) bool {
	return p.Priv != mysql.UsagePriv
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
		privName := priv.Priv.String()
		if privName == "" {
			// Dynamic privileges such as SHOW_ROUTINE have no enum value; the parser keeps
			// their name as written. MySQL reports them upper-cased, so compare them that way.
			privName = strings.ToUpper(priv.Name)
		}
		if len(priv.Cols) == 0 {
			privStrs = append(privStrs, privName)
			continue
		}
		// A column-level privilege becomes one entry per column, such as "Select (`a`)",
		// so that diffs, grants and revokes are per column. Comparing whole column lists
		// would turn (a, b) -> (a, c) into a grant of (a, b) and a revoke of (a, c), which
		// removes a. Names are lower-cased because MySQL column names are case-insensitive.
		for _, col := range priv.Cols {
			privStrs = append(privStrs, privName+" ("+quoteIdent(col.Name.L)+")")
		}
	}
	return privStrs
}

// uniqueKeysFromMap returns a slice of unique keys from two maps
// This can be simplified in golang 1.23+ because there is a func to get the keys of a map.
func uniqueKeysFromMap(m1 map[string][]string, m2 map[string][]string) []string {
	keys := make([]string, 0, len(m1))
	for k := range m1 {
		keys = append(keys, k)
	}
	for k := range m2 {
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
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
