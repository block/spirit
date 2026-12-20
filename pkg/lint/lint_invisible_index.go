package lint

import (
	"fmt"
	"strings"

	"github.com/block/spirit/pkg/parser/ast"
	"github.com/block/spirit/pkg/statement"
	"github.com/block/spirit/pkg/utils"
)

func init() {
	Register(&InvisibleIndexBeforeDropLinter{})
}

// InvisibleIndexBeforeDropLinter checks that indexes are made invisible before dropping.
// This is a safety practice to ensure the index is not needed before permanently removing it.
type InvisibleIndexBeforeDropLinter struct {
	raiseError bool
}

func (l *InvisibleIndexBeforeDropLinter) String() string {
	return Stringer(l)
}

func (l *InvisibleIndexBeforeDropLinter) Name() string {
	return "invisible_index_before_drop"
}

func (l *InvisibleIndexBeforeDropLinter) Description() string {
	return "Requires indexes to be made invisible before dropping them as a safety measure"
}

func (l *InvisibleIndexBeforeDropLinter) Configure(config map[string]string) error {
	for k, v := range config {
		switch k {
		case "raiseError":
			boolVal, err := ConfigBool(v, k)
			if err != nil {
				return err
			}

			l.raiseError = boolVal
		default:
			return fmt.Errorf("unknown config key for %s: %s", l.Name(), k)
		}
	}

	return nil
}

func (l *InvisibleIndexBeforeDropLinter) DefaultConfig() map[string]string {
	return map[string]string{
		"raiseError": "true",
	}
}

var _ ConfigurableLinter = &InvisibleIndexBeforeDropLinter{}

func (l *InvisibleIndexBeforeDropLinter) Lint(existingTables []*statement.CreateTable, changes []*statement.AbstractStatement) []Violation {
	severity := SeverityWarning
	if l.raiseError {
		severity = SeverityError
	}

	var violations []Violation
	altersPerTable := alterStatementsPerTable(changes)

	for _, stmt := range changes {
		// Only check ALTER TABLE statements
		if !stmt.IsAlterTable() {
			continue
		}

		alterStmt, ok := (*stmt.StmtNode).(*ast.AlterTableStmt)
		if !ok {
			continue
		}

		tableName := stmt.Table

		// Check each ALTER specification
		for _, spec := range alterStmt.Specs {
			if spec.Tp != ast.AlterTableDropIndex {
				continue
			}

			indexName := spec.Name

			// Check whether the index is already invisible in the pre-state.
			// MySQL treats table and index identifiers case-insensitively, so
			// match with EqualFold — otherwise a DROP INDEX whose letter-case
			// differs from the CREATE TABLE definition would falsely flag an
			// index that is already invisible.
			var existing *statement.CreateTable
			madeInvisible := false
			for _, ct := range existingTables {
				if !strings.EqualFold(ct.GetTableName(), tableName) {
					continue
				}
				existing = ct
				for _, idx := range ct.GetIndexes() {
					if strings.EqualFold(idx.Name, indexName) && idx.Invisible != nil && *idx.Invisible {
						madeInvisible = true
						break
					}
				}
			}
			if madeInvisible {
				continue
			}

			location := &Location{Table: tableName, Index: &indexName}
			// Each ALTER TABLE is read against the table as it is before any
			// statement runs. With two ALTERs on one table, each could claim an
			// index the other drops, so no replacement is claimed.
			replacement, known := indexReplacement{}, false
			if altersPerTable[strings.ToLower(tableName)] == 1 {
				replacement, known = replacementFor(existing, alterStmt, indexName)
			}
			if known && replacement.covering != nil {
				violations = append(violations, Violation{
					Linter:   l,
					Severity: SeverityInfo,
					Message:  coveredDropMessage(indexName, replacement),
					Location: location,
				})
				continue
			}
			if known && replacement.coveringWithoutUnique != nil {
				suggestion := fmt.Sprintf("Keep a unique index on %s unless the table now allows duplicate values", keyPartsPhrase(replacement.dropped.parts))
				violations = append(violations, Violation{
					Linter:     l,
					Severity:   severity,
					Message:    lostUniquenessMessage(indexName, replacement),
					Location:   location,
					Suggestion: &suggestion,
				})
				continue
			}
			if known && replacement.rebuilt != nil {
				suggestion := fmt.Sprintf("Add the new index under another name, make %s invisible, and drop it once no query needs it", indexName)
				violations = append(violations, Violation{
					Linter:     l,
					Severity:   severity,
					Message:    narrowedRebuildMessage(indexName, replacement),
					Location:   location,
					Suggestion: &suggestion,
				})
				continue
			}

			suggestion := fmt.Sprintf("First make the index invisible: ALTER TABLE %s ALTER INDEX %s INVISIBLE", tableName, indexName)
			violations = append(violations, Violation{
				Linter:     l,
				Severity:   severity,
				Message:    invisibleFirstMessage(existing, indexName),
				Location:   location,
				Suggestion: &suggestion,
			})
		}
	}

	return violations
}

// invisibleFirstMessage asks for an index to be made invisible before it is
// dropped. It names the index's key parts, and whether it is unique, when the
// table as it is now defines the index, because the drop statement names only
// the index and a reviewer needs to know what it covered.
func invisibleFirstMessage(existing *statement.CreateTable, indexName string) string {
	const rest = "should be made invisible before dropping to ensure it's not needed"
	idx, ok := indexNamed(existing, indexName)
	if !ok {
		return fmt.Sprintf("Index %q %s", indexName, rest)
	}
	kind := "Index"
	if idx.Type == "UNIQUE" {
		kind = "Unique index"
	}
	return fmt.Sprintf("%s %q on %s %s", kind, indexName, indexColumnsPhrase(idx), rest)
}

// indexNamed returns the index of existing named name, matched
// case-insensitively as MySQL matches index names. It returns false when
// existing is nil or has no such index with key parts.
func indexNamed(existing *statement.CreateTable, name string) (statement.Index, bool) {
	if existing == nil {
		return statement.Index{}, false
	}
	for _, idx := range existing.GetIndexes() {
		if strings.EqualFold(idx.Name, name) && len(indexParts(idx)) > 0 {
			return idx, true
		}
	}
	return statement.Index{}, false
}

// alterStatementsPerTable counts the ALTER TABLE statements in changes for
// each table, keyed by lower-case table name.
func alterStatementsPerTable(changes []*statement.AbstractStatement) map[string]int {
	counts := map[string]int{}
	for _, stmt := range changes {
		if stmt.IsAlterTable() {
			counts[strings.ToLower(stmt.Table)]++
		}
	}
	return counts
}

// coveredDropMessage explains why dropping an index that another index covers
// needs no invisible step: every query that uses it can use the other index.
func coveredDropMessage(indexName string, r indexReplacement) string {
	covering := r.covering
	same := indexColumnsEqual(covering.parts, r.dropped.parts)
	if covering.added && strings.EqualFold(covering.name, indexName) {
		if same {
			return fmt.Sprintf("Index %q is rebuilt on the same %s, so queries that use it now can still use it. It does not need to be made invisible first.",
				indexName, keyPartsPhrase(covering.parts))
		}
		return fmt.Sprintf("Index %q is rebuilt as an index on %s, which starts with its current %s followed by the primary key, the order it already keeps rows in. Queries that use it now can still use it, so it does not need to be made invisible first.",
			indexName, keyPartsPhrase(covering.parts), keyPartsPhrase(r.dropped.parts))
	}
	if same {
		return fmt.Sprintf("Index %q has the same %s as %s, so queries that use it now can use that index. It does not need to be made invisible first.",
			indexName, keyPartsPhrase(r.dropped.parts), describeIndex(covering, false))
	}
	return fmt.Sprintf("Index %q is covered by %s. That index starts with %q's %s followed by the primary key, the order %q already keeps rows in, so queries that use it now can use that index. It does not need to be made invisible first.",
		indexName, describeIndex(covering, true), indexName, keyPartsPhrase(r.dropped.parts), indexName)
}

// lostUniquenessMessage says that a unique index is replaced by one that
// serves its queries but not its constraint.
func lostUniquenessMessage(indexName string, r indexReplacement) string {
	return fmt.Sprintf("Index %q enforces unique values of %s, and no index left after this ALTER TABLE enforces that, so the table will accept duplicate values once it is dropped. Queries that use it now can use %s.",
		indexName, keyPartsPhrase(r.dropped.parts), describeIndex(r.coveringWithoutUnique, true))
}

// describeIndex names an index for a message: by name, with where it comes
// from, or, for an index the ALTER TABLE adds without a name, by its key
// parts. withParts adds the key parts of a named index too.
func describeIndex(idx *secondaryIndex, withParts bool) string {
	if idx.name == "" {
		return "the index this ALTER TABLE adds on " + keyPartsPhrase(idx.parts)
	}
	described := fmt.Sprintf("index %q", idx.name)
	if withParts {
		described += " on " + keyPartsPhrase(idx.parts)
	}
	if idx.added {
		return described + ", which this ALTER TABLE adds"
	}
	return described + ", which the table keeps"
}

// narrowedRebuildMessage says what changes when an ALTER TABLE drops an index
// and adds one under the same name that does not cover it. Making the old
// index invisible first is not possible here, because both have the same name.
func narrowedRebuildMessage(indexName string, r indexReplacement) string {
	if missing := missingColumns(r.dropped.parts, r.rebuilt.parts); len(missing) > 0 {
		columns := utils.JoinWithAnd(missing)
		return fmt.Sprintf("Index %q is rebuilt as an index on %s without %s, so queries that use it to filter or sort on %s will read more rows.",
			indexName, keyPartsPhrase(r.rebuilt.parts), columns, columns)
	}
	return fmt.Sprintf("Index %q is rebuilt as an index on %s instead of %s, which changes the order it keeps rows in, so queries that rely on its current order will have to sort.",
		indexName, keyPartsPhrase(r.rebuilt.parts), keyPartsPhrase(r.dropped.parts))
}
